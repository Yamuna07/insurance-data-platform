
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = "general_insurance_dev"
SILVER = f"{CATALOG}.silver"


# =========================================================
# COMMON HELPERS
# =========================================================

def stg(name):
    """Read only from Silver STG tables."""
    return spark.read.table(f"{SILVER}.stg_{name}")


def date_valid(col):
    """Valid business date between 1990 and 2100."""
    return (
        F.col(col).isNotNull()
        & (F.year(F.col(col)) >= 1990)
        & (F.year(F.col(col)) <= 2100)
    )


def standardise_period(col):
    """
    Supported source formats:
      yyyy-MM  -> yyyy-MM
      MMM-yy   -> yyyy-MM
      Excel serial (5 digits) -> yyyy-MM

    Unrecognised values become NULL.
    Original value is preserved separately.
    """
    source = F.trim(F.col(col))

    excel_date = F.date_add(
        F.lit("1899-12-30").cast("date"),
        source.cast("int")
    )

    return (
        F.when(
            source.rlike(r"^\d{4}-(0[1-9]|1[0-2])$"),
            source
        )
        .when(
            source.rlike(r"^[A-Za-z]{3}-\d{2}$"),
            F.date_format(
                F.to_date(source, "MMM-yy"),
                "yyyy-MM"
            )
        )
        .when(
            source.rlike(r"^\d{5}$"),
            F.date_format(excel_date, "yyyy-MM")
        )
        .otherwise(F.lit(None).cast("string"))
    )


# =========================================================
# FX RATE HANDLING
# =========================================================

def fx_rates():
    """
    One FX rate per currency + month.

    Identical duplicate rates are safely grouped.
    Conflicting rates are flagged, never arbitrarily selected.
    Zero rates are retained for ZERO_RATE handling.
    """

    source = (
        stg("ref_fx_rates")
        .select(
            F.upper(F.trim(F.col("currency"))).alias("fx_currency"),
            F.trim(F.col("month")).alias("fx_month"),
            F.col("rate_to_gbp").cast("decimal(18,8)").alias("fx_rate")
        )
        .filter(
            F.col("fx_currency").isNotNull()
            & F.col("fx_month").isNotNull()
        )
    )

    return (
        source
        .groupBy("fx_currency", "fx_month")
        .agg(
            F.countDistinct("fx_rate").alias("_rate_variants"),
            F.max("fx_rate").alias("fx_rate")
        )
    )


def with_gbp(df, month_expr, amount_cols):
    """
    Adds GBP amount columns without overwriting original amounts.

    GBP             -> rate 1.0
    XXX             -> INVALID_CURRENCY_XXX
    Missing currency -> MISSING_CURRENCY
    Invalid month   -> NO_FX_DATE
    Missing FX      -> NO_RATE
    Conflicting FX  -> FX_RATE_CONFLICT
    Zero/negative FX -> ZERO_RATE
    Valid FX        -> CONVERTED

    No source records are removed.
    """

    d = df.withColumn("_fx_month", month_expr)

    d = d.withColumn(
        "_fx_currency",
        F.upper(F.trim(F.col("currency")))
    )

    d = d.join(
        fx_rates(),
        (
            d["_fx_currency"] == F.col("fx_currency")
        )
        & (
            d["_fx_month"] == F.col("fx_month")
        ),
        "left"
    )

    d = d.withColumn(
        "fx_status",
        F.when(
            F.col("currency").isNull()
            | (F.trim(F.col("currency")) == ""),
            "MISSING_CURRENCY"
        )
        .when(
            F.col("_fx_currency") == "XXX",
            "INVALID_CURRENCY_XXX"
        )
        .when(
            F.col("_fx_currency") == "GBP",
            "GBP_NATIVE"
        )
        .when(
            F.col("_fx_month").isNull(),
            "NO_FX_DATE"
        )
        .when(
            F.col("fx_currency").isNull(),
            "NO_RATE"
        )
        .when(
            F.col("_rate_variants") > 1,
            "FX_RATE_CONFLICT"
        )
        .when(
            F.col("fx_rate").isNull(),
            "NO_RATE"
        )
        .when(
            F.col("fx_rate") <= 0,
            "ZERO_RATE"
        )
        .otherwise("CONVERTED")
    )

    d = d.withColumn(
        "_conversion_rate",
        F.when(
            F.col("fx_status") == "GBP_NATIVE",
            F.lit(1.0)
        )
        .when(
            F.col("fx_status") == "CONVERTED",
            F.col("fx_rate").cast("double")
        )
        .otherwise(F.lit(None).cast("double"))
    )

    for amount in amount_cols:
        d = d.withColumn(
            f"{amount}_gbp",
            (
                F.col(amount).cast("double")
                * F.col("_conversion_rate")
            ).cast("decimal(18,2)")
        )

    return d.drop(
        "_fx_month",
        "_fx_currency",
        "fx_currency",
        "fx_month",
        "fx_rate",
        "_rate_variants",
        "_conversion_rate"
    )


# =========================================================
# STAGE MAPPING
# =========================================================

def map_stage(df):
    """
    Uses the reference stage map.
    Unmapped values remain unchanged.
    Pending Review is not automatically mapped to In Review.
    """

    stage_map = stg("ref_stage_map").select(
        F.col("raw_stage"),
        F.col("clean_stage")
    )

    d = df.join(
        stage_map,
        df["stage"] == stage_map["raw_stage"],
        "left"
    )

    return (
        d.withColumn(
            "stage_clean",
            F.coalesce(
                F.col("clean_stage"),
                F.col("stage")
            )
        )
        .withColumn(
            "stage_mapped",
            F.col("clean_stage").isNotNull()
        )
        .drop("raw_stage", "clean_stage")
    )


# =========================================================
# POLICY MATCHING
# =========================================================

def add_policy_found(df):
    """
    Checks whether policy_id actually exists in STG policies.
    Does not mistake a non-null source policy_id for a match.
    """

    policies = (
        stg("policies")
        .select(
            F.col("policy_id").alias("_matched_policy_id")
        )
        .dropDuplicates(["_matched_policy_id"])
    )

    d = df.join(
        policies,
        df["policy_id"] == policies["_matched_policy_id"],
        "left"
    )

    return (
        d.withColumn(
            "policy_found",
            F.col("_matched_policy_id").isNotNull()
        )
        .drop("_matched_policy_id")
    )


# =========================================================
# 1. POLICIES
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_policies")
def tsf_policies():

    return (
        stg("policies")
        .withColumn(
            "inception_date_valid",
            date_valid("inception_date")
        )
        .withColumn(
            "expiry_date_valid",
            date_valid("expiry_date")
        )
    )


# =========================================================
# 2. CLIENTS
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_clients")
def tsf_clients():

    return stg("clients")


# =========================================================
# 3. BROKERS
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_brokers")
def tsf_brokers():

    return stg("brokers")


# =========================================================
# 4. UNDERWRITERS
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_underwriters")
def tsf_underwriters():

    d = stg("underwriters")

    active_value = F.lower(
        F.trim(F.col("is_active"))
    )

    return (
        d.withColumn(
            "is_active_flag",
            F.when(
                active_value.isin("y", "true"),
                F.lit(True)
            )
            .when(
                active_value.isin("n", "false"),
                F.lit(False)
            )
            .otherwise(F.lit(None).cast("boolean"))
        )
        .withColumnRenamed(
            "is_active",
            "is_active_source"
        )
    )


# =========================================================
# 5. FX REFERENCE
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_ref_fx_rates")
def tsf_ref_fx_rates():

    return stg("ref_fx_rates")


# =========================================================
# 6. CLAIMS
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_claims")
def tsf_claims():

    d = with_gbp(
        stg("claims"),
        F.date_format(F.col("loss_date"), "yyyy-MM"),
        ["paid", "reserve"]
    )

    return add_policy_found(d)


# =========================================================
# 7. QUOTES
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_quotes")
def tsf_quotes():

    return with_gbp(
        stg("quotes"),
        F.date_format(F.col("quote_date"), "yyyy-MM"),
        ["quoted_premium"]
    )


# =========================================================
# 8. SUBMISSIONS
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_submissions")
def tsf_submissions():

    d = (
        stg("submissions")

        .join(
            stg("brokers").select(
                "broker_id",
                "broker_name"
            ),
            "broker_id",
            "left"
        )

        .join(
            stg("clients").select(
                "client_id",
                "client_name"
            ),
            "client_id",
            "left"
        )

        .join(
            stg("underwriters").select(
                F.col("user_id").alias("underwriter_id"),
                "user_name"
            ),
            "underwriter_id",
            "left"
        )

        .join(
            stg("ref_products").select(
                "product_code",
                "product_name"
            ),
            "product_code",
            "left"
        )
    )

    d = map_stage(d)

    d = d.withColumn(
        "received_date_valid",
        date_valid("received_date")
    )

    month_expr = F.when(
        F.col("received_date_valid"),
        F.date_format(
            F.col("received_date"),
            "yyyy-MM"
        )
    )

    return with_gbp(
        d,
        month_expr,
        ["requested_limit"]
    )


# =========================================================
# 9. PREMIUM TRANSACTIONS
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_premium_transactions")
def tsf_premium_transactions():

    d = stg("premium_transactions")

    d = d.withColumn(
        "txn_date_valid",
        date_valid("txn_date")
    )

    month_expr = F.when(
        F.col("txn_date_valid"),
        F.date_format(
            F.col("txn_date"),
            "yyyy-MM"
        )
    )

    d = with_gbp(
        d,
        month_expr,
        [
            "gross_premium",
            "brokerage_amount",
            "tax"
        ]
    )

    return add_policy_found(d)


# =========================================================
# 10. SUBMISSION HISTORY
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_submission_history")
def tsf_submission_history():

    return map_stage(
        stg("submission_history")
    )


# =========================================================
# 11. + 12. MONTHLY POLICY REPORTS
# ONE COMBINED OUTPUT TABLE
# =========================================================

def monthly_report(name):

    d = stg(name)

    # Preserve the source period before standardising it.
    d = (
        d.withColumn(
            "period_source",
            F.col("period")
        )
        .withColumn(
            "period",
            standardise_period("period")
        )
    )

    # Convert premium and claims_paid using the standardised month.
    return with_gbp(
        d,
        F.col("period"),
        [
            "premium",
            "claims_paid"
        ]
    )


@dp.materialized_view(
    name=f"{SILVER}.tsf_monthly_policy_report"
)
def tsf_monthly_policy_report():

    legacy = monthly_report(
        "monthly_policy_report_legacy"
    )

    workbook = monthly_report(
        "monthly_policy_report_workbook"
    )

    # Both STG tables have matching columns and data types.
    # origin distinguishes legacy from workbook.
    return legacy.unionByName(workbook)


# =========================================================
# 13. REFERENCE COUNTRIES
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_ref_countries")
def tsf_ref_countries():

    return stg("ref_countries")


# =========================================================
# 14. REFERENCE DEPARTMENTS
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_ref_departments")
def tsf_ref_departments():

    return stg("ref_departments")


# =========================================================
# 15. REFERENCE INDUSTRIES
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_ref_industries")
def tsf_ref_industries():

    return stg("ref_industries")


# =========================================================
# 16. REFERENCE PRODUCTS
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_ref_products")
def tsf_ref_products():

    return stg("ref_products")


# =========================================================
# 17. REFERENCE STAGE MAP
# =========================================================

@dp.materialized_view(name=f"{SILVER}.tsf_ref_stage_map")
def tsf_ref_stage_map():

    return stg("ref_stage_map")
