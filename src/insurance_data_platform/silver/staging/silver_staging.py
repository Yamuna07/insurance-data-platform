
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "general_insurance_dev"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"


# ---------------------------------------------------------
# 1. COLUMN CASTING RULES
# ---------------------------------------------------------

DATE_COLUMNS = {
    "claims": ["loss_date", "reported_date"],
    "policies": ["inception_date", "expiry_date"],
    "premium_transactions": ["txn_date"],
    "quotes": ["quote_date", "valid_until"],
    "submissions": ["received_date"],
    "brokers": ["onboarded_date", "snapshot_date"],
}

TIMESTAMP_COLUMNS = {
    "clients": ["updated_date"],
    "submission_history": ["changed_date"],
}

MONEY_COLUMNS = {
    "claims": ["paid", "reserve"],
    "premium_transactions": [
        "gross_premium",
        "brokerage_amount",
        "tax",
    ],
    "quotes": ["quoted_premium"],
    "submissions": ["requested_limit"],
    "monthly_policy_report_legacy": ["premium", "claims_paid"],
    "monthly_policy_report_workbook": ["premium", "claims_paid"],
}

TECHNICAL_COLUMNS = [
    "_rescued_data",
    "_source_file_path",
]

SCD2_COLUMNS = [
    "valid_from",
    "valid_to",
    "is_current",
]


# ---------------------------------------------------------
# 2. COMMON CLEANING FUNCTION
# ---------------------------------------------------------

def clean_dataframe(df):
    for column_name, data_type in df.dtypes:
        if data_type == "string":
            df = df.withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)) == "",
                    F.lit(None)
                ).otherwise(F.trim(F.col(column_name)))
            )

    return df


# ---------------------------------------------------------
# 3. COMMON CASTING FUNCTION
# ---------------------------------------------------------

def cast_columns(df, table_name):

    for column_name in DATE_COLUMNS.get(table_name, []):
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                F.to_date(F.col(column_name))
            )

    for column_name in TIMESTAMP_COLUMNS.get(table_name, []):
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                F.to_timestamp(F.col(column_name))
            )

    for column_name in MONEY_COLUMNS.get(table_name, []):
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                F.col(column_name).cast("decimal(18,2)")
            )

    if table_name == "ref_fx_rates":
        if "rate_to_gbp" in df.columns:
            df = df.withColumn(
                "rate_to_gbp",
                F.col("rate_to_gbp").cast("decimal(18,8)")
            )

    return df


# ---------------------------------------------------------
# 4. DROP UNWANTED COLUMNS
# ---------------------------------------------------------

def drop_existing_columns(df, columns_to_drop):

    existing_columns = [
        column_name
        for column_name in columns_to_drop
        if column_name in df.columns
    ]

    if existing_columns:
        df = df.drop(*existing_columns)

    return df


# ---------------------------------------------------------
# 5. PREPARE BRONZE DATA FOR STAGING
# ---------------------------------------------------------

def prepare_bronze(table_name):

    source_table = f"{CATALOG}.{BRONZE_SCHEMA}.{table_name}"

    df = spark.read.table(source_table)

    df = drop_existing_columns(
        df,
        TECHNICAL_COLUMNS
    )

    df = clean_dataframe(df)

    df = cast_columns(df, table_name)

    # _ingested_at is retained for ingestion lineage.
    return df


# ---------------------------------------------------------
# 6. READ CURRENT RECORDS FROM SCD2 HISTORY
# ---------------------------------------------------------

def read_scd2_current(table_name):

    source_table = (
        f"{CATALOG}.{SILVER_SCHEMA}.his_{table_name}"
    )

    df = spark.read.table(source_table)

    df = df.filter(
        F.col("is_current") == True
    )

    # STG contains current business records.
    # SCD2 validity columns remain in the history table.
    df = drop_existing_columns(
        df,
        SCD2_COLUMNS
    )

    df = clean_dataframe(df)

    df = cast_columns(df, table_name)

    return df


# ---------------------------------------------------------
# 7. PREMIUM TRANSACTION DUPLICATE VALIDATION
# ---------------------------------------------------------

def premium_transaction_data():

    df = prepare_bronze("premium_transactions")

    if "transaction_id" not in df.columns:
        raise ValueError(
            "transaction_id column is missing from premium_transactions"
        )

    # Compare business columns only.
    # Technical ingestion columns do not define a new transaction.
    business_columns = [
        column_name
        for column_name in df.columns
        if not column_name.startswith("_")
    ]

    # Count distinct business versions for each transaction ID.
    transaction_versions = (
        df.groupBy("transaction_id")
        .agg(
            F.countDistinct(
                F.struct(
                    *[F.col(c) for c in business_columns]
                )
            ).alias("distinct_business_versions"),
            F.count("*").alias("record_count")
        )
    )

    # Same transaction ID with different business values.
    conflicting_ids = (
        transaction_versions
        .filter(
            F.col("distinct_business_versions") > 1
        )
        .select(
            "transaction_id",
            "distinct_business_versions",
            "record_count"
        )
    )

    # -----------------------------------------------------
    # QUARANTINE: conflicting transaction IDs
    # -----------------------------------------------------

    conflicting_records = (
        df.join(
            conflicting_ids,
            on="transaction_id",
            how="inner"
        )
        .withColumn(
            "quarantine_reason",
            F.lit(
                "Same transaction_id has different business values"
            )
        )
    )

    # -----------------------------------------------------
    # QUARANTINE: missing transaction IDs
    # -----------------------------------------------------

    null_id_records = (
        df.filter(
            F.col("transaction_id").isNull()
        )
        .withColumn(
            "distinct_business_versions",
            F.lit(None).cast("long")
        )
        .withColumn(
            "record_count",
            F.lit(None).cast("long")
        )
        .withColumn(
            "quarantine_reason",
            F.lit("Missing transaction_id")
        )
    )

    quarantine_df = (
        conflicting_records
        .unionByName(
            null_id_records,
            allowMissingColumns=True
        )
        .withColumn(
            "quarantined_at",
            F.current_timestamp()
        )
    )

    # -----------------------------------------------------
    # STG: exclude quarantined records
    # -----------------------------------------------------

    valid_df = (
        df.filter(
            F.col("transaction_id").isNotNull()
        )
        .join(
            conflicting_ids.select("transaction_id"),
            on="transaction_id",
            how="left_anti"
        )
    )

    # -----------------------------------------------------
    # Remove only exact duplicate records for the same ID.
    # Keep the latest ingestion copy when available.
    # -----------------------------------------------------

    duplicate_partition = [
        F.col(c) for c in business_columns
    ]

    if "_ingested_at" in valid_df.columns:
        dedup_window = (
            Window
            .partitionBy(*duplicate_partition)
            .orderBy(F.col("_ingested_at").desc_nulls_last())
        )

        valid_df = (
            valid_df
            .withColumn(
                "_duplicate_rank",
                F.row_number().over(dedup_window)
            )
            .filter(
                F.col("_duplicate_rank") == 1
            )
            .drop("_duplicate_rank")
        )

    else:
        valid_df = valid_df.dropDuplicates(
            business_columns
        )

    return valid_df, quarantine_df


# ---------------------------------------------------------
# 8. SCD2 TABLES - CURRENT RECORDS
# ---------------------------------------------------------

@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_policies"
)
def stg_policies():
    return read_scd2_current("policies")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_clients"
)
def stg_clients():
    return read_scd2_current("clients")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_brokers"
)
def stg_brokers():
    return read_scd2_current("brokers")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_underwriters"
)
def stg_underwriters():
    return read_scd2_current("underwriters")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_ref_fx_rates"
)
def stg_ref_fx_rates():
    return read_scd2_current("ref_fx_rates")


# ---------------------------------------------------------
# 9. NON-SCD2 TABLES - READ FROM BRONZE
# ---------------------------------------------------------

@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_claims"
)
def stg_claims():
    return prepare_bronze("claims")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_quotes"
)
def stg_quotes():
    return prepare_bronze("quotes")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_submissions"
)
def stg_submissions():
    return prepare_bronze("submissions")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_premium_transactions"
)
def stg_premium_transactions():
    valid_df, _ = premium_transaction_data()
    return valid_df


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.quarantine_premium_transactions"
)
def quarantine_premium_transactions():
    _, quarantine_df = premium_transaction_data()
    return quarantine_df


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_submission_history"
)
def stg_submission_history():
    return prepare_bronze("submission_history")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_monthly_policy_report_legacy"
)
def stg_monthly_policy_report_legacy():
    return prepare_bronze("monthly_policy_report_legacy")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_monthly_policy_report_workbook"
)
def stg_monthly_policy_report_workbook():
    return prepare_bronze("monthly_policy_report_workbook")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_ref_countries"
)
def stg_ref_countries():
    return prepare_bronze("ref_countries")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_ref_departments"
)
def stg_ref_departments():
    return prepare_bronze("ref_departments")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_ref_industries"
)
def stg_ref_industries():
    return prepare_bronze("ref_industries")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_ref_products"
)
def stg_ref_products():
    return prepare_bronze("ref_products")


@dp.materialized_view(
    name=f"{CATALOG}.{SILVER_SCHEMA}.stg_ref_stage_map"
)
def stg_ref_stage_map():
    return prepare_bronze("ref_stage_map")
