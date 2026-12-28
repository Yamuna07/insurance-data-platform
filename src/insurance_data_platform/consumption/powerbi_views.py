
# ============================================================
# POWER BI CONSUMPTION LAYER
# Creates 10 Lakeflow Materialized Views
# Source : Gold layer
# Target : Consumption schema
# Execution: Lakeflow Pipeline
# ============================================================

from pyspark import pipelines as dp

CATALOG = "general_insurance_dev"
GOLD = f"{CATALOG}.gold"
CONSUMPTION = f"{CATALOG}.consumption"


# ============================================================
# 1. PREMIUM REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_premium_reporting")
def vw_premium_reporting():

    transactions = spark.read.table(
        f"{GOLD}.fact_premium_transactions"
    ).alias("t")

    policies = spark.read.table(
        f"{GOLD}.dim_policy"
    ).alias("p")

    brokers = spark.read.table(
        f"{GOLD}.dim_broker"
    ).alias("b")

    clients = spark.read.table(
        f"{GOLD}.dim_client"
    ).alias("c")

    departments = spark.read.table(
        f"{GOLD}.dim_department"
    ).alias("d")

    return (
        transactions
        .join(policies, dp.col("t.policy_id") == dp.col("p.policy_id"), "left")
        .join(brokers, dp.col("p.broker_id") == dp.col("b.broker_id"), "left")
        .join(clients, dp.col("p.client_id") == dp.col("c.client_id"), "left")
        .join(departments, dp.col("p.department_code") == dp.col("d.department_code"), "left")
        .select(
            dp.col("t.txn_id"),
            dp.col("t.policy_id"),
            dp.col("t.txn_date"),
            dp.col("t.txn_type"),
            dp.col("t.cover_section"),
            dp.col("t.gross_premium"),
            dp.col("t.gross_premium_gbp"),
            dp.col("t.brokerage_amount"),
            dp.col("t.brokerage_amount_gbp"),
            dp.col("t.tax"),
            dp.col("t.tax_gbp"),
            dp.col("t.currency"),
            dp.col("t.fx_status"),
            dp.col("t.txn_date_valid"),
            dp.col("t.policy_found"),
            dp.col("t.uniq_trans_head"),
            dp.col("p.policy_ref"),
            dp.col("p.status").alias("policy_status"),
            dp.col("p.inception_date"),
            dp.col("p.expiry_date"),
            dp.col("b.broker_id"),
            dp.col("b.broker_name"),
            dp.col("c.client_id"),
            dp.col("c.client_name"),
            dp.col("d.department_code"),
            dp.col("d.department_name"),
            dp.col("d.line_of_business")
        )
    )


# ============================================================
# 2. CLAIMS REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_claims_reporting")
def vw_claims_reporting():

    claims = spark.read.table(
        f"{GOLD}.fact_claims"
    ).alias("t")

    policies = spark.read.table(
        f"{GOLD}.dim_policy"
    ).alias("p")

    brokers = spark.read.table(
        f"{GOLD}.dim_broker"
    ).alias("b")

    clients = spark.read.table(
        f"{GOLD}.dim_client"
    ).alias("c")

    departments = spark.read.table(
        f"{GOLD}.dim_department"
    ).alias("d")

    return (
        claims
        .join(policies, dp.col("t.policy_id") == dp.col("p.policy_id"), "left")
        .join(brokers, dp.col("p.broker_id") == dp.col("b.broker_id"), "left")
        .join(clients, dp.col("p.client_id") == dp.col("c.client_id"), "left")
        .join(departments, dp.col("p.department_code") == dp.col("d.department_code"), "left")
        .select(
            dp.col("t.claim_id"),
            dp.col("t.policy_id"),
            dp.col("t.loss_date"),
            dp.col("t.reported_date"),
            dp.col("t.status").alias("claim_status"),
            dp.col("t.paid"),
            dp.col("t.paid_gbp"),
            dp.col("t.reserve"),
            dp.col("t.reserve_gbp"),
            dp.col("t.currency"),
            dp.col("t.fx_status"),
            dp.col("t.snapshot_date"),
            dp.col("t.policy_found"),
            dp.col("p.policy_ref"),
            dp.col("p.status").alias("policy_status"),
            dp.col("b.broker_id"),
            dp.col("b.broker_name"),
            dp.col("c.client_id"),
            dp.col("c.client_name"),
            dp.col("d.department_code"),
            dp.col("d.department_name"),
            dp.col("d.line_of_business")
        )
    )


# ============================================================
# 3. SUBMISSION REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_submission_reporting")
def vw_submission_reporting():

    submissions = spark.read.table(
        f"{GOLD}.fact_submissions"
    ).alias("s")

    underwriters = spark.read.table(
        f"{GOLD}.dim_underwriter"
    ).alias("u")

    return (
        submissions
        .join(
            underwriters,
            dp.col("s.underwriter_id") == dp.col("u.user_id"),
            "left"
        )
        .select(
            dp.col("s.submission_id"),
            dp.col("s.broker_id"),
            dp.col("s.client_id"),
            dp.col("s.underwriter_id"),
            dp.col("s.product_code"),
            dp.col("s.received_date"),
            dp.col("s.received_date_valid"),
            dp.col("s.stage"),
            dp.col("s.stage_clean"),
            dp.col("s.stage_mapped"),
            dp.col("s.requested_limit"),
            dp.col("s.requested_limit_gbp"),
            dp.col("s.currency"),
            dp.col("s.fx_status"),
            dp.col("s.snapshot_date"),
            dp.col("s.broker_name"),
            dp.col("s.client_name"),
            dp.col("s.user_name").alias("underwriter_name"),
            dp.col("s.product_name"),
            dp.col("u.is_active_flag").alias("underwriter_is_active")
        )
    )


# ============================================================
# 4. QUOTE REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_quote_reporting")
def vw_quote_reporting():

    return spark.read.table(
        f"{GOLD}.fact_quotes"
    )


# ============================================================
# 5. SUBMISSION HISTORY REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_submission_history_reporting")
def vw_submission_history_reporting():

    return spark.read.table(
        f"{GOLD}.fact_submission_history"
    )


# ============================================================
# 6. MONTHLY POLICY REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_monthly_policy_reporting")
def vw_monthly_policy_reporting():

    return spark.read.table(
        f"{GOLD}.fact_monthly_policy_report"
    )


# ============================================================
# 7. PORTFOLIO SUMMARY
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_portfolio_summary")
def vw_portfolio_summary():

    policies = spark.read.table(
        f"{GOLD}.dim_policy"
    )

    return (
        policies
        .groupBy("status")
        .agg(
            dp.countDistinct("policy_id").alias("total_policies")
        )
        .select(
            dp.col("status").alias("policy_status"),
            dp.col("total_policies")
        )
    )


# ============================================================
# 8. BROKER PERFORMANCE
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_broker_performance")
def vw_broker_performance():

    transactions = spark.read.table(
        f"{GOLD}.fact_premium_transactions"
    ).alias("t")

    policies = spark.read.table(
        f"{GOLD}.dim_policy"
    ).alias("p")

    brokers = spark.read.table(
        f"{GOLD}.dim_broker"
    ).alias("b")

    joined = (
        transactions
        .join(
            policies,
            dp.col("t.policy_id") == dp.col("p.policy_id"),
            "left"
        )
        .join(
            brokers,
            dp.col("p.broker_id") == dp.col("b.broker_id"),
            "left"
        )
    )

    return (
        joined
        .groupBy(
            dp.coalesce(dp.col("b.broker_id"), dp.lit("UNKNOWN")).alias("broker_id"),
            dp.coalesce(dp.col("b.broker_name"), dp.lit("Unknown Broker")).alias("broker_name")
        )
        .agg(
            dp.countDistinct("t.txn_id").alias("total_transactions"),
            dp.sum("t.gross_premium_gbp").alias("total_gross_premium_gbp"),
            dp.sum("t.brokerage_amount_gbp").alias("total_brokerage_gbp"),
            dp.sum("t.tax_gbp").alias("total_tax_gbp")
        )
    )


# ============================================================
# 9. MONTHLY PREMIUM TREND
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_monthly_premium_trend")
def vw_monthly_premium_trend():

    monthly = spark.read.table(
        f"{GOLD}.fact_monthly_policy_report"
    )

    return (
        monthly
        .groupBy("period", "origin")
        .agg(
            dp.count("*").alias("total_records"),
            dp.countDistinct("policy_id").alias("total_policies"),
            dp.sum("premium_gbp").alias("total_premium_gbp"),
            dp.sum("claims_paid_gbp").alias("total_claims_paid_gbp")
        )
    )


# ============================================================
# 10. CLAIMS SUMMARY
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_claims_summary")
def vw_claims_summary():

    claims = spark.read.table(
        f"{GOLD}.fact_claims"
    )

    return (
        claims
        .groupBy("status")
        .agg(
            dp.countDistinct("claim_id").alias("total_claims"),
            dp.sum("paid_gbp").alias("total_paid_gbp"),
            dp.sum("reserve_gbp").alias("total_reserve_gbp"),
            dp.countDistinct(
                dp.when(dp.col("policy_found") == True, dp.col("claim_id"))
            ).alias("matched_policy_claims"),
            dp.countDistinct(
                dp.when(dp.col("policy_found") == False, dp.col("claim_id"))
            ).alias("unmatched_policy_claims")
        )
        .select(
            dp.col("status").alias("claim_status"),
            dp.col("total_claims"),
            dp.col("total_paid_gbp"),
            dp.col("total_reserve_gbp"),
            dp.col("matched_policy_claims"),
            dp.col("unmatched_policy_claims")
        )
    )
