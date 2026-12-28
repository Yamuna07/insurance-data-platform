
# ============================================================
# POWER BI CONSUMPTION LAYER
# Creates 10 Lakeflow Materialized Views
# Source : Gold layer
# Target : Consumption schema
# Execution: Lakeflow Pipeline
# ============================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = "general_insurance_dev"
GOLD = f"{CATALOG}.gold"
CONSUMPTION = f"{CATALOG}.consumption"


# ============================================================
# 1. PREMIUM REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_premium_reporting")
def vw_premium_reporting():

    t = spark.read.table(f"{GOLD}.fact_premium_transactions").alias("t")
    p = spark.read.table(f"{GOLD}.dim_policy").alias("p")
    b = spark.read.table(f"{GOLD}.dim_broker").alias("b")
    c = spark.read.table(f"{GOLD}.dim_client").alias("c")
    d = spark.read.table(f"{GOLD}.dim_department").alias("d")

    return (
        t.join(p, F.col("t.policy_id") == F.col("p.policy_id"), "left")
         .join(b, F.col("p.broker_id") == F.col("b.broker_id"), "left")
         .join(c, F.col("p.client_id") == F.col("c.client_id"), "left")
         .join(d, F.col("p.department_code") == F.col("d.department_code"), "left")
         .select(
             F.col("t.txn_id"),
             F.col("t.policy_id"),
             F.col("t.txn_date"),
             F.col("t.txn_type"),
             F.col("t.cover_section"),
             F.col("t.gross_premium"),
             F.col("t.gross_premium_gbp"),
             F.col("t.brokerage_amount"),
             F.col("t.brokerage_amount_gbp"),
             F.col("t.tax"),
             F.col("t.tax_gbp"),
             F.col("t.currency"),
             F.col("t.fx_status"),
             F.col("t.txn_date_valid"),
             F.col("t.policy_found"),
             F.col("t.uniq_trans_head"),
             F.col("p.policy_ref"),
             F.col("p.status").alias("policy_status"),
             F.col("p.inception_date"),
             F.col("p.expiry_date"),
             F.col("b.broker_id"),
             F.col("b.broker_name"),
             F.col("c.client_id"),
             F.col("c.client_name"),
             F.col("d.department_code"),
             F.col("d.department_name"),
             F.col("d.line_of_business")
         )
    )


# ============================================================
# 2. CLAIMS REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_claims_reporting")
def vw_claims_reporting():

    t = spark.read.table(f"{GOLD}.fact_claims").alias("t")
    p = spark.read.table(f"{GOLD}.dim_policy").alias("p")
    b = spark.read.table(f"{GOLD}.dim_broker").alias("b")
    c = spark.read.table(f"{GOLD}.dim_client").alias("c")
    d = spark.read.table(f"{GOLD}.dim_department").alias("d")

    return (
        t.join(p, F.col("t.policy_id") == F.col("p.policy_id"), "left")
         .join(b, F.col("p.broker_id") == F.col("b.broker_id"), "left")
         .join(c, F.col("p.client_id") == F.col("c.client_id"), "left")
         .join(d, F.col("p.department_code") == F.col("d.department_code"), "left")
         .select(
             F.col("t.claim_id"),
             F.col("t.policy_id"),
             F.col("t.loss_date"),
             F.col("t.reported_date"),
             F.col("t.status").alias("claim_status"),
             F.col("t.paid"),
             F.col("t.paid_gbp"),
             F.col("t.reserve"),
             F.col("t.reserve_gbp"),
             F.col("t.currency"),
             F.col("t.fx_status"),
             F.col("t.snapshot_date"),
             F.col("t.policy_found"),
             F.col("p.policy_ref"),
             F.col("p.status").alias("policy_status"),
             F.col("b.broker_id"),
             F.col("b.broker_name"),
             F.col("c.client_id"),
             F.col("c.client_name"),
             F.col("d.department_code"),
             F.col("d.department_name"),
             F.col("d.line_of_business")
         )
    )


# ============================================================
# 3. SUBMISSION REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_submission_reporting")
def vw_submission_reporting():

    s = spark.read.table(f"{GOLD}.fact_submissions").alias("s")
    u = spark.read.table(f"{GOLD}.dim_underwriter").alias("u")

    return (
        s.join(
            u,
            F.col("s.underwriter_id") == F.col("u.user_id"),
            "left"
        )
        .select(
            F.col("s.submission_id"),
            F.col("s.broker_id"),
            F.col("s.client_id"),
            F.col("s.underwriter_id"),
            F.col("s.product_code"),
            F.col("s.received_date"),
            F.col("s.received_date_valid"),
            F.col("s.stage"),
            F.col("s.stage_clean"),
            F.col("s.stage_mapped"),
            F.col("s.requested_limit"),
            F.col("s.requested_limit_gbp"),
            F.col("s.currency"),
            F.col("s.fx_status"),
            F.col("s.snapshot_date"),
            F.col("s.broker_name"),
            F.col("s.client_name"),
            F.col("s.user_name").alias("underwriter_name"),
            F.col("s.product_name"),
            F.col("u.is_active_flag").alias("underwriter_is_active")
        )
    )


# ============================================================
# 4. QUOTE REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_quote_reporting")
def vw_quote_reporting():

    return spark.read.table(f"{GOLD}.fact_quotes")


# ============================================================
# 5. SUBMISSION HISTORY REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_submission_history_reporting")
def vw_submission_history_reporting():

    return spark.read.table(f"{GOLD}.fact_submission_history")


# ============================================================
# 6. MONTHLY POLICY REPORTING
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_monthly_policy_reporting")
def vw_monthly_policy_reporting():

    return spark.read.table(f"{GOLD}.fact_monthly_policy_report")


# ============================================================
# 7. PORTFOLIO SUMMARY
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_portfolio_summary")
def vw_portfolio_summary():

    policies = spark.read.table(f"{GOLD}.dim_policy")

    return (
        policies
        .groupBy("status")
        .agg(
            F.countDistinct("policy_id").alias("total_policies")
        )
        .select(
            F.col("status").alias("policy_status"),
            F.col("total_policies")
        )
    )


# ============================================================
# 8. BROKER PERFORMANCE
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_broker_performance")
def vw_broker_performance():

    t = spark.read.table(f"{GOLD}.fact_premium_transactions").alias("t")
    p = spark.read.table(f"{GOLD}.dim_policy").alias("p")
    b = spark.read.table(f"{GOLD}.dim_broker").alias("b")

    joined = (
        t.join(p, F.col("t.policy_id") == F.col("p.policy_id"), "left")
         .join(b, F.col("p.broker_id") == F.col("b.broker_id"), "left")
    )

    return (
        joined
        .groupBy(
            F.coalesce(F.col("b.broker_id"), F.lit("UNKNOWN")).alias("broker_id"),
            F.coalesce(F.col("b.broker_name"), F.lit("Unknown Broker")).alias("broker_name")
        )
        .agg(
            F.countDistinct("t.txn_id").alias("total_transactions"),
            F.sum("t.gross_premium_gbp").alias("total_gross_premium_gbp"),
            F.sum("t.brokerage_amount_gbp").alias("total_brokerage_gbp"),
            F.sum("t.tax_gbp").alias("total_tax_gbp")
        )
    )


# ============================================================
# 9. MONTHLY PREMIUM TREND
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_monthly_premium_trend")
def vw_monthly_premium_trend():

    monthly = spark.read.table(f"{GOLD}.fact_monthly_policy_report")

    return (
        monthly
        .groupBy("period", "origin")
        .agg(
            F.count("*").alias("total_records"),
            F.countDistinct("policy_id").alias("total_policies"),
            F.sum("premium_gbp").alias("total_premium_gbp"),
            F.sum("claims_paid_gbp").alias("total_claims_paid_gbp")
        )
    )


# ============================================================
# 10. CLAIMS SUMMARY
# ============================================================

@dp.materialized_view(name=f"{CONSUMPTION}.vw_claims_summary")
def vw_claims_summary():

    claims = spark.read.table(f"{GOLD}.fact_claims")

    return (
        claims
        .groupBy("status")
        .agg(
            F.countDistinct("claim_id").alias("total_claims"),
            F.sum("paid_gbp").alias("total_paid_gbp"),
            F.sum("reserve_gbp").alias("total_reserve_gbp"),

            F.countDistinct(
                F.when(F.col("policy_found") == True, F.col("claim_id"))
            ).alias("matched_policy_claims"),

            F.countDistinct(
                F.when(F.col("policy_found") == False, F.col("claim_id"))
            ).alias("unmatched_policy_claims")
        )
        .select(
            F.col("status").alias("claim_status"),
            F.col("total_claims"),
            F.col("total_paid_gbp"),
            F.col("total_reserve_gbp"),
            F.col("matched_policy_claims"),
            F.col("unmatched_policy_claims")
        )
    )
