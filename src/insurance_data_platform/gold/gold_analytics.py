
from pyspark import pipelines as dp

CATALOG = "general_insurance_dev"
GOLD = f"{CATALOG}.gold"
SILVER = f"{CATALOG}.silver"


# ============================================================
# COMMON HELPER
# ============================================================

def tsf(table_name):
    return spark.read.table(f"{SILVER}.tsf_{table_name}")


# ============================================================
# 1. DIMENSIONS (8 TABLES)
# ============================================================

# 1. DIM POLICY
@dp.materialized_view(name=f"{GOLD}.dim_policy")
def dim_policy():
    return tsf("policies").select(
        "policy_id",
        "policy_ref",
        "quote_id",
        "broker_id",
        "client_id",
        "department_code",
        "inception_date",
        "expiry_date",
        "status",
        "currency",
        "inception_date_valid",
        "expiry_date_valid"
    )


# 2. DIM CLIENT
@dp.materialized_view(name=f"{GOLD}.dim_client")
def dim_client():
    return tsf("clients").select(
        "client_id",
        "client_name",
        "industry_code",
        "country_code",
        "postcode",
        "broker_id",
        "contact_email",
        "contact_phone",
        "updated_date"
    )


# 3. DIM BROKER
@dp.materialized_view(name=f"{GOLD}.dim_broker")
def dim_broker():
    return tsf("brokers").select(
        "broker_id",
        "broker_name",
        "country_code",
        "region",
        "address",
        "status",
        "onboarded_date",
        "snapshot_date"
    )


# 4. DIM UNDERWRITER
@dp.materialized_view(name=f"{GOLD}.dim_underwriter")
def dim_underwriter():
    return tsf("underwriters").select(
        "user_id",
        "user_name",
        "department_code",
        "team",
        "is_active_source",
        "is_active_flag"
    )


# 5. DIM PRODUCT
@dp.materialized_view(name=f"{GOLD}.dim_product")
def dim_product():
    return tsf("ref_products").select(
        "product_code",
        "product_name",
        "department_code",
        "_ingested_at"
    )


# 6. DIM DEPARTMENT
@dp.materialized_view(name=f"{GOLD}.dim_department")
def dim_department():
    return tsf("ref_departments").select(
        "department_code",
        "department_name",
        "line_of_business",
        "_ingested_at"
    )


# 7. DIM INDUSTRY
@dp.materialized_view(name=f"{GOLD}.dim_industry")
def dim_industry():
    return tsf("ref_industries").select(
        "industry_code",
        "industry_name",
        "_ingested_at"
    )


# 8. DIM COUNTRY
@dp.materialized_view(name=f"{GOLD}.dim_country")
def dim_country():
    return tsf("ref_countries").select(
        "country_code",
        "country_name",
        "region",
        "_ingested_at"
    )


# ============================================================
# 2. FACT TABLES (6 TABLES)
# ============================================================

# 1. FACT PREMIUM TRANSACTIONS
@dp.materialized_view(name=f"{GOLD}.fact_premium_transactions")
def fact_premium_transactions():
    return tsf("premium_transactions").select(
        "txn_id",
        "policy_id",
        "txn_date",
        "txn_type",
        "cover_section",
        "gross_premium",
        "gross_premium_gbp",
        "brokerage_amount",
        "brokerage_amount_gbp",
        "tax",
        "tax_gbp",
        "currency",
        "fx_status",
        "txn_date_valid",
        "policy_found",
        "uniq_trans_head",
        "_ingested_at"
    )


# 2. FACT CLAIMS
@dp.materialized_view(name=f"{GOLD}.fact_claims")
def fact_claims():
    return tsf("claims").select(
        "claim_id",
        "policy_id",
        "loss_date",
        "reported_date",
        "status",
        "paid",
        "paid_gbp",
        "reserve",
        "reserve_gbp",
        "currency",
        "fx_status",
        "snapshot_date",
        "policy_found",
        "_ingested_at"
    )


# 3. FACT QUOTES
@dp.materialized_view(name=f"{GOLD}.fact_quotes")
def fact_quotes():
    return tsf("quotes").select(
        "quote_id",
        "submission_id",
        "quote_version",
        "quote_date",
        "valid_until",
        "status",
        "quoted_premium",
        "quoted_premium_gbp",
        "brokerage_pct",
        "currency",
        "fx_status",
        "_ingested_at"
    )


# 4. FACT SUBMISSIONS
@dp.materialized_view(name=f"{GOLD}.fact_submissions")
def fact_submissions():
    return tsf("submissions").select(
        "submission_id",
        "broker_id",
        "client_id",
        "underwriter_id",
        "product_code",
        "received_date",
        "received_date_valid",
        "stage",
        "stage_clean",
        "stage_mapped",
        "requested_limit",
        "requested_limit_gbp",
        "currency",
        "fx_status",
        "snapshot_date",
        "broker_name",
        "client_name",
        "user_name",
        "product_name",
        "_ingested_at"
    )


# 5. FACT SUBMISSION HISTORY
@dp.materialized_view(name=f"{GOLD}.fact_submission_history")
def fact_submission_history():
    return tsf("submission_history").select(
        "submission_id",
        "stage",
        "stage_clean",
        "stage_mapped",
        "changed_by",
        "changed_date",
        "_ingested_at"
    )


# 6. FACT MONTHLY POLICY REPORT
@dp.materialized_view(name=f"{GOLD}.fact_monthly_policy_report")
def fact_monthly_policy_report():
    return tsf("monthly_policy_report").select(
        "policy_id",
        "period",
        "period_source",
        "origin",
        "premium",
        "premium_gbp",
        "claims_paid",
        "claims_paid_gbp",
        "currency",
        "fx_status",
        "_ingested_at"
    )
