
# ============================================================
# POWER BI CONSUMPTION VIEWS
# Creates reporting views for Power BI consumption.
# Source: Gold layer
# Target: Consumption schema
# ============================================================

CATALOG = "general_insurance_dev"
GOLD = f"{CATALOG}.gold"
CONSUMPTION = f"{CATALOG}.consumption"

# Create Consumption schema if it does not exist
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CONSUMPTION}")


# ============================================================
# 1. PREMIUM REPORTING VIEW
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW {CONSUMPTION}.vw_premium_reporting AS
SELECT
    t.txn_id,
    t.policy_id,
    t.txn_date,
    t.txn_type,
    t.cover_section,

    t.gross_premium,
    t.gross_premium_gbp,
    t.brokerage_amount,
    t.brokerage_amount_gbp,
    t.tax,
    t.tax_gbp,

    t.currency,
    t.fx_status,
    t.txn_date_valid,
    t.policy_found,
    t.uniq_trans_head,

    p.policy_ref,
    p.status AS policy_status,
    p.inception_date,
    p.expiry_date,

    b.broker_id,
    b.broker_name,

    c.client_id,
    c.client_name,

    d.department_code,
    d.department_name,
    d.line_of_business

FROM {GOLD}.fact_premium_transactions t

LEFT JOIN {GOLD}.dim_policy p
    ON t.policy_id = p.policy_id

LEFT JOIN {GOLD}.dim_broker b
    ON p.broker_id = b.broker_id

LEFT JOIN {GOLD}.dim_client c
    ON p.client_id = c.client_id

LEFT JOIN {GOLD}.dim_department d
    ON p.department_code = d.department_code
""")


# ============================================================
# 2. CLAIMS REPORTING VIEW
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW {CONSUMPTION}.vw_claims_reporting AS
SELECT
    t.claim_id,
    t.policy_id,
    t.loss_date,
    t.reported_date,
    t.status AS claim_status,

    t.paid,
    t.paid_gbp,
    t.reserve,
    t.reserve_gbp,

    t.currency,
    t.fx_status,
    t.snapshot_date,
    t.policy_found,

    p.policy_ref,
    p.status AS policy_status,

    b.broker_id,
    b.broker_name,

    c.client_id,
    c.client_name,

    d.department_code,
    d.department_name,
    d.line_of_business

FROM {GOLD}.fact_claims t

LEFT JOIN {GOLD}.dim_policy p
    ON t.policy_id = p.policy_id

LEFT JOIN {GOLD}.dim_broker b
    ON p.broker_id = b.broker_id

LEFT JOIN {GOLD}.dim_client c
    ON p.client_id = c.client_id

LEFT JOIN {GOLD}.dim_department d
    ON p.department_code = d.department_code
""")


# ============================================================
# 3. SUBMISSION REPORTING VIEW
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW {CONSUMPTION}.vw_submission_reporting AS
SELECT
    s.submission_id,
    s.broker_id,
    s.client_id,
    s.underwriter_id,
    s.product_code,

    s.received_date,
    s.received_date_valid,

    s.stage,
    s.stage_clean,
    s.stage_mapped,

    s.requested_limit,
    s.requested_limit_gbp,
    s.currency,
    s.fx_status,
    s.snapshot_date,

    s.broker_name,
    s.client_name,
    s.user_name AS underwriter_name,
    s.product_name,

    u.is_active_flag AS underwriter_is_active

FROM {GOLD}.fact_submissions s

LEFT JOIN {GOLD}.dim_underwriter u
    ON s.underwriter_id = u.user_id
""")


# ============================================================
# 4. QUOTE REPORTING VIEW
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW {CONSUMPTION}.vw_quote_reporting AS
SELECT *
FROM {GOLD}.fact_quotes
""")


# ============================================================
# 5. SUBMISSION HISTORY REPORTING VIEW
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW {CONSUMPTION}.vw_submission_history_reporting AS
SELECT *
FROM {GOLD}.fact_submission_history
""")


# ============================================================
# 6. MONTHLY POLICY REPORTING VIEW
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW {CONSUMPTION}.vw_monthly_policy_reporting AS
SELECT *
FROM {GOLD}.fact_monthly_policy_report
""")


# ============================================================
# 7. PORTFOLIO SUMMARY VIEW
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW {CONSUMPTION}.vw_portfolio_summary AS
SELECT
    status AS policy_status,
    COUNT(DISTINCT policy_id) AS total_policies

FROM {GOLD}.dim_policy

GROUP BY status
""")


# ============================================================
# 8. BROKER PERFORMANCE VIEW
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW {CONSUMPTION}.vw_broker_performance AS
SELECT
    COALESCE(b.broker_id, 'UNKNOWN') AS broker_id,
    COALESCE(b.broker_name, 'Unknown Broker') AS broker_name,

    COUNT(DISTINCT t.txn_id) AS total_transactions,

    SUM(t.gross_premium_gbp) AS total_gross_premium_gbp,
    SUM(t.brokerage_amount_gbp) AS total_brokerage_gbp,
    SUM(t.tax_gbp) AS total_tax_gbp

FROM {GOLD}.fact_premium_transactions t

LEFT JOIN {GOLD}.dim_policy p
    ON t.policy_id = p.policy_id

LEFT JOIN {GOLD}.dim_broker b
    ON p.broker_id = b.broker_id

GROUP BY
    COALESCE(b.broker_id, 'UNKNOWN'),
    COALESCE(b.broker_name, 'Unknown Broker')
""")


# ============================================================
# 9. MONTHLY PREMIUM TREND VIEW
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW {CONSUMPTION}.vw_monthly_premium_trend AS
SELECT
    period,
    origin,

    COUNT(*) AS total_records,
    COUNT(DISTINCT policy_id) AS total_policies,

    SUM(premium_gbp) AS total_premium_gbp,
    SUM(claims_paid_gbp) AS total_claims_paid_gbp

FROM {GOLD}.fact_monthly_policy_report

GROUP BY
    period,
    origin
""")


# ============================================================
# 10. CLAIMS SUMMARY VIEW
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW {CONSUMPTION}.vw_claims_summary AS
SELECT
    status AS claim_status,

    COUNT(DISTINCT claim_id) AS total_claims,

    SUM(paid_gbp) AS total_paid_gbp,
    SUM(reserve_gbp) AS total_reserve_gbp,

    SUM(
        CASE
            WHEN policy_found = TRUE THEN 1
            ELSE 0
        END
    ) AS matched_policy_claims,

    SUM(
        CASE
            WHEN policy_found = FALSE THEN 1
            ELSE 0
        END
    ) AS unmatched_policy_claims

FROM {GOLD}.fact_claims

GROUP BY status
""")


# ============================================================
# COMPLETION
# ============================================================

print("Power BI Consumption views created successfully.")

VIEW_NAMES = [
    "vw_premium_reporting",
    "vw_claims_reporting",
    "vw_submission_reporting",
    "vw_quote_reporting",
    "vw_submission_history_reporting",
    "vw_monthly_policy_reporting",
    "vw_portfolio_summary",
    "vw_broker_performance",
    "vw_monthly_premium_trend",
    "vw_claims_summary"
]

for view_name in VIEW_NAMES:
    print(f"Created: {CONSUMPTION}.{view_name}")
