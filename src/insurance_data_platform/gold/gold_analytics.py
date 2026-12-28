from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = "general_insurance_dev"
GOLD = f"{CATALOG}.gold"
SILVER = f"{CATALOG}.silver"


# Helper function to read Silver TSF tables
def tsf(table_name):
    return spark.read.table(f"{SILVER}.tsf_{table_name}")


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