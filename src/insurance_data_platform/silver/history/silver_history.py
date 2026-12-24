
from pyspark import pipelines as dp
from pyspark.sql import functions as F


CATALOG = "general_insurance_dev"

# Entity -> (Business key, Sequence column)
SCD2_TABLES = {
    "policies":      (["policy_id"], "_ingested_at"),
    "clients":       (["client_id"], "updated_date"),
    "brokers":       (["broker_id"], "snapshot_date"),
    "underwriters":  (["user_id"], "_ingested_at"),
    "ref_fx_rates":  (["currency", "month"], "_ingested_at"),
}


# Technical columns should not create new business history versions
TECHNICAL_COLUMNS = [
    "_rescued_data",
    "_source_file_path",
    "_ingested_at",
]


def prepare_source(table, keys, seq):

    source_table = f"{CATALOG}.bronze.{table}"

    # Read Bronze as a streaming source
    df = spark.readStream.table(source_table)

    # Validate required columns
    required_columns = keys + [seq]

    missing_columns = [
        c for c in required_columns
        if c not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{table}: Missing required columns: {missing_columns}"
        )

    # Identify business columns
    business_columns = [
        c for c in df.columns
        if c not in TECHNICAL_COLUMNS
        and c != seq
        and c not in ["valid_from", "valid_to", "is_current"]
    ]

    # Remove identical business records.
    # Different source file paths do not make a new business record.
    dedup_columns = list(dict.fromkeys(
        keys + [seq] + business_columns
    ))

    df = df.dropDuplicates(dedup_columns)

    return df


# --------------------------------------------------
# 1. POLICIES
# --------------------------------------------------

@dp.temporary_view(name="stg_policies_history")
def stg_policies_history():

    return prepare_source(
        "policies",
        ["policy_id"],
        "_ingested_at"
    )


dp.create_streaming_table(name="his_policies")

dp.create_auto_cdc_flow(
    target="his_policies",
    source="stg_policies_history",
    keys=["policy_id"],
    sequence_by=F.col("_ingested_at"),
    stored_as_scd_type="2",
    track_history_except_column_list=[
        "_rescued_data",
        "_source_file_path",
        "_ingested_at"
    ]
)


# --------------------------------------------------
# 2. CLIENTS
# --------------------------------------------------

@dp.temporary_view(name="stg_clients_history")
def stg_clients_history():

    return prepare_source(
        "clients",
        ["client_id"],
        "updated_date"
    )


dp.create_streaming_table(name="his_clients")

dp.create_auto_cdc_flow(
    target="his_clients",
    source="stg_clients_history",
    keys=["client_id"],
    sequence_by=F.col("updated_date"),
    stored_as_scd_type="2",
    track_history_except_column_list=[
        "_rescued_data",
        "_source_file_path",
        "_ingested_at",
        "updated_date"
    ]
)


# --------------------------------------------------
# 3. BROKERS
# --------------------------------------------------

@dp.temporary_view(name="stg_brokers_history")
def stg_brokers_history():

    return prepare_source(
        "brokers",
        ["broker_id"],
        "snapshot_date"
    )


dp.create_streaming_table(name="his_brokers")

dp.create_auto_cdc_flow(
    target="his_brokers",
    source="stg_brokers_history",
    keys=["broker_id"],
    sequence_by=F.col("snapshot_date"),
    stored_as_scd_type="2",
    track_history_except_column_list=[
        "_rescued_data",
        "_source_file_path",
        "_ingested_at",
        "snapshot_date"
    ]
)


# --------------------------------------------------
# 4. UNDERWRITERS
# --------------------------------------------------

@dp.temporary_view(name="stg_underwriters_history")
def stg_underwriters_history():

    return prepare_source(
        "underwriters",
        ["user_id"],
        "_ingested_at"
    )


dp.create_streaming_table(name="his_underwriters")

dp.create_auto_cdc_flow(
    target="his_underwriters",
    source="stg_underwriters_history",
    keys=["user_id"],
    sequence_by=F.col("_ingested_at"),
    stored_as_scd_type="2",
    track_history_except_column_list=[
        "_rescued_data",
        "_source_file_path",
        "_ingested_at"
    ]
)


# --------------------------------------------------
# 5. REF FX RATES
# --------------------------------------------------

@dp.temporary_view(name="stg_ref_fx_rates_history")
def stg_ref_fx_rates_history():

    return prepare_source(
        "ref_fx_rates",
        ["currency", "month"],
        "_ingested_at"
    )


dp.create_streaming_table(name="his_ref_fx_rates")

dp.create_auto_cdc_flow(
    target="his_ref_fx_rates",
    source="stg_ref_fx_rates_history",
    keys=["currency", "month"],
    sequence_by=F.col("_ingested_at"),
    stored_as_scd_type="2",
    track_history_except_column_list=[
        "_rescued_data",
        "_source_file_path",
        "_ingested_at"
    ]
)
