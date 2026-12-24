
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "general_insurance_dev"
BRONZE_SCHEMA = "bronze"

# Temporary output names.
# Use these until the existing STREAMING_TABLE names are migrated.
SCD2_TABLES = {
    "policies": (
        ["policy_id"],
        "_ingested_at"
    ),
    "clients": (
        ["client_id"],
        "updated_date"
    ),
    "brokers": (
        ["broker_id"],
        "snapshot_date"
    ),
    "underwriters": (
        ["user_id"],
        "_ingested_at"
    ),
    "ref_fx_rates": (
        ["currency", "month"],
        "_ingested_at"
    ),
}

# Technical columns are not business attributes.
TECHNICAL_COLUMNS = [
    "_rescued_data",
    "_source_file_path",
    "_ingested_at",
    "valid_from",
    "valid_to",
    "is_current",
]


def build_scd2_history(entity, keys, sequence_column):

    source_table = f"{CATALOG}.{BRONZE_SCHEMA}.{entity}"

    # Batch read from Bronze
    df = spark.read.table(source_table)

    # Validate required columns
    required_columns = keys + [sequence_column]

    missing_columns = [
        c for c in required_columns
        if c not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{entity}: Missing columns {missing_columns}"
        )

    # Keep source business columns in the output.
    # updated_date and snapshot_date are retained.
    output_columns = [
        c for c in df.columns
        if c not in TECHNICAL_COLUMNS
    ]

    # Sequence column is excluded from hash comparison.
    # It is still retained in output if it is a business column.
    hash_columns = [
        c for c in output_columns
        if c not in keys
        and c != sequence_column
    ]

    if not hash_columns:
        raise ValueError(
            f"{entity}: No business attributes available for change detection"
        )

    # Remove records with null keys or sequence
    for column_name in required_columns:
        df = df.filter(F.col(column_name).isNotNull())

    # Create temporary business hash
    df = df.withColumn(
        "_business_hash",
        F.sha2(
            F.to_json(
                F.struct(
                    *[F.col(c) for c in hash_columns]
                )
            ),
            256
        )
    )

    # Remove exact repeated records.
    # Source file path and ingestion metadata do not create versions.
    df = df.dropDuplicates(
        keys + [sequence_column] + output_columns
    )

    # Order each entity's records by sequence
    history_window = (
        Window
        .partitionBy(*keys)
        .orderBy(F.col(sequence_column).asc())
    )

    # Get previous business hash
    df = df.withColumn(
        "_previous_hash",
        F.lag("_business_hash").over(history_window)
    )

    # Keep the first record and actual business changes only
    changes = df.filter(
        F.col("_previous_hash").isNull()
        | (
            F.col("_business_hash")
            != F.col("_previous_hash")
        )
    )

    # SCD Type 2 start date
    changes = changes.withColumn(
        "valid_from",
        F.col(sequence_column)
    )

    # Find the next version start date
    version_window = (
        Window
        .partitionBy(*keys)
        .orderBy(F.col("valid_from").asc())
    )

    changes = changes.withColumn(
        "valid_to",
        F.lead("valid_from").over(version_window)
    )

    # Current version = TRUE
    # Historical version = FALSE
    changes = changes.withColumn(
        "is_current",
        F.col("valid_to").isNull()
    )

    # Do not expose temporary hash columns
    final_columns = (
        output_columns
        + ["valid_from", "valid_to", "is_current"]
    )

    final_df = changes.select(
        *[F.col(c) for c in final_columns]
    )

    return final_df


# --------------------------------------------------
# 1. POLICIES
# --------------------------------------------------

@dp.materialized_view(
    name="his_policies_scd2",
    comment="Policies SCD Type 2 history"
)
def his_policies_scd2():

    return build_scd2_history(
        "policies",
        ["policy_id"],
        "_ingested_at"
    )


# --------------------------------------------------
# 2. CLIENTS
# --------------------------------------------------

@dp.materialized_view(
    name="his_clients_scd2",
    comment="Clients SCD Type 2 history"
)
def his_clients_scd2():

    return build_scd2_history(
        "clients",
        ["client_id"],
        "updated_date"
    )


# --------------------------------------------------
# 3. BROKERS
# --------------------------------------------------

@dp.materialized_view(
    name="his_brokers_scd2",
    comment="Brokers SCD Type 2 history"
)
def his_brokers_scd2():

    return build_scd2_history(
        "brokers",
        ["broker_id"],
        "snapshot_date"
    )


# --------------------------------------------------
# 4. UNDERWRITERS
# --------------------------------------------------

@dp.materialized_view(
    name="his_underwriters_scd2",
    comment="Underwriters SCD Type 2 history"
)
def his_underwriters_scd2():

    return build_scd2_history(
        "underwriters",
        ["user_id"],
        "_ingested_at"
    )


# --------------------------------------------------
# 5. REF FX RATES
# --------------------------------------------------

@dp.materialized_view(
    name="his_ref_fx_rates_scd2",
    comment="FX rates SCD Type 2 history"
)
def his_ref_fx_rates_scd2():

    return build_scd2_history(
        "ref_fx_rates",
        ["currency", "month"],
        "_ingested_at"
    )
