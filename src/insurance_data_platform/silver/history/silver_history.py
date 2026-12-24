
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "general_insurance_dev"

# Entity -> (Business key, Sequence column)
SCD2_TABLES = {
    "policies": (["policy_id"], "_ingested_at"),
    "clients": (["client_id"], "updated_date"),
    "brokers": (["broker_id"], "snapshot_date"),
    "underwriters": (["user_id"], "_ingested_at"),
    "ref_fx_rates": (["currency", "month"], "_ingested_at"),
}

TECHNICAL_COLUMNS = [
    "_rescued_data",
    "_source_file_path",
    "_ingested_at",
    "valid_from",
    "valid_to",
    "is_current",
]


def build_scd2_history(entity, keys, sequence_column):

    source_table = f"{CATALOG}.bronze.{entity}"

    # Read complete Bronze history
    df = spark.read.table(source_table)

    # Validate required columns
    required_columns = keys + [sequence_column]

    missing_columns = [
        c for c in required_columns
        if c not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{entity}: Missing required columns: {missing_columns}"
        )

    # Remove records with null keys or sequence
    for column_name in required_columns:
        df = df.filter(F.col(column_name).isNotNull())

    # Business columns for final history table
    output_columns = [
        c for c in df.columns
        if c not in TECHNICAL_COLUMNS
    ]

    # Columns used for business change detection
    hash_columns = [
        c for c in output_columns
        if c not in keys
        and c != sequence_column
    ]

    if not hash_columns:
        raise ValueError(
            f"{entity}: No business columns for change detection"
        )

    # Temporary hash for detecting business changes
    df = df.withColumn(
        "_business_hash",
        F.sha2(
            F.to_json(
                F.struct(*[F.col(c) for c in hash_columns])
            ),
            256
        )
    )

    # Remove identical repeated records
    df = df.dropDuplicates(
        keys + [sequence_column] + output_columns
    )

    # Check for conflicting records with same key and sequence
    conflict_window = (
        Window
        .partitionBy(*(keys + [sequence_column]))
    )

    df = df.withColumn(
        "_hash_count",
        F.countDistinct("_business_hash").over(conflict_window)
    )

    df = df.filter(F.col("_hash_count") == 1)

    # Order records by business key and sequence
    history_window = (
        Window
        .partitionBy(*keys)
        .orderBy(F.col(sequence_column).asc())
    )

    # Compare with previous business record
    df = df.withColumn(
        "_previous_hash",
        F.lag("_business_hash").over(history_window)
    )

    # Keep first record and actual business changes
    changes = df.filter(
        F.col("_previous_hash").isNull()
        | (
            F.col("_business_hash")
            != F.col("_previous_hash")
        )
    )

    # SCD Type 2 valid_from
    changes = changes.withColumn(
        "valid_from",
        F.col(sequence_column)
    )

    # Find next version's start date
    version_window = (
        Window
        .partitionBy(*keys)
        .orderBy(F.col("valid_from").asc())
    )

    changes = changes.withColumn(
        "valid_to",
        F.lead("valid_from").over(version_window)
    )

    # Current record = TRUE
    # Historical record = FALSE
    changes = changes.withColumn(
        "is_current",
        F.col("valid_to").isNull()
    )

    # Final output: no temporary hash columns
    final_columns = (
        output_columns
        + ["valid_from", "valid_to", "is_current"]
    )

    return changes.select(
        *[F.col(c) for c in final_columns]
    )


# --------------------------------------------------
# 1. POLICIES
# --------------------------------------------------

@dp.materialized_view(
    name="his_policies",
    comment="Policies SCD Type 2 history"
)
def his_policies():

    return build_scd2_history(
        "policies",
        ["policy_id"],
        "_ingested_at"
    )


# --------------------------------------------------
# 2. CLIENTS
# --------------------------------------------------

@dp.materialized_view(
    name="his_clients",
    comment="Clients SCD Type 2 history"
)
def his_clients():

    return build_scd2_history(
        "clients",
        ["client_id"],
        "updated_date"
    )


# --------------------------------------------------
# 3. BROKERS
# --------------------------------------------------

@dp.materialized_view(
    name="his_brokers",
    comment="Brokers SCD Type 2 history"
)
def his_brokers():

    return build_scd2_history(
        "brokers",
        ["broker_id"],
        "snapshot_date"
    )


# --------------------------------------------------
# 4. UNDERWRITERS
# --------------------------------------------------

@dp.materialized_view(
    name="his_underwriters",
    comment="Underwriters SCD Type 2 history"
)
def his_underwriters():

    return build_scd2_history(
        "underwriters",
        ["user_id"],
        "_ingested_at"
    )


# --------------------------------------------------
# 5. REF FX RATES
# --------------------------------------------------

@dp.materialized_view(
    name="his_ref_fx_rates",
    comment="FX rates SCD Type 2 history"
)
def his_ref_fx_rates():

    return build_scd2_history(
        "ref_fx_rates",
        ["currency", "month"],
        "_ingested_at"
    )
