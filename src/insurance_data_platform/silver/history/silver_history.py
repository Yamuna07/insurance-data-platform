
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "general_insurance_dev"
SILVER_SCHEMA = "silver"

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
    target_table = f"{CATALOG}.{SILVER_SCHEMA}.his_{entity}"

    print(f"Processing: {source_table}")

    # Read complete Bronze history as a batch
    df = spark.read.table(source_table)

    # Validate required columns
    required = keys + [sequence_column]

    missing = [c for c in required if c not in df.columns]

    if missing:
        raise ValueError(
            f"{entity}: Missing required columns: {missing}"
        )

    # Business columns exclude technical and sequence columns
    business_columns = [
        c for c in df.columns
        if c not in TECHNICAL_COLUMNS
        and c != sequence_column
    ]

    if not business_columns:
        raise ValueError(
            f"{entity}: No business columns found"
        )

    # Reject records without keys or sequence values
    invalid = df.filter(
        F.expr(
            " OR ".join(
                [f"`{c}` IS NULL" for c in keys + [sequence_column]]
            )
        )
    )

    if invalid.limit(1).count() > 0:
        raise ValueError(
            f"{entity}: Null business key or sequence value found"
        )

    # Create a hash from business data.
    # Technical metadata does not create a new version.
    df = df.withColumn(
        "_business_hash",
        F.sha2(
            F.to_json(
                F.struct(*[F.col(c) for c in business_columns])
            ),
            256
        )
    )

    # Same key + same sequence must not contain conflicting data
    conflicts = (
        df.groupBy(*(keys + [sequence_column]))
        .agg(
            F.countDistinct("_business_hash").alias("versions")
        )
        .filter(F.col("versions") > 1)
    )

    if conflicts.limit(1).count() > 0:
        raise ValueError(
            f"{entity}: Conflicting records found for the same "
            f"business key and sequence. Investigate Bronze data."
        )

    # Remove identical repeated records
    df = df.dropDuplicates(
        keys + [sequence_column] + business_columns
    )

    # Order records for each business key
    history_window = (
        Window
        .partitionBy(*keys)
        .orderBy(F.col(sequence_column).asc())
    )

    # Compare each record with its previous version
    df = df.withColumn(
        "_previous_hash",
        F.lag("_business_hash").over(history_window)
    )

    # Keep only the first record and actual business changes
    changes = df.filter(
        F.col("_previous_hash").isNull()
        | (F.col("_business_hash") != F.col("_previous_hash"))
    )

    # Create valid_from
    changes = changes.withColumn(
        "valid_from",
        F.col(sequence_column)
    )

    # Find the next version's start date
    version_window = (
        Window
        .partitionBy(*keys)
        .orderBy(F.col("valid_from").asc())
    )

    changes = changes.withColumn(
        "valid_to",
        F.lead("valid_from").over(version_window)
    )

    # Current record has no next version
    changes = changes.withColumn(
        "is_current",
        F.col("valid_to").isNull()
    )

    # Final physical history table
    final_df = changes.select(
        *[F.col(c) for c in business_columns],
        F.col("valid_from"),
        F.col("valid_to"),
        F.col("is_current")
    )

    # Full rebuild from Bronze history
    (
        final_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"Completed: {target_table}")
    print(f"History records: {final_df.count()}")


# Build SCD Type 2 history for all entities
for entity, (keys, sequence_column) in SCD2_TABLES.items():

    build_scd2_history(
        entity,
        keys,
        sequence_column
    )

print("All SCD Type 2 history tables created successfully.")
