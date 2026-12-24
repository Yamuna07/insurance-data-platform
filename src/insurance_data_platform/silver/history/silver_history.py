from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "general_insurance_dev"

# Entity -> (Business key, sequence column)
SCD2_TABLES = {
    "policies":      (["policy_id"], "_ingested_at"),
    "clients":       (["client_id"], "updated_date"),
    "brokers":       (["broker_id"], "snapshot_date"),
    "underwriters":  (["user_id"], "_ingested_at"),
    "ref_fx_rates":  (["currency", "month"], "_ingested_at"),
}

TECHNICAL_COLUMNS = [
    "_rescued_data",
    "_source_file_path",
    "_ingested_at"
]


def create_history(table, keys, seq):

    source_table = f"{CATALOG}.bronze.{table}"
    target_table = f"{CATALOG}.silver.his_{table}"

    print(f"Starting history: {table}")

    # 1. Read Bronze records
    df = spark.read.table(source_table)

    # 2. Validate required columns
    required = keys + [seq]
    missing = [c for c in required if c not in df.columns]

    if missing:
        raise ValueError(
            f"{table}: Missing required columns: {missing}"
        )

    # 3. Convert sequence column to timestamp
    if seq in ("updated_date", "snapshot_date"):
        df = df.withColumn(
            seq,
            F.to_timestamp(
                F.to_date(F.trim(F.col(seq).cast("string")))
            )
        )
    else:
        df = df.withColumn(
            seq,
            F.to_timestamp(F.col(seq))
        )

    # 4. Remove records without business keys or sequence
    df = df.dropna(subset=keys + [seq])

    # 5. Remove exact duplicate records
    df = df.dropDuplicates()

    # 6. Check for conflicting records with the same key and sequence
    conflicts = (
        df.groupBy(*(keys + [seq]))
          .count()
          .filter(F.col("count") > 1)
          .limit(1)
          .collect()
    )

    if conflicts:
        raise ValueError(
            f"{table}: Different records have the same business key "
            f"and sequence value. Resolve these duplicates first."
        )

    # 7. Identify business columns
    # Sequence and ingestion metadata should not create
    # a new version when business data has not changed.
    hash_columns = [
        c for c in df.columns
        if c not in TECHNICAL_COLUMNS and c != seq
    ]

    if not hash_columns:
        raise ValueError(
            f"{table}: No business columns available for change detection."
        )

    # 8. Generate hash to detect business changes
    df = df.withColumn(
        "_row_hash",
        F.sha2(
            F.to_json(
                F.struct(*[F.col(c) for c in hash_columns])
            ),
            256
        )
    )

    # 9. Order versions by business key and sequence
    history_window = (
        Window.partitionBy(*keys)
              .orderBy(F.col(seq).asc())
    )

    # 10. Compare current record with previous record
    df = df.withColumn(
        "_previous_hash",
        F.lag("_row_hash").over(history_window)
    )

    # 11. Keep first record and actual business changes
    df = df.filter(
        F.col("_previous_hash").isNull() |
        (F.col("_row_hash") != F.col("_previous_hash"))
    )

    # 12. Set version start date
    df = df.withColumn(
        "valid_from",
        F.col(seq)
    )

    # 13. Set version end date
    df = df.withColumn(
        "valid_to",
        F.lead("valid_from").over(history_window)
    )

    # 14. Set current record flag
    df = df.withColumn(
        "is_current",
        F.when(F.col("valid_to").isNull(), 1)
         .otherwise(0)
    )

    # 15. Remove internal processing columns
    # Keep valid_from even when sequence is _ingested_at.
    drop_columns = [
        "_row_hash",
        "_previous_hash"
    ]

    drop_columns += [
        c for c in TECHNICAL_COLUMNS
        if c in df.columns and c != seq
    ]

    if seq == "_ingested_at":
        drop_columns.append("_ingested_at")

    df = df.drop(*list(set(drop_columns)))

    # 16. Write one physical history table
    (
        df.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(target_table)
    )

    print(f"Created history table: {target_table}")


# 17. Execute for all five entities
for table, (keys, seq) in SCD2_TABLES.items():

    create_history(
        table=table,
        keys=keys,
        seq=seq
    )

print("All Silver history tables created successfully!")
