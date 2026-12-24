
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


def create_history(table, keys, seq):

    source_table = f"{CATALOG}.bronze.{table}"
    target_table = f"{CATALOG}.silver.his_{table}"

    print(f"Processing: {source_table}")

    # 1. Read all available Bronze records
    df = spark.read.table(source_table)

    # 2. Remove unwanted technical columns
    excluded_columns = [
        "_rescued_data",
        "_source_file_path"
    ]

    df = df.drop(*[
        c for c in excluded_columns if c in df.columns
    ])

    # 3. Validate required columns
    required_columns = keys + [seq]

    missing = [
        c for c in required_columns if c not in df.columns
    ]

    if missing:
        raise ValueError(
            f"{table}: Missing required columns: {missing}"
        )

    # 4. Convert sequence column to timestamp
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

    # 5. Remove completely identical duplicate records
    df = df.dropDuplicates()

    # 6. Check duplicate business key + sequence combinations
    duplicate_check = (
        df.groupBy(*(keys + [seq]))
          .count()
          .filter(F.col("count") > 1)
          .limit(1)
          .count()
    )

    if duplicate_check > 0:
        raise ValueError(
            f"{table}: Multiple different records found "
            f"for the same business key and sequence. "
            f"Resolve these duplicates in Bronze first."
        )

    # 7. Remove records without a valid key or sequence
    df = df.dropna(subset=keys + [seq])

    # 8. Identify business columns for change detection
    technical_columns = [
        "_ingested_at",
        "_rescued_data",
        "_source_file_path"
    ]

    business_columns = [
        c for c in df.columns
        if c not in technical_columns
    ]

    # 9. Generate a hash to identify actual business changes
    df = df.withColumn(
        "_row_hash",
        F.sha2(
            F.to_json(
                F.struct(*[
                    F.col(c) for c in business_columns
                ])
            ),
            256
        )
    )

    # 10. Order records for each business key
    history_window = (
        Window.partitionBy(*keys)
              .orderBy(F.col(seq).asc())
    )

    # 11. Compare each record with its previous version
    df = df.withColumn(
        "_previous_hash",
        F.lag("_row_hash").over(history_window)
    )

    # Keep only the first record and actual changes
    df = df.filter(
        F.col("_previous_hash").isNull() |
        (F.col("_row_hash") != F.col("_previous_hash"))
    )

    # 12. Set valid_from
    df = df.withColumn(
        "valid_from",
        F.col(seq)
    )

    # 13. Set valid_to using the next version's valid_from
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
    df = df.drop(
        "_row_hash",
        "_previous_hash"
    )

    # 16. Write into ONE history table per entity
    (
        df.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(target_table)
    )

    print(f"Completed: {target_table}")


# Run history generation for all entities
for table, (keys, seq) in SCD2_TABLES.items():

    create_history(
        table=table,
        keys=keys,
        seq=seq
    )

print("All SCD Type 2 history tables created successfully.")
