
from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "general_insurance_dev"


# Entity -> (Business key, Sequence column)
SCD2_TABLES = {
    "policies":      (["policy_id"], "_ingested_at"),
    "clients":       (["client_id"], "updated_date"),
    "brokers":       (["broker_id"], "snapshot_date"),
    "underwriters":  (["user_id"], "_ingested_at"),
    "ref_fx_rates":  (["currency", "month"], "_ingested_at"),
}


# Technical columns should not determine business changes
TECHNICAL_COLUMNS = [
    "_rescued_data",
    "_source_file_path",
    "_ingested_at",
]


def create_history(table, keys, seq):

    source_table = f"{CATALOG}.bronze.{table}"
    target_table = f"{CATALOG}.silver.his_{table}"

    print(f"\nProcessing {table}")

    # --------------------------------------------------
    # 1. Read Bronze table
    # --------------------------------------------------

    df = spark.read.table(source_table)

    # --------------------------------------------------
    # 2. Validate required columns
    # --------------------------------------------------

    required_columns = keys + [seq]

    missing_columns = [
        c for c in required_columns
        if c not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{table}: Missing columns {missing_columns}"
        )

    # Remove previously generated history columns if present
    df = df.drop(
        "valid_from",
        "valid_to",
        "is_current"
    )

    # Remove records without business keys or sequence
    df = df.dropna(subset=keys + [seq])

    # --------------------------------------------------
    # 3. Identify business columns
    # --------------------------------------------------

    business_columns = [
        c for c in df.columns
        if c not in TECHNICAL_COLUMNS
        and c != seq
    ]

    # --------------------------------------------------
    # 4. Remove identical duplicate records
    # --------------------------------------------------
    # Same business key + same sequence +
    # same business values = keep only ONE record.
    #
    # Technical columns are excluded from comparison.
    # Example: source file path can be different,
    # but business data can still be identical.

    dedup_columns = list(dict.fromkeys(
        keys + [seq] + business_columns
    ))

    before_count = df.count()

    df = df.dropDuplicates(dedup_columns)

    after_count = df.count()

    print(
        f"{table}: Removed {before_count - after_count} "
        f"identical duplicate records"
    )

    # --------------------------------------------------
    # 5. Check remaining conflicting records
    # --------------------------------------------------
    # Same key + same sequence but different business
    # values should NOT be randomly selected.

    conflicts = (
        df.groupBy(*(keys + [seq]))
          .count()
          .filter(F.col("count") > 1)
          .limit(1)
          .collect()
    )

    if conflicts:
        raise ValueError(
            f"{table}: Different business records have "
            f"the same business key and sequence value. "
            f"Resolve these conflicts first. "
            f"Example: {conflicts[0].asDict()}"
        )

    # --------------------------------------------------
    # 6. Create hash for business data
    # --------------------------------------------------

    if business_columns:

        df = df.withColumn(
            "__row_hash",
            F.sha2(
                F.to_json(
                    F.struct(*[
                        F.col(c) for c in business_columns
                    ])
                ),
                256
            )
        )

    else:

        df = df.withColumn(
            "__row_hash",
            F.lit("NO_BUSINESS_COLUMNS")
        )

    # --------------------------------------------------
    # 7. Convert sequence to timestamp
    # --------------------------------------------------

    df = df.withColumn(
        "__sequence",
        F.col(seq).cast("timestamp")
    )

    # --------------------------------------------------
    # 8. Order versions for each business key
    # --------------------------------------------------

    history_window = (
        Window
        .partitionBy(*keys)
        .orderBy(F.col("__sequence").asc())
    )

    # --------------------------------------------------
    # 9. Compare current business data with previous
    # --------------------------------------------------

    df = df.withColumn(
        "__previous_hash",
        F.lag("__row_hash").over(history_window)
    )

    # Keep first version and changed versions only
    df = df.filter(
        F.col("__previous_hash").isNull()
        | (
            F.col("__row_hash")
            != F.col("__previous_hash")
        )
    )

    # --------------------------------------------------
    # 10. Set valid_from
    # --------------------------------------------------

    df = df.withColumn(
        "valid_from",
        F.col("__sequence")
    )

    # --------------------------------------------------
    # 11. Set valid_to
    # --------------------------------------------------

    df = df.withColumn(
        "valid_to",
        F.lead("valid_from").over(history_window)
    )

    # --------------------------------------------------
    # 12. Set is_current
    # --------------------------------------------------

    df = df.withColumn(
        "is_current",
        F.when(F.col("valid_to").isNull(), 1)
         .otherwise(0)
    )

    # --------------------------------------------------
    # 13. Remove internal processing columns
    # --------------------------------------------------

    df = df.drop(
        "__row_hash",
        "__previous_hash",
        "__sequence"
    )

    # --------------------------------------------------
    # 14. Write one physical history table
    # --------------------------------------------------

    (
        df.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(target_table)
    )

    print(f"Successfully created {target_table}")


# ------------------------------------------------------
# 15. Execute all five entities
# ------------------------------------------------------

for table, (keys, seq) in SCD2_TABLES.items():

    create_history(
        table=table,
        keys=keys,
        seq=seq
    )


print("\nAll Silver History tables created successfully!")
