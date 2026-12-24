
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = "general_insurance_dev"

# Entity -> (Business key, sequence column)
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


def register_scd2(table, keys, seq):

    # Target history table name
    target_table = f"his_{table}"

    # Temporary view name
    view_name = f"{table}_changes"

    # 1. Read Bronze data into a temporary view
    @dp.temporary_view(name=view_name)
    def changes():

        df = spark.readStream.table(
            f"{CATALOG}.bronze.{table}"
        )

        # Convert date sequence columns
        # to DateType when required
        if seq in ("updated_date", "snapshot_date"):
            df = df.withColumn(
                seq,
                F.to_date(F.trim(F.col(seq)))
            )

        return df

    # 2. Create persistent Silver History table
    dp.create_streaming_table(
        name=target_table
    )

    # 3. Apply SCD Type 2 using AUTO CDC
    dp.create_auto_cdc_flow(
        target=target_table,
        source=view_name,
        keys=keys,
        sequence_by=F.col(seq),
        stored_as_scd_type=2,
        except_column_list=[
            "_rescued_data",
            "_source_file_path",
            "_ingested_at"
        ]
    )


# Register all SCD Type 2 entities
for table, (keys, seq) in SCD2_TABLES.items():

    register_scd2(
        table,
        keys,
        seq
    )
