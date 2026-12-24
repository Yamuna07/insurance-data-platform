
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


# --------------------------------------------------
# 1. CREATE SCD TYPE 2 HISTORY TABLES
# --------------------------------------------------

def register_scd2(table, keys, seq):

    target_table = f"his_{table}"
    view_name = f"{table}_changes"

    # Read Bronze data
    @dp.temporary_view(name=view_name)
    def changes():

        df = spark.readStream.table(
            f"{CATALOG}.bronze.{table}"
        )

        # Convert date sequence columns
        if seq in ("updated_date", "snapshot_date"):
            df = df.withColumn(
                seq,
                F.to_date(F.trim(F.col(seq)))
            )

        return df

    # Create Silver history table
    dp.create_streaming_table(
        name=target_table
    )

    # Apply SCD Type 2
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


# Register all SCD2 tables
for table, (keys, seq) in SCD2_TABLES.items():

    register_scd2(
        table,
        keys,
        seq
    )


# --------------------------------------------------
# 2. CREATE HISTORY TABLES WITH IS_CURRENT
# --------------------------------------------------

@dp.materialized_view(name="his_policies_with_current")
def his_policies_with_current():

    return (
        spark.read.table(
            f"{CATALOG}.silver.his_policies"
        )
        .withColumn(
            "is_current",
            F.when(F.col("__END_AT").isNull(), 1)
             .otherwise(0)
        )
    )


@dp.materialized_view(name="his_clients_with_current")
def his_clients_with_current():

    return (
        spark.read.table(
            f"{CATALOG}.silver.his_clients"
        )
        .withColumn(
            "is_current",
            F.when(F.col("__END_AT").isNull(), 1)
             .otherwise(0)
        )
    )


@dp.materialized_view(name="his_brokers_with_current")
def his_brokers_with_current():

    return (
        spark.read.table(
            f"{CATALOG}.silver.his_brokers"
        )
        .withColumn(
            "is_current",
            F.when(F.col("__END_AT").isNull(), 1)
             .otherwise(0)
        )
    )


@dp.materialized_view(name="his_underwriters_with_current")
def his_underwriters_with_current():

    return (
        spark.read.table(
            f"{CATALOG}.silver.his_underwriters"
        )
        .withColumn(
            "is_current",
            F.when(F.col("__END_AT").isNull(), 1)
             .otherwise(0)
        )
    )


@dp.materialized_view(name="his_ref_fx_rates_with_current")
def his_ref_fx_rates_with_current():

    return (
        spark.read.table(
            f"{CATALOG}.silver.his_ref_fx_rates"
        )
        .withColumn(
            "is_current",
            F.when(F.col("__END_AT").isNull(), 1)
             .otherwise(0)
        )
    )
