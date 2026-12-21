from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime

spark = SparkSession.builder.getOrCreate()

CATALOG = "general_insurance_dev"
SCHEMA = "bronze"

TABLES = [
    "brokers",
    "claims",
    "clients",
    "policies",
    "premium_transactions",
    "quotes",
    "submissions",
    "submission_history",
    "underwriters",
    "monthly_policy_report_legacy",
    "monthly_policy_report_workbook",
    "ref_countries",
    "ref_departments",
    "ref_fx_rates",
    "ref_industries",
    "ref_products",
    "ref_stage_map"
]

results = []
profile_time = datetime.now()

for table_name in TABLES:

    table_path = f"{CATALOG}.{SCHEMA}.{table_name}"

    print(f"Profiling: {table_path}")

    df = spark.table(table_path)

    row_count = df.count()
    duplicate_count = row_count - df.dropDuplicates().count()

    null_expressions = [
        F.sum(
            F.when(
                F.col(column).isNull() |
                (F.trim(F.col(column).cast("string")) == ""),
                1
            ).otherwise(0)
        ).alias(f"col_{i}")
        for i, column in enumerate(df.columns)
    ]

    null_values = df.agg(*null_expressions).first()

    for i, field in enumerate(df.schema.fields):
        results.append((
            table_name,
            field.name,
            field.dataType.simpleString(),
            row_count,
            int(null_values[i] or 0),
            duplicate_count,
            profile_time
        ))

profile_df = spark.createDataFrame(
    results,
    [
        "table_name",
        "column_name",
        "data_type",
        "row_count",
        "null_count",
        "duplicate_row_count",
        "profiled_at"
    ]
)

profile_df.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable(
        "general_insurance_dev.raw.bronze_profiling_results"
    )

print("Bronze data profiling completed successfully.")