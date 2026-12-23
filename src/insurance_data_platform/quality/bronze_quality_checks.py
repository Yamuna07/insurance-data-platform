
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime

spark = SparkSession.builder.getOrCreate()

CATALOG = "general_insurance_dev"
SCHEMA = "bronze"

# Mandatory column checks
REQUIRED_COLUMNS = {
    "claims": ["claim_id", "policy_id"],
    "policies": ["policy_id"],
    "brokers": ["broker_id"],
    "clients": ["client_id"],
    "premium_transactions": ["txn_id", "policy_id", "txn_date"],
    "quotes": ["quote_id"],
    "submissions": ["submission_id"],
}

results = []
check_time = datetime.now()

for table_name, columns in REQUIRED_COLUMNS.items():

    table_path = f"{CATALOG}.{SCHEMA}.{table_name}"

    print(f"Checking: {table_path}")

    df = spark.table(table_path)

    total_count = df.count()

    # Check mandatory columns for NULL or empty values
    for column in columns:

        failed_count = df.filter(
            F.col(column).isNull() |
            (F.trim(F.col(column).cast("string")) == "")
        ).count()

        status = "PASS" if failed_count == 0 else "FAIL"

        results.append((
            table_name,
            column,
            "NOT_NULL",
            total_count,
            failed_count,
            status,
            check_time
        ))

    # Check exact duplicate rows
    duplicate_count = (
        total_count - df.dropDuplicates().count()
    )

    status = "PASS" if duplicate_count == 0 else "FAIL"

    results.append((
        table_name,
        "ALL_COLUMNS",
        "DUPLICATE_ROWS",
        total_count,
        duplicate_count,
        status,
        check_time
    ))

# Create quality results DataFrame
quality_df = spark.createDataFrame(
    results,
    [
        "table_name",
        "column_name",
        "check_name",
        "total_records",
        "failed_records",
        "status",
        "checked_at"
    ]
)

# Store quality results
quality_df.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable(
        "general_insurance_dev.raw.bronze_quality_results"
    )

print("Bronze Data Quality Checks completed successfully!")
