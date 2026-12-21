
from pyspark import pipelines as dp
from pyspark.sql import functions as F


# Unity Catalog Volume containing the source CSV files
VOLUME_PATH = "/Volumes/general_insurance_dev/raw/source_files/landing"


def read_csv(folder_name, file_pattern="*.csv"):
    source_path = f"{VOLUME_PATH}/{folder_name}"

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("recursiveFileLookup", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_pattern)
        .load(source_path)
        .withColumn("_source_file_path", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# --------------------------------------------------
# 1. BUSINESS SOURCE TABLES
# --------------------------------------------------

@dp.table(name="brokers")
def brokers():
    return read_csv("brokers")


@dp.table(name="claims")
def claims():
    return read_csv("claims")


@dp.table(name="clients")
def clients():
    return read_csv("clients")


@dp.table(name="policies")
def policies():
    return read_csv("policies")


@dp.table(name="premium_transactions")
def premium_transactions():
    return read_csv("premium_transactions")


@dp.table(name="quotes")
def quotes():
    return read_csv("quotes")


@dp.table(name="submissions")
def submissions():
    return read_csv("submissions")


@dp.table(name="submission_history")
def submission_history():
    return read_csv("submission_history")


@dp.table(name="underwriters")
def underwriters():
    return read_csv("underwriters")


# --------------------------------------------------
# 2. MONTHLY REPORT TABLES
# --------------------------------------------------

@dp.table(name="monthly_policy_report_legacy")
def monthly_policy_report_legacy():
    return read_csv("monthly_policy_report_legacy")


@dp.table(name="monthly_policy_report_workbook")
def monthly_policy_report_workbook():
    return read_csv("monthly_policy_report_workbook")


# --------------------------------------------------
# 3. REFERENCE TABLES
# --------------------------------------------------

@dp.table(name="ref_countries")
def ref_countries():
    return read_csv("reference", "countries.csv")


@dp.table(name="ref_departments")
def ref_departments():
    return read_csv("reference", "departments.csv")


@dp.table(name="ref_fx_rates")
def ref_fx_rates():
    return read_csv("reference", "fx_rates.csv")


@dp.table(name="ref_industries")
def ref_industries():
    return read_csv("reference", "industries.csv")


@dp.table(name="ref_products")
def ref_products():
    return read_csv("reference", "products.csv")


@dp.table(name="ref_stage_map")
def ref_stage_map():
    return read_csv("reference", "stage_map.csv")
