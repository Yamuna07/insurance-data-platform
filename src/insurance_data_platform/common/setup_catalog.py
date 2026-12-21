from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

CATALOG_NAME = "general_insurance_dev"

spark.sql(f"""
    CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}
""")

print(f"Catalog {CATALOG_NAME} created or already exists.")