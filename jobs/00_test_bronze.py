"""Beginner-friendly Bronze connectivity test.

This job proves that Dockerized PySpark can read the Olist Bronze files
straight from Azure Data Lake Storage Gen2 using ABFSS.
"""

import os
from pyspark.sql import SparkSession

storage_account = os.environ["AZURE_STORAGE_ACCOUNT"]
storage_key = os.environ["AZURE_STORAGE_ACCOUNT_KEY"]
container = os.environ.get("AZURE_CONTAINER", "datalake")
bronze_path = os.environ.get("BRONZE_PATH", "bronze/olist/raw")

bronze_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    f"{bronze_path}"
)

spark = (
    SparkSession.builder
    .appName("Olist-00-Test-Bronze")
    .config("spark.sql.shuffle.partitions", "8")
    .config(
        f"spark.hadoop.fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net",
        "SharedKey",
    )
    .config(
        f"spark.hadoop.fs.azure.account.key.{storage_account}.dfs.core.windows.net",
        storage_key,
    )
    .getOrCreate()
)

print("\n=== BRONZE CONNECTION TEST ===")
print("Storage account:", storage_account)
print("Container:", container)
print("Bronze path:", bronze_root)

orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(f"{bronze_root}/olist_orders_dataset.csv")
)

print("Displaying a sample of five orders:")
orders.select("order_id", "customer_id", "order_status").limit(5).show(truncate=False)
print("Bronze test PASSED.\n")

spark.stop()
