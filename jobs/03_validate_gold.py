"""Simple post-ETL checks for the Gold layer."""

import os
from pyspark.sql import SparkSession

storage_account = os.environ["AZURE_STORAGE_ACCOUNT"]
storage_key = os.environ["AZURE_STORAGE_ACCOUNT_KEY"]
container = os.environ.get("AZURE_CONTAINER", "datalake")
gold_path = os.environ.get("GOLD_PATH", "gold/olist")

gold_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    f"{gold_path}"
)

spark = (
    SparkSession.builder
    .appName("Olist-03-Validate-Gold")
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

print("\n=== GOLD VALIDATION ===")

state_month = spark.read.parquet(f"{gold_root}/state_month")
category = spark.read.parquet(f"{gold_root}/category")
payment = spark.read.parquet(f"{gold_root}/payment")
delivery_review = spark.read.parquet(f"{gold_root}/delivery_review")
seller = spark.read.parquet(f"{gold_root}/seller")

print("state_month rows:", state_month.count())
print("category rows:", category.count())
print("payment rows:", payment.count())
print("delivery_review rows:", delivery_review.count())
print("seller rows:", seller.count())

assert state_month.count() > 0, "Gold state_month is empty"
assert category.count() > 0, "Gold category is empty"
assert payment.count() > 0, "Gold payment is empty"
assert delivery_review.count() > 0, "Gold delivery_review is empty"
assert seller.count() > 0, "Gold seller is empty"

print("\nTop Gold state/month records:")
state_month.orderBy(state_month.revenue.desc()).show(10, truncate=False)

print("Gold validation PASSED.\n")
spark.stop()
