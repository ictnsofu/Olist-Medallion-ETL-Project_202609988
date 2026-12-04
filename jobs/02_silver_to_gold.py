"""Silver -> Gold PySpark ETL for the Olist dataset."""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

storage_account = os.environ["AZURE_STORAGE_ACCOUNT"]
storage_key = os.environ["AZURE_STORAGE_ACCOUNT_KEY"]
container = os.environ.get("AZURE_CONTAINER", "datalake")
silver_path = os.environ.get("SILVER_PATH", "silver/olist")
gold_path = os.environ.get("GOLD_PATH", "gold/olist")

silver_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    f"{silver_path}"
)
gold_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    f"{gold_path}"
)

spark = (
    SparkSession.builder
    .appName("Olist-02-Silver-to-Gold")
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

print("\n=== STEP 1: READ SILVER DIRECTLY FROM ADLS ===")
silver_order_fact = spark.read.parquet(f"{silver_root}/order_fact")
silver_item_fact = spark.read.parquet(f"{silver_root}/item_fact")

print("Silver order rows:", silver_order_fact.count())
print("Silver item rows:", silver_item_fact.count())

print("\n=== STEP 2: GOLD - MONTHLY / STATE KPIs ===")
gold_state_month = (
    silver_order_fact
    .withColumn("year_month", F.date_format("order_purchase_timestamp", "yyyy-MM"))
    .groupBy("year_month", "customer_state")
    .agg(
        F.countDistinct("order_id").alias("orders"),
        F.countDistinct("customer_unique_id").alias("customers"),
        F.round(F.sum("merchandise_value"), 2).alias("revenue"),
        F.round(F.sum("freight_total"), 2).alias("freight"),
        F.round(F.avg("payment_total"), 2).alias("avg_order_payment"),
        F.round(F.avg("delivery_days"), 2).alias("avg_delivery_days"),
        F.round(F.avg("late_delivery") * 100, 2).alias("late_delivery_pct"),
        F.round(F.avg("review_score"), 2).alias("avg_review_score"),
    )
)

print("\n=== STEP 3: GOLD - PRODUCT CATEGORY KPIs ===")
gold_category = (
    silver_item_fact
    .groupBy("product_category_name_english")
    .agg(
        F.countDistinct("order_id").alias("orders"),
        F.count("*").alias("items"),
        F.round(F.sum("price"), 2).alias("revenue"),
        F.round(F.avg("price"), 2).alias("avg_item_price"),
        F.round(F.avg("freight_value"), 2).alias("avg_freight"),
    )
    .orderBy(F.desc("revenue"))
)

print("\n=== STEP 4: GOLD - PAYMENT KPIs ===")
gold_payment = (
    silver_order_fact
    .groupBy("payment_types")
    .agg(
        F.countDistinct("order_id").alias("orders"),
        F.round(F.sum("payment_total"), 2).alias("payment_value"),
        F.round(F.avg("max_installments"), 2).alias("avg_max_installments"),
    )
    .orderBy(F.desc("payment_value"))
)

print("\n=== STEP 5: GOLD - DELIVERY / REVIEW KPIs ===")
gold_delivery_review = (
    silver_order_fact
    .groupBy("delivery_status")
    .agg(
        F.countDistinct("order_id").alias("orders"),
        F.round(F.avg("delivery_days"), 2).alias("avg_delivery_days"),
        F.round(F.avg("review_score"), 2).alias("avg_review_score"),
    )
)

print("\n=== STEP 6: GOLD - SELLER KPIs ===")
gold_seller = (
    silver_item_fact
    .groupBy("seller_id", "seller_state")
    .agg(
        F.countDistinct("order_id").alias("orders"),
        F.round(F.sum("price"), 2).alias("revenue"),
        F.round(F.avg("price"), 2).alias("avg_item_price"),
    )
    .orderBy(F.desc("revenue"))
)

print("\n=== STEP 7: WRITE GOLD DIRECTLY TO ADLS AS PARQUET ===")
gold_state_month.write.mode("overwrite").parquet(f"{gold_root}/state_month")
gold_category.write.mode("overwrite").parquet(f"{gold_root}/category")
gold_payment.write.mode("overwrite").parquet(f"{gold_root}/payment")
gold_delivery_review.write.mode("overwrite").parquet(f"{gold_root}/delivery_review")
gold_seller.write.mode("overwrite").parquet(f"{gold_root}/seller")

print("Gold written to:", gold_root)
print("Silver -> Gold PASSED.\n")

spark.stop()
