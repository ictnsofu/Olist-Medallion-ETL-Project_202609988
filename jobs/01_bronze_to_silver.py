"""Bronze -> Silver PySpark ETL for the Olist dataset.

Reads raw CSV files directly from ADLS Gen2 Bronze and writes cleaned,
integrated Parquet datasets directly to ADLS Gen2 Silver.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

storage_account = os.environ["AZURE_STORAGE_ACCOUNT"]
storage_key = os.environ["AZURE_STORAGE_ACCOUNT_KEY"]
container = os.environ.get("AZURE_CONTAINER", "datalake")
bronze_path = os.environ.get("BRONZE_PATH", "bronze/olist/raw")
silver_path = os.environ.get("SILVER_PATH", "silver/olist")

bronze_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    f"{bronze_path}"
)
silver_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    f"{silver_path}"
)

spark = (
    SparkSession.builder
    .appName("Olist-01-Bronze-to-Silver")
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

print("\n=== STEP 1: READ BRONZE DIRECTLY FROM ADLS ===")

customers = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{bronze_root}/olist_customers_dataset.csv")
)
orders = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{bronze_root}/olist_orders_dataset.csv")
)
order_items = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{bronze_root}/olist_order_items_dataset.csv")
)
payments = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{bronze_root}/olist_order_payments_dataset.csv")
)
reviews = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("multiLine", True)
    .option("quote", '"')
    .option("escape", '"')
    .csv(f"{bronze_root}/olist_order_reviews_dataset.csv")
)
products = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{bronze_root}/olist_products_dataset.csv")
)
sellers = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{bronze_root}/olist_sellers_dataset.csv")
)
geolocation = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{bronze_root}/olist_geolocation_dataset.csv")
)
category_translation = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{bronze_root}/product_category_name_translation.csv")
)

print("Customers:", customers.count())
print("Orders:", orders.count())
print("Order items:", order_items.count())
print("Payments:", payments.count())
print("Reviews:", reviews.count())
print("Products:", products.count())
print("Sellers:", sellers.count())
print("Geolocation:", geolocation.count())

print("\n=== STEP 2: CLEAN ORDERS ===")
orders_silver = (
    orders
    .withColumn("order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp"))
    .withColumn("order_approved_at", F.to_timestamp("order_approved_at"))
    .withColumn("order_delivered_carrier_date", F.to_timestamp("order_delivered_carrier_date"))
    .withColumn("order_delivered_customer_date", F.to_timestamp("order_delivered_customer_date"))
    .withColumn("order_estimated_delivery_date", F.to_timestamp("order_estimated_delivery_date"))
    .dropDuplicates(["order_id"])
    .withColumn("purchase_date", F.to_date("order_purchase_timestamp"))
    .withColumn("purchase_year", F.year("order_purchase_timestamp"))
    .withColumn("purchase_month", F.month("order_purchase_timestamp"))
    .withColumn("purchase_day", F.dayofmonth("order_purchase_timestamp"))
    .withColumn("purchase_hour", F.hour("order_purchase_timestamp"))
    .withColumn(
        "delivery_days",
        F.datediff("order_delivered_customer_date", "order_purchase_timestamp"),
    )
    .withColumn(
        "late_delivery",
        F.when(
            F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"),
            1,
        ).otherwise(0),
    )
    .withColumn(
        "delivery_status",
        F.when(F.col("late_delivery") == 1, "Late").otherwise("On time / early"),
    )
)

print("\n=== STEP 3: CLEAN CUSTOMERS ===")
customers_silver = (
    customers
    .dropDuplicates(["customer_id"])
    .withColumn("customer_city", F.initcap(F.trim(F.col("customer_city"))))
    .withColumn("customer_state", F.upper(F.trim(F.col("customer_state"))))
)

print("\n=== STEP 4: CLEAN ORDER ITEMS ===")
items_silver = (
    order_items
    .dropDuplicates(["order_id", "order_item_id"])
    .withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
    .withColumn("price", F.col("price").cast("double"))
    .withColumn("freight_value", F.col("freight_value").cast("double"))
    .withColumn("item_total", F.col("price") + F.col("freight_value"))
    .filter((F.col("price") >= 0) & (F.col("freight_value") >= 0))
)

print("\n=== STEP 5: CLEAN PAYMENTS ===")
payments_silver = (
    payments
    .dropDuplicates()
    .withColumn("payment_type", F.lower(F.trim(F.col("payment_type"))))
    .withColumn("payment_installments", F.col("payment_installments").cast("integer"))
    .withColumn("payment_value", F.col("payment_value").cast("double"))
    .filter(F.col("payment_value") >= 0)
)

print("\n=== STEP 6: CLEAN REVIEWS ===")
reviews_silver = (
    reviews
    .dropDuplicates(["review_id"])
    .withColumn("review_score", F.col("review_score").cast("integer"))
    .withColumn("review_creation_date", F.to_timestamp("review_creation_date"))
    .withColumn("review_answer_timestamp", F.to_timestamp("review_answer_timestamp"))
    .withColumn(
        "has_comment",
        F.when(F.length(F.trim(F.col("review_comment_message"))) > 0, 1).otherwise(0),
    )
)

print("\n=== STEP 7: CLEAN PRODUCTS ===")
products_silver = (
    products
    .dropDuplicates(["product_id"])
    .join(category_translation, on="product_category_name", how="left")
    .withColumn(
        "product_category_name_english",
        F.coalesce(
            F.col("product_category_name_english"),
            F.col("product_category_name"),
            F.lit("unknown"),
        ),
    )
    .withColumn(
        "product_volume_cm3",
        F.col("product_length_cm") * F.col("product_height_cm") * F.col("product_width_cm"),
    )
)

print("\n=== STEP 8: CLEAN SELLERS ===")
sellers_silver = (
    sellers
    .dropDuplicates(["seller_id"])
    .withColumn("seller_city", F.initcap(F.trim(F.col("seller_city"))))
    .withColumn("seller_state", F.upper(F.trim(F.col("seller_state"))))
)

print("\n=== STEP 9: PREPARE GEOLOCATION ===")
geo_silver = (
    geolocation
    .groupBy("geolocation_zip_code_prefix")
    .agg(
        F.avg("geolocation_lat").alias("latitude"),
        F.avg("geolocation_lng").alias("longitude"),
        F.first("geolocation_city", ignorenulls=True).alias("geo_city"),
        F.first("geolocation_state", ignorenulls=True).alias("geo_state"),
    )
)

print("\n=== STEP 10: AGGREGATE ONE-TO-MANY TABLES TO ORDER LEVEL ===")
items_by_order = (
    items_silver
    .groupBy("order_id")
    .agg(
        F.count("*").alias("number_of_items"),
        F.sum("price").alias("merchandise_value"),
        F.sum("freight_value").alias("freight_total"),
        F.sum("item_total").alias("order_item_total"),
        F.countDistinct("seller_id").alias("number_of_sellers"),
    )
)

payment_by_order = (
    payments_silver
    .groupBy("order_id")
    .agg(
        F.sum("payment_value").alias("payment_total"),
        F.max("payment_installments").alias("max_installments"),
        F.concat_ws(", ", F.sort_array(F.collect_set("payment_type"))).alias("payment_types"),
    )
)

review_by_order = (
    reviews_silver
    .groupBy("order_id")
    .agg(
        F.round(F.avg("review_score"), 2).alias("review_score"),
        F.max("has_comment").alias("has_comment"),
    )
)

print("\n=== STEP 11: CREATE SILVER ORDER FACT ===")
silver_order_fact = (
    orders_silver
    .join(customers_silver, on="customer_id", how="left")
    .join(
        geo_silver,
        customers_silver["customer_zip_code_prefix"] == geo_silver["geolocation_zip_code_prefix"],
        how="left",
    )
    .drop("geolocation_zip_code_prefix")
    .join(items_by_order, on="order_id", how="left")
    .join(payment_by_order, on="order_id", how="left")
    .join(review_by_order, on="order_id", how="left")
)

print("Silver order fact rows:", silver_order_fact.count())
silver_order_fact.select(
    "order_id",
    "customer_state",
    "order_status",
    "merchandise_value",
    "payment_total",
    "delivery_days",
    "review_score",
).show(5, truncate=False)

print("\n=== STEP 12: CREATE SILVER ITEM FACT ===")
silver_item_fact = (
    orders_silver
    .join(customers_silver, on="customer_id", how="left")
    .join(items_silver, on="order_id", how="inner")
    .join(products_silver, on="product_id", how="left")
    .join(sellers_silver, on="seller_id", how="left")
)

print("Silver item fact rows:", silver_item_fact.count())

print("\n=== STEP 13: WRITE SILVER DIRECTLY TO ADLS AS PARQUET ===")
(
    silver_order_fact
    .write
    .mode("overwrite")
    .partitionBy("customer_state")
    .parquet(f"{silver_root}/order_fact")
)

(
    silver_item_fact
    .write
    .mode("overwrite")
    .parquet(f"{silver_root}/item_fact")
)

print("Silver written to:", silver_root)
print("Bronze -> Silver PASSED.\n")

spark.stop()
