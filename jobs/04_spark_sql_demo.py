"""Spark SQL teaching examples using the Silver Parquet layer."""

import os
from pyspark.sql import SparkSession

storage_account = os.environ["AZURE_STORAGE_ACCOUNT"]
storage_key = os.environ["AZURE_STORAGE_ACCOUNT_KEY"]
container = os.environ.get("AZURE_CONTAINER", "datalake")
silver_path = os.environ.get("SILVER_PATH", "silver/olist")

silver_root = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    f"{silver_path}"
)

spark = (
    SparkSession.builder
    .appName("Olist-04-Spark-SQL-Demo")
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

silver_orders = spark.read.parquet(f"{silver_root}/order_fact")
silver_items = spark.read.parquet(f"{silver_root}/item_fact")

silver_orders.createOrReplaceTempView("silver_orders")
silver_items.createOrReplaceTempView("silver_items")

print("\n=== SQL 1: SELECT / WHERE ===")
spark.sql("""
SELECT order_id, customer_state, order_status, merchandise_value
FROM silver_orders
WHERE order_status = 'delivered'
LIMIT 10
""").show(truncate=False)

print("\n=== SQL 2: GROUP BY / ORDER BY ===")
spark.sql("""
SELECT
    customer_state,
    COUNT(DISTINCT order_id) AS orders,
    ROUND(SUM(merchandise_value), 2) AS revenue,
    ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
    ROUND(AVG(review_score), 2) AS avg_review_score
FROM silver_orders
GROUP BY customer_state
ORDER BY revenue DESC
""").show(30, truncate=False)

print("\n=== SQL 3: CASE WHEN ===")
spark.sql("""
SELECT
    CASE WHEN late_delivery = 1 THEN 'Late' ELSE 'On time / early' END AS delivery_status,
    COUNT(DISTINCT order_id) AS orders,
    ROUND(AVG(review_score), 2) AS avg_review_score
FROM silver_orders
GROUP BY CASE WHEN late_delivery = 1 THEN 'Late' ELSE 'On time / early' END
ORDER BY orders DESC
""").show(truncate=False)

print("\n=== SQL 4: PRODUCT CATEGORY KPIs ===")
spark.sql("""
SELECT
    product_category_name_english,
    COUNT(DISTINCT order_id) AS orders,
    COUNT(*) AS items,
    ROUND(SUM(price), 2) AS revenue
FROM silver_items
GROUP BY product_category_name_english
ORDER BY revenue DESC
""").show(20, truncate=False)

print("\n=== SQL 5: CTE + WINDOW DENSE_RANK ===")
spark.sql("""
WITH seller_sales AS (
    SELECT seller_state, seller_id, SUM(price) AS revenue
    FROM silver_items
    GROUP BY seller_state, seller_id
), ranked AS (
    SELECT
        seller_state,
        seller_id,
        ROUND(revenue, 2) AS revenue,
        DENSE_RANK() OVER (
            PARTITION BY seller_state
            ORDER BY revenue DESC
        ) AS seller_rank
    FROM seller_sales
)
SELECT *
FROM ranked
WHERE seller_rank <= 3
ORDER BY seller_state, seller_rank
""").show(100, truncate=False)

print("\n=== SQL 6: MONTHLY LAG / GROWTH ===")
spark.sql("""
WITH monthly_sales AS (
    SELECT
        DATE_FORMAT(order_purchase_timestamp, 'yyyy-MM') AS year_month,
        SUM(merchandise_value) AS revenue
    FROM silver_orders
    GROUP BY DATE_FORMAT(order_purchase_timestamp, 'yyyy-MM')
), with_previous AS (
    SELECT
        year_month,
        revenue,
        LAG(revenue) OVER (ORDER BY year_month) AS previous_month_revenue
    FROM monthly_sales
)
SELECT
    year_month,
    ROUND(revenue, 2) AS revenue,
    ROUND(previous_month_revenue, 2) AS previous_month_revenue,
    ROUND(
        100 * (revenue - previous_month_revenue) / previous_month_revenue,
        2
    ) AS revenue_growth_pct
FROM with_previous
ORDER BY year_month
""").show(100, truncate=False)

spark.stop()
