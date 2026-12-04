# Architecture

```text
                         MICROSOFT AZURE

Local Olist CSV files
       |
       | Azure Data Factory Copy Activity
       v
Azure Data Lake Storage Gen2: kampsetlstore / datalake
       |
       +-- landing/raw
       |
       +-- bronze/olist/raw          <--- ADF writes raw CSV files here
                  |
                  | ABFSS over HTTPS
                  v
        WSL + Docker + PySpark
                  |
                  +-- 00_test_bronze.py
                  +-- 01_bronze_to_silver.py
                  +-- 02_silver_to_gold.py
                  +-- 03_validate_gold.py
                  |
                  v
Azure Data Lake Storage Gen2
       |
       +-- silver/olist/order_fact   <--- Parquet
       +-- silver/olist/item_fact    <--- Parquet
       |
       +-- gold/olist/state_month    <--- Parquet
       +-- gold/olist/category
       +-- gold/olist/payment
       +-- gold/olist/delivery_review
       +-- gold/olist/seller
                  |
                  v
            Synapse / Power BI
```

## Automation

The project offers two local schedulers:

1. **Apache Airflow (recommended for teaching orchestration)**
   - DAG: `olist_medallion_etl`
   - default schedule: 02:00 daily
   - tasks: Bronze check -> Silver -> Gold -> validation
   - UI: http://localhost:8080

2. **WSL cron (simpler)**
   - runs `scripts/run_etl.sh`
   - no graphical dependency view

ADF remains the Azure ingestion/orchestration service for source-to-Bronze. In this hybrid teaching architecture, Airflow automates the Dockerized Spark transformation from Bronze to Silver and Gold.
