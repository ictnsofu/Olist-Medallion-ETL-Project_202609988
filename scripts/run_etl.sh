#!/usr/bin/env bash
set -euo pipefail

echo "============================================================"
echo "OLIST MEDALLION ETL: Bronze -> Silver -> Gold"
echo "============================================================"

echo "[1/4] Checking Bronze..."
docker compose --profile manual run --rm spark-etl bash -lc \
  'spark-submit --packages org.apache.hadoop:hadoop-azure:3.3.4 jobs/00_test_bronze.py'

echo "[2/4] Building Silver..."
docker compose --profile manual run --rm spark-etl bash -lc \
  'spark-submit --packages org.apache.hadoop:hadoop-azure:3.3.4 jobs/01_bronze_to_silver.py'

echo "[3/4] Building Gold..."
docker compose --profile manual run --rm spark-etl bash -lc \
  'spark-submit --packages org.apache.hadoop:hadoop-azure:3.3.4 jobs/02_silver_to_gold.py'

echo "[4/4] Validating Gold..."
docker compose --profile manual run --rm spark-etl bash -lc \
  'spark-submit --packages org.apache.hadoop:hadoop-azure:3.3.4 jobs/03_validate_gold.py'

echo "============================================================"
echo "ETL completed successfully."
echo "============================================================"
