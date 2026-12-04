.PHONY: setup build test bronze silver gold sql etl airflow logs stop clean

setup:
	@test -f .env || cp .env.example .env
	@echo "Created .env if it did not already exist. Edit it before running ETL."

build:
	docker compose build

test:
	docker compose --profile manual run --rm spark-etl bash -lc 'spark-submit --packages org.apache.hadoop:hadoop-azure:3.3.4 jobs/00_test_bronze.py'

bronze:
	docker compose --profile manual run --rm spark-etl bash -lc 'spark-submit --packages org.apache.hadoop:hadoop-azure:3.3.4 jobs/00_test_bronze.py'

silver:
	docker compose --profile manual run --rm spark-etl bash -lc 'spark-submit --packages org.apache.hadoop:hadoop-azure:3.3.4 jobs/01_bronze_to_silver.py'

gold:
	docker compose --profile manual run --rm spark-etl bash -lc 'spark-submit --packages org.apache.hadoop:hadoop-azure:3.3.4 jobs/02_silver_to_gold.py'

sql:
	docker compose --profile manual run --rm spark-etl bash -lc 'spark-submit --packages org.apache.hadoop:hadoop-azure:3.3.4 jobs/04_spark_sql_demo.py'

etl:
	bash scripts/run_etl.sh

airflow:
	docker compose up -d airflow
	@echo "Airflow: http://localhost:8080"

logs:
	docker compose logs -f airflow

stop:
	docker compose down

clean:
	docker compose down -v
