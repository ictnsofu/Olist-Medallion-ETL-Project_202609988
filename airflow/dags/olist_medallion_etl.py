"""Airflow DAG for the Olist Bronze -> Silver -> Gold teaching workflow."""

import os
from datetime import timedelta
import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator

schedule = os.environ.get("OLIST_ETL_SCHEDULE", "0 2 * * *")

spark_packages = "org.apache.hadoop:hadoop-azure:3.3.4"
project = "/opt/project"

default_args = {
    "owner": "big-data-class",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="olist_medallion_etl",
    description="Check Bronze, build Silver, build Gold, validate Gold",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="Africa/Johannesburg"),
    schedule=schedule,
    catchup=False,
    max_active_runs=1,
    tags=["olist", "pyspark", "medallion", "azure"],
) as dag:

    check_bronze = BashOperator(
        task_id="check_bronze",
        bash_command=(
            f"cd {project} && "
            f"spark-submit --packages {spark_packages} jobs/00_test_bronze.py"
        ),
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=(
            f"cd {project} && "
            f"spark-submit --packages {spark_packages} jobs/01_bronze_to_silver.py"
        ),
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=(
            f"cd {project} && "
            f"spark-submit --packages {spark_packages} jobs/02_silver_to_gold.py"
        ),
    )

    validate_gold = BashOperator(
        task_id="validate_gold",
        bash_command=(
            f"cd {project} && "
            f"spark-submit --packages {spark_packages} jobs/03_validate_gold.py"
        ),
    )

    check_bronze >> bronze_to_silver >> silver_to_gold >> validate_gold
