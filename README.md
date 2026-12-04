# Olist Azure Medallion ETL — WSL + VS Code + Docker + PySpark + Airflow

This project turns the Olist classroom pipeline into a **repeatable, automated ETL workflow** from your WSL machine.

It keeps the Azure components you already created:

- **Resource group:** `Big_Data`
- **Azure Data Factory:** source/landing → Bronze ingestion
- **Azure Data Lake Storage Gen2:** storage account `kampsetlstore`, container `datalake`
- **Bronze path:** `bronze/olist/raw`
- **Silver and Gold:** written back to the same ADLS Gen2 account
- **Synapse / Power BI:** can consume Gold later

The change is only the Spark compute/orchestration layer:

```text
Databricks / Synapse Spark
            ↓ replaced for teaching by
WSL + Docker + PySpark + Airflow
```

## 1. Architecture

```text
                         MICROSOFT AZURE

Olist source files
      |
      | Azure Data Factory Copy Activity
      v
ADLS Gen2: kampsetlstore / datalake
      |
      +-- landing/raw
      |
      +-- bronze/olist/raw            Raw CSVs
                    |
                    | ABFSS / HTTPS
                    v
              WSL + DOCKER
                    |
             Dockerized PySpark
                    |
         +----------+-----------+
         |                      |
         v                      v
 bronze_to_silver.py     Spark SQL examples
         |
         v
ADLS silver/olist/
      +-- order_fact/             Parquet
      +-- item_fact/              Parquet
         |
         v
 silver_to_gold.py
         |
         v
ADLS gold/olist/
      +-- state_month/
      +-- category/
      +-- payment/
      +-- delivery_review/
      +-- seller/
         |
         v
   Synapse / Power BI
```

## 2. What each component does

| Component | Purpose |
|---|---|
| VS Code | Your editor and development interface |
| WSL | Linux environment on Windows |
| Docker | Packages Java, Spark, Python and Airflow so the runtime is reproducible |
| PySpark | Performs Bronze → Silver → Gold transformations |
| Spark SQL | Runs SQL queries over Spark DataFrames |
| ADLS Gen2 | Persistent cloud storage for Bronze, Silver and Gold |
| Azure Data Factory | Ingests source files into Bronze and can schedule Azure-side pipelines |
| Apache Airflow | Schedules and orchestrates the local Dockerized Spark transformations |
| Synapse / Power BI | Downstream analytics and visualisation |

## 3. Important IAM/authentication distinction

Yesterday, **Azure Data Factory** connected to `kampsetlstore` using its **system-assigned managed identity**. We granted that identity the Azure RBAC role:

`Storage Blob Data Contributor`

That was the correct Azure-to-Azure authentication method.

Your WSL/Docker machine is **outside Azure**, so it cannot automatically use the ADF managed identity. For this classroom project, Docker authenticates to ADLS using the **Storage Account key** stored only in `.env`.

Do not commit `.env` to Git. It is already listed in `.gitignore`.

For a production deployment, prefer Microsoft Entra OAuth/service-principal or managed identity on Azure-hosted compute rather than a long-lived account key.

---

# QUICK START

## 4. Prerequisites in WSL

Check that Docker is available inside WSL:

```bash
docker --version
docker compose version
```

If you use Docker Desktop on Windows, make sure WSL integration is enabled for your Ubuntu distribution.

You should also be able to run:

```bash
code .
```

from WSL to open the project in VS Code.

## 5. Open the project

Example:

```bash
cd ~
unzip olist-wsl-azure-etl.zip
cd olist-wsl-azure-etl
code .
```

## 6. Create your environment file

Run:

```bash
cp .env.example .env
```

Open `.env` in VS Code.

The important fields are:

```env
AZURE_STORAGE_ACCOUNT=kampsetlstore
AZURE_STORAGE_ACCOUNT_KEY=PASTE_KEY1_STORAGE_ACCOUNT_KEY_HERE
AZURE_CONTAINER=datalake
BRONZE_PATH=bronze/olist/raw
SILVER_PATH=silver/olist
GOLD_PATH=gold/olist
```

### Which Azure credential should you copy?

Azure Portal → Storage account `kampsetlstore` → **Access keys** → `key1` → **Key** → Show → Copy.

For this Docker project, use the **Key**, not the full connection string.

Never paste the key into Python source code.

## 7. Build the Docker images

```bash
make build
```

The first build can take several minutes because Docker installs Java, PySpark and Airflow.

The first Spark run also downloads the Hadoop Azure connector from Maven:

`org.apache.hadoop:hadoop-azure:3.3.4`

Docker volumes cache the Maven/Ivy dependencies for later runs.

---

# MANUAL ETL — LEARN EACH STAGE FIRST

## 8. Test Bronze access

```bash
make test
```

Expected behaviour:

- Docker starts Spark.
- Spark connects directly to ADLS Gen2 using `abfss://`.
- It reads `olist_orders_dataset.csv` from Bronze.
- It prints the row count and five sample rows.

No Azure files are downloaded to your WSL filesystem.

## 9. Run Bronze → Silver

```bash
make silver
```

This job reads the nine raw Bronze CSV files and performs operations such as:

- type conversion;
- timestamp conversion;
- deduplication;
- string cleaning;
- null-safe category translation;
- derived fields such as `delivery_days` and `late_delivery`;
- joins;
- order-level aggregation of items/payments/reviews.

It writes directly to:

```text
silver/olist/order_fact/
silver/olist/item_fact/
```

as **Parquet**.

## 10. Run Silver → Gold

```bash
make gold
```

This creates business-ready datasets:

```text
gold/olist/state_month/
gold/olist/category/
gold/olist/payment/
gold/olist/delivery_review/
gold/olist/seller/
```

## 11. Run Spark SQL demonstrations

After Silver exists:

```bash
make sql
```

The SQL demo includes:

- `SELECT`
- `WHERE`
- `GROUP BY`
- `ORDER BY`
- `CASE WHEN`
- CTEs
- `DENSE_RANK()`
- `LAG()`
- month-on-month revenue growth

## 12. Run the complete ETL in one command

```bash
make etl
```

This runs, in sequence:

```text
1. Check Bronze
2. Bronze → Silver
3. Silver → Gold
4. Validate Gold
```

If any stage fails, the shell script stops and later stages do not run.

---

# AUTOMATION WITH APACHE AIRFLOW

## 13. Start Airflow

```bash
make airflow
```

Then open:

```text
http://localhost:8080
```

Default teaching login from `.env`:

```text
Username: admin
Password: admin
```

Change those values in `.env` if you want different local credentials.

## 14. The DAG

You will see a DAG called:

`olist_medallion_etl`

Its dependency graph is:

```text
check_bronze
     ↓
bronze_to_silver
     ↓
silver_to_gold
     ↓
validate_gold
```

Airflow gives you:

- a graphical DAG;
- scheduling;
- task dependencies;
- retries;
- logs;
- failure visibility;
- manual trigger buttons;
- run history.

## 15. Default schedule

`.env` contains:

```env
OLIST_ETL_SCHEDULE=0 2 * * *
```

The DAG timezone is **Africa/Johannesburg**, so this means:

> Run every day at 02:00 South African time.

For classroom testing, trigger the DAG manually from the Airflow UI instead of waiting until 02:00.

## 16. Change the schedule

Examples:

Every hour:

```env
OLIST_ETL_SCHEDULE=0 * * * *
```

Every day at 08:30:

```env
OLIST_ETL_SCHEDULE=30 8 * * *
```

Every Monday at 06:00:

```env
OLIST_ETL_SCHEDULE=0 6 * * 1
```

After changing `.env`, restart Airflow:

```bash
docker compose down
docker compose up -d airflow
```

---

# SIMPLE ALTERNATIVE: WSL CRON

If you do not want Airflow, Linux `cron` can schedule the full ETL script.

See:

`scripts/install_cron_example.txt`

Example:

```cron
0 2 * * * cd /home/YOUR_USER/olist-wsl-azure-etl && /usr/bin/bash scripts/run_etl.sh >> logs/cron-etl.log 2>&1
```

Airflow is better for teaching orchestration because students can see the pipeline graph, logs, dependencies and retries.

---

# VS CODE TASKS

Press:

`Ctrl+Shift+P` → **Tasks: Run Task**

You can run:

- ETL: Test Bronze
- ETL: Bronze to Silver
- ETL: Silver to Gold
- ETL: Run All
- Airflow: Start
- Airflow: Logs

This is useful when teaching students who are not yet comfortable with Linux commands.

---

# PROJECT STRUCTURE

```text
olist-wsl-azure-etl/
│
├── .env.example
├── .gitignore
├── docker-compose.yml
├── Makefile
├── README.md
├── requirements.txt
│
├── docker/
│   ├── Dockerfile.spark
│   └── Dockerfile.airflow
│
├── jobs/
│   ├── 00_test_bronze.py
│   ├── 01_bronze_to_silver.py
│   ├── 02_silver_to_gold.py
│   ├── 03_validate_gold.py
│   └── 04_spark_sql_demo.py
│
├── airflow/
│   └── dags/
│       └── olist_medallion_etl.py
│
├── scripts/
│   ├── run_etl.sh
│   └── install_cron_example.txt
│
├── docs/
│   └── ARCHITECTURE.md
│
└── .vscode/
    └── tasks.json
```

---

# WHAT IS AUTOMATED, AND WHAT IS NOT?

## Azure Data Factory

Your existing ADF pipeline automates **ingestion into Bronze**. ADF can have its own schedule or event trigger.

## Airflow in this project

Airflow automates:

```text
Bronze check → Silver transformation → Gold transformation → validation
```

This is therefore a **hybrid architecture**:

```text
ADF = Azure ingestion/orchestration
Airflow = local Spark transformation orchestration
Docker = reproducible runtime
PySpark = transformation engine
ADLS = persistent storage
```

For a classroom or development environment this is strong and cost-effective.

For production, the laptop/WSL machine is a limitation: it must be powered on and Docker must be running. An enterprise deployment would normally move the Spark/Airflow compute to always-on cloud infrastructure or use Azure Databricks, Synapse Spark, Fabric, AKS, Container Apps, or another managed service.

---

# USEFUL COMMANDS

Build images:

```bash
make build
```

Test Bronze:

```bash
make test
```

Build Silver:

```bash
make silver
```

Build Gold:

```bash
make gold
```

Run SQL examples:

```bash
make sql
```

Run all ETL:

```bash
make etl
```

Start Airflow:

```bash
make airflow
```

View Airflow logs:

```bash
make logs
```

Stop containers:

```bash
make stop
```

Delete containers and Airflow volumes:

```bash
make clean
```

`make clean` removes local Airflow state/history, but it does **not** delete your Azure Bronze/Silver/Gold files.
