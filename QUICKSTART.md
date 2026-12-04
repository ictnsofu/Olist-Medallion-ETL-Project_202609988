# 10-minute Quick Start

```bash
# 1. Enter project
cd olist-wsl-azure-etl

# 2. Create secrets file
cp .env.example .env

# 3. Edit .env and paste kampsetlstore key1 under AZURE_STORAGE_ACCOUNT_KEY
code .env

# 4. Build
make build

# 5. Test direct Bronze access
make test

# 6. Run the whole ETL
make etl

# 7. Optional Spark SQL lesson
make sql

# 8. Start automated Airflow scheduler/UI
make airflow
```

Open Airflow at http://localhost:8080 and enable/trigger `olist_medallion_etl`.
