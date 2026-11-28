# Fabric Lakehouse deployment

This folder contains a batch Spark job for Microsoft Fabric. It replaces the
local Kafka-to-PostgreSQL path for cloud runs; the existing Docker Compose
stack remains for local development only.

For the optional local Compose stack, copy the root `.env.example` to `.env`
and set distinct local passwords. Never commit or upload `.env`.

## Required files

Create `Files/raw` in the Lakehouse and upload these files using the exact names:

- `propertyfinder.csv`
- `listings.csv`
- `egypt_real_estate_listings.csv`
- `usd_egp_monthly_2021_2026.csv`
- `egypt_inflation_monthly_2021_2026.csv`
- `egypt_locations.csv`

`listings.csv` is about 786 MB and is intentionally ignored by Git. Don't
commit it. Upload it through an Azure Data Lake Storage Gen2 shortcut or a
Fabric data pipeline rather than the browser upload control. The other raw
CSV files already exist under `data/raw`.

The job validates all six source files before replacing the current Bronze
tables, then rebuilds Silver and Gold from those snapshots. Keep source files
complete; an incremental or historical-snapshot feed needs a separate
retention design before enabling a recurring schedule.

## Create and run the Fabric job

1. Assign the Fabric workspace to a capacity and create a Lakehouse.
2. Upload the six files above to `Files/raw`. Restrict access to the Lakehouse:
   listing data contains contact details, which this pipeline retains in
   Bronze and Silver. The analytics-facing Gold agent and broker dimensions
   omit contact details.
3. Create an Apache Spark job definition in the workspace. Upload
   `lakehouse_job.py` as its main definition file and associate the Lakehouse
   as the default Lakehouse.
4. Run the job manually once. It fails on missing files, missing required
   columns, malformed CSV rows, empty inputs, or invalid Gold key
   relationships; inspect the run output before scheduling.
5. To orchestrate the profiler too, create a second Spark job definition from
   `streaming_project/Profile_All_tables.py`, associate the same Lakehouse,
   and add both jobs to a Data Factory pipeline in this order:
   `Lakehouse batch job` -> `Profile tables job`. Schedule the pipeline only
   after confirming the source files will be refreshed as complete snapshots.
6. Configure a Power BI semantic model from the `gold_*` tables. Do not expose
   the raw or Silver contact columns to general report consumers.
7. Use Fabric Git integration or deployment pipelines for promotion. Rebind
   the Spark job definition to the target workspace's Lakehouse and verify the
   execution identity has the required Lakehouse permissions.

No Fabric workspace IDs, credentials, or personal data are embedded in the
job. The notebook/job runtime supplies Spark and Delta; no PostgreSQL JDBC
driver, Airflow, dbt, or local Kafka service is required for this batch path.

## Local validation

The job can be tested with a small local fixture using PySpark:

```powershell
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:FABRIC_TABLE_FORMAT = "parquet"
python -m unittest discover -s tests -v
```

For Fabric, leave `FABRIC_TABLE_FORMAT` unset so the job writes Delta tables.
