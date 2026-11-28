# Egypt Real Estate Data Pipeline

The repository supports two separate execution paths:

1. **Local streaming stack** in `streaming_project/`: Kafka, Spark Structured
   Streaming, PostgreSQL, Airflow, and dbt.
2. **Fabric batch pipeline** in `fabric/`: a Spark job that builds Bronze,
   Silver, and Gold Lakehouse tables from complete CSV snapshots.

## Repository layout

- `data/raw/`: shared source CSVs and source preparation scripts.
- `fabric/`: Fabric Spark job and deployment instructions.
- `streaming_project/`: local Compose stack, Airflow DAG, cleaners, and dbt
  project.
- `streaming_project/Scripts/`: Bronze loader invoked by the Airflow DAG.
- `tests/`: small local fixture test for the Fabric batch transformations.

Runtime directories such as `streaming_project/state/` and
`streaming_project/checkpoints/` contain producer offsets and Spark streaming
checkpoints. Keep them if you need the local stream to resume from its saved
position. `streaming_project/ivy/`, Python `__pycache__/`, `logs/`, and dbt
`target/` are generated caches or outputs and are excluded from Git. The local
PostgreSQL profile report is written under `streaming_project/logs/`.

`streaming_project/listings.csv` is a large local input and is intentionally
not tracked by Git. The local producer requires it.

## Run locally

From the repository root, create `.env` from the example only if it does not
already exist. Set distinct local passwords, then start the stack:

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
docker compose --env-file .env -f streaming_project\docker-compose.yml up --build -d
```

Open Airflow at `http://localhost:8081`. The DAG is
`real_estate_silver_pipeline`. To stop the stack without deleting database
volumes:

```powershell
docker compose --env-file .env -f streaming_project\docker-compose.yml down
```

Run the local Fabric-job fixture test from the repository root:

```powershell
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:FABRIC_TABLE_FORMAT = "parquet"
python -m unittest discover -s tests -v
```

## Deploy to Fabric

Follow [fabric/README.md](fabric/README.md). Do not upload `.env`; restrict
access to raw and Silver Lakehouse tables because source data includes contact
details. The Fabric job rebuilds tables from full snapshots and does not retain
historical daily snapshots.
