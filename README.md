# Egypt Real Estate Data Pipeline
## 🎥 Project Demo

▶️ **[Watch Project Demo Video (Google Drive)](https://drive.google.com/file/d/1psdBYIZ8MpK5R2wXnJmHoivRqgdN6z3f/view?usp=drivesdk)**

---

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
- `streaming_project/Scripts/`: Bronze loader (batch) and the incremental
  USD/EGP fetch script invoked by the Airflow DAGs.
- `tests/`: small local fixture test for the Fabric batch transformations.

Runtime directories such as `streaming_project/state/` and
`streaming_project/checkpoints/` contain producer offsets and Spark streaming
checkpoints. Keep them if you need the local stream to resume from its saved
position. `streaming_project/ivy/`, Python `__pycache__/`, `logs/`, and dbt
`target/` are generated caches or outputs and are excluded from Git. The local
PostgreSQL profile report is written under `streaming_project/logs/`.

`streaming_project/listings.csv` is a large local input and is intentionally
not tracked by Git. The local producer requires it.

## Pipelines: batch and incremental

Two Airflow DAGs run the same scripts in different modes.

| | Batch / initial load | Incremental |
|---|---|---|
| DAG | `real_estate_batch_initial_load` | `real_estate_incremental_daily` |
| Trigger | Manual (`schedule=None`) | `@daily` |
| Sources | Source CSVs, everything in the stream Bronze table, recent USD/EGP rates | New rows in `bronze.raw_listings_stream`, recent USD/EGP rates |
| Silver | Full rebuild of every table | `silver.listings_stream` appends rows newer than its latest `_ingested_at`; `silver.listing` is upserted for new listings; small dimensions are rebuilt |
| Gold | `dbt run --full-refresh` | `dbt run` (`fact_listing` is an incremental model on `_silver_processed_at`) |

Run the batch DAG once to build everything from scratch (or whenever you want
a clean rebuild). The incremental DAG then keeps the tables current.

**Real-time ingestion** runs outside Airflow: the producer replays
`listings.csv` into Kafka, Spark Structured Streaming upserts the messages into
`bronze.raw_listings_stream`. The producer replays a CSV, so the stream is
simulated.

**Scripts with two modes**

- `silver_cleaners/clean_listings_stream.py`: no argument rebuilds the table;
  `--incremental` processes only new Bronze rows.
- `build_silver_star_schema.py`: no argument rebuilds every table;
  `--incremental` upserts only new listings into `silver.listing`.
- `Scripts/fetch_usd_egp_incremental.py` pulls daily EGP=X rates from Yahoo
  Finance (`yfinance`) and upserts the monthly average for the previous and the
  current month. The history comes from the CSV in the batch load.

**Known limitations**

- `fact_listing` does not refresh existing rows. Listings loaded earlier in a
  month keep that month's USD/EGP average as it was at load time.
- If an updated listing stops passing the cleaning filters, its previous Silver
  version is not removed by the incremental run. A batch run corrects it.
- The Fabric job always rebuilds from full snapshots.
- The local stack uses Airflow `standalone` with `SequentialExecutor`; it is
  intended for development.

## Run locally

From the repository root, create `.env` from the example only if it does not
already exist. Set distinct local passwords, then start the stack:

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
docker compose --env-file .env -f streaming_project\docker-compose.yml up --build -d
```

Open Airflow at `http://localhost:8081`. The DAGs are
`real_estate_batch_initial_load` (run once, manually) and
`real_estate_incremental_daily` (scheduled). If the generated admin password
is not in the container logs, create a user with
`docker exec airflow airflow users create --username <name> --password <password> --firstname <first> --lastname <last> --role Admin --email <email>`.
To stop the stack without deleting database volumes:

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
details. The Gold agent and broker dimensions also contain contact columns, so
restrict access to them as well. The Fabric job rebuilds tables from full
snapshots and does not retain historical daily snapshots.
