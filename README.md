# Egypt Real Estate Data Pipeline

## 🎥 Project Demo

▶️ **[Watch Project Demo Video (Google Drive)](https://drive.google.com/file/d/1psdBYIZ8MpK5R2wXnJmHoivRqgdN6z3f/view?usp=drivesdk)**

---

A data engineering project that turns raw Egyptian real estate listings into an
analytics-ready star schema. Data moves through a Bronze, Silver and Gold
(medallion) architecture in PostgreSQL. Spark cleans and models the data, dbt
builds the Gold layer, and Airflow runs an initial load and a daily incremental
load. A real-time path (Kafka and Spark Structured Streaming) keeps the Bronze
stream table current.

The full documentation (architecture, data models, data dictionary, results,
tests) is in [`documentation/`](documentation/) as a PDF. The presentation is in
[`presentation/`](presentation/).

## Problem and objectives

**Problem.** Listings come from several sources (scraped files, a listing stream,
an exchange-rate API). The raw data has wrong prices, placeholder areas,
re-posted listings and inconsistent city names, so prices cannot be compared or
trusted.

**Objectives**

- Load every source into Bronze without changing it.
- Clean and type the data in Silver and model it as a star schema.
- Build a Gold layer that analysts can query from BI tools, with one definition
  per business metric.
- Support a full initial load and a daily incremental load of only new or
  changed listings.
- Check data values, not only keys, and report problems.

**Questions the data answers**

- How do asking sale prices per square metre differ between cities and property
  types?
- How does the asking rent relate to the asking sale price?
- How did asking prices move from 2021 to 2025, in EGP and in USD?

## Architecture at a glance

```
CSV files ----------> load_to_bronze.py ----------+
Yahoo Finance (USD/EGP) -> fetch_usd_egp ---------+--> BRONZE --> SILVER --> GOLD --> BI tools
listings.csv -> Kafka -> Spark Streaming ---------+   raw        Spark      dbt      Power BI,
                                                      as loaded  cleaners   star     Excel,
                                                                 + star     schema   MetricFlow
                                                                 schema     + metrics
Airflow orchestrates the batch and the daily incremental DAGs (PostgreSQL 16).
```

## What makes it different

- **Real-time and batch in one design.** A streaming path feeds Bronze every
  10 seconds, and a daily DAG carries only new rows to Silver and Gold. The same
  scripts serve both loads through a flag.
- **Watermark without a metadata table.** The watermark is the latest
  `_ingested_at` already stored in Silver, so a failed write cannot move it.
- **Incremental Gold.** `fact_listing` is a dbt incremental model, so changed
  listings replace their old rows and an empty run changes nothing.
- **Value-level data quality.** The dbt tests passed while the data was wrong.
  Profiling found, for example, a text format (`2.5E7`) that corrupted 9,292
  prices. Each problem has a fix and a check in `Scripts/check_data_quality.py`.
- **Currency and inflation context.** Every listing carries the USD/EGP rate and
  the inflation rates of its month, so prices can be read in USD.
- **Metrics defined once.** Six business metrics and five semantic models in dbt,
  queryable with MetricFlow.
- **A second target.** The same medallion model runs as a Microsoft Fabric
  Lakehouse job that validates its inputs.
- **Automated tests.** 21 tests cover the cleaning rules, the star-schema rules
  and the incremental SQL.

## Key results

These come from asking prices, with the method and the limits explained in the
documentation (section 9).

- The median asking sale price in EGP rose 3.4 times between 2021 and 2025, but
  only 8% in USD. Most of the rise follows the exchange rate.
- Matruh has the highest asking price per sqm (about 97.9 thousand EGP) and
  Alexandria the lowest (about 41.0 thousand) among cities with enough listings.
- Villas, chalets and twin houses are the most expensive property types per sqm;
  apartments are the cheapest and the most common.

The charts are in [`charts/`](charts/).

## Repository layout

- `data/raw/`: shared source CSVs and source preparation scripts.
- `documentation/`: the full project documentation (PDF).
- `docs/`: screenshots that show the project running: the Airflow DAG runs, the
  data quality check and the test results.
- `charts/`: charts of the price analysis (see the results section of the
  documentation).
- `presentation/`: the project presentation.
- `fabric/`: Fabric Spark job and deployment instructions.
- `streaming_project/`: local Compose stack, Airflow DAG, cleaners, and dbt
  project.
- `streaming_project/Scripts/`: Bronze loader (batch), the incremental
  USD/EGP fetch script invoked by the Airflow DAGs, and the data quality check.
- `streaming_project/silver_cleaners/`: one cleaner per source. `rules.py` holds
  the cleaning and star-schema rules and `incremental_sql.py` the incremental
  load SQL, both used by the scripts and covered by tests.
- `tests/`: pytest tests for the cleaning rules, the star-schema rules and the
  incremental SQL, plus a small fixture test for the Fabric batch
  transformations.

Runtime directories such as `streaming_project/state/` and
`streaming_project/checkpoints/` contain producer offsets and Spark streaming
checkpoints. Keep them if you need the local stream to resume from its saved
position. `streaming_project/ivy/`, Python `__pycache__/`, `logs/`, and dbt
`target/` are generated caches or outputs and are excluded from Git. The local
PostgreSQL profile report is written under `streaming_project/logs/`.

`streaming_project/listings.csv` is a large local input and is intentionally
not tracked by Git. The local producer requires it. Without it, set
`STREAM_ENABLED=false` in `.env` (see below).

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

**Running without the stream file.** Set `STREAM_ENABLED=false` in `.env`
(default `true`). The stream cleaner then exits at once, the star-schema build
reads only the propertyfinder Silver table, and the profiler skips the stream
Bronze tables. Do not start the `kafka`, `spark` and `producer` services in this
mode.

**Known limitations**

- `fact_listing` does not refresh existing rows. Listings loaded earlier in a
  month keep that month's USD/EGP average as it was at load time.
- If an updated listing stops passing the cleaning filters, its previous Silver
  version is not removed by the incremental run. A batch run corrects it.
- The data-quality fixes for large prices, small areas and rent per sqm exist in
  the propertyfinder cleaner only, not in the stream cleaner.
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

After a batch build, check the Gold data values (prints PASS, WARN or FAIL per
check):

```powershell
docker exec airflow python /app/Scripts/check_data_quality.py
```

## Tests

The tests need Java 17 or newer (for Spark) and Python 3.10 or newer.

```powershell
pip install -r requirements-test.txt
pytest tests
```

| Test file | What it checks |
|---|---|
| `tests/test_silver_rules.py` | Price parsing (`2.5E7`), small areas, city spelling, offering type, price period, rent cap |
| `tests/test_star_schema_rules.py` | MD5 keys, latest version per listing, re-post collapse |
| `tests/test_incremental_sql.py` | Watermark, new listing ids, upsert, idempotence (needs PostgreSQL) |
| `tests/test_fabric_lakehouse_job.py` | The Fabric job on a small fixture |

The incremental SQL tests are skipped unless `TEST_PG_DSN` points to a database
that is used only for tests. Its name must contain `test`, because the tests
create and drop tables in the `bronze` and `silver` schemas. With the local
stack running:

```powershell
docker exec postgres psql -U postgres -c "CREATE DATABASE realestate_test"
$env:TEST_PG_DSN = "dbname=realestate_test user=postgres password=<PG_PASSWORD> host=127.0.0.1 port=5434"
pytest tests
```

Without `TEST_PG_DSN` the result is `14 passed, 7 skipped`; with it, all 21 tests
run.

## Screenshots

The screenshots are in [`docs/`](docs/).

**Tests: 21 passed**

![Test results](docs/test.png)

**Data quality check (all checks PASS)**

![Data quality check](docs/check_data_quality.png)

**Airflow: batch (initial load) DAG run**

![Batch DAG run, part 1](docs/real_estate_batch_initial_load1.jpeg)

![Batch DAG run, part 2](docs/real_estate_batch_initial_load2.png)

**Airflow: incremental DAG run**

![Incremental DAG run](docs/real_estate_incremental_daily.png)

## Deploy to Fabric

Follow [fabric/README.md](fabric/README.md). Do not upload `.env`; restrict
access to raw and Silver Lakehouse tables because source data includes contact
details. The Gold agent and broker dimensions also contain contact columns, so
restrict access to them as well. The Fabric job rebuilds tables from full
snapshots and does not retain historical daily snapshots.