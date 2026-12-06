"""
Daily incremental pipeline.

Processes only what is new since the last run:
  - recent USD/EGP rates from the API
  - new streaming listings (bronze.raw_listings_stream, fed in real time by Kafka + Spark Streaming)
and carries them through silver and gold.

The full rebuild lives in the `real_estate_batch_initial_load` DAG.
"""
from datetime import timedelta
import os
from pathlib import Path

import pendulum
import psycopg2
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


PROJECT_DIR = Path("/app")
SPARK_OPTIONS = (
    "--master 'local[2]' "
    "--driver-memory 3g "
    "--conf spark.sql.shuffle.partitions=8 "
    "--conf spark.jars.ivy=/tmp/ivy "
    "--packages org.postgresql:postgresql:42.7.3"
)

DBT = "/home/airflow/dbt_venv/bin/dbt"
DBT_ARGS = (
    "--project-dir /opt/dbt "
    "--profiles-dir /opt/dbt/profiles "
    "--target-path /tmp/dbt_target "
    "--log-path /tmp/dbt_logs"
)


def spark_submit(script_path, extra_args=""):
    return (
        "set -euo pipefail\n"
        f"spark-submit {SPARK_OPTIONS} {script_path} {extra_args}"
    )


def run_sql_file(file_name):
    sql = (PROJECT_DIR / file_name).read_text(encoding="utf-8")
    with psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "realestate"),
        user=os.getenv("PG_USER", "postgres"),
        password=os.environ["PG_PASSWORD"],
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(sql)


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="real_estate_incremental_daily",
    description="Daily incremental load: new USD/EGP rates and new streaming listings -> silver -> gold.",
    default_args=default_args,
    start_date=pendulum.datetime(2025, 1, 1, tz="Africa/Cairo"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["real-estate", "incremental", "daily"],
) as dag:
    fetch_usd = BashOperator(
        task_id="fetch_usd_egp_recent",
        bash_command=(
            "set -euo pipefail\n"
            "python /app/Scripts/fetch_usd_egp_incremental.py"
        ),
        execution_timeout=timedelta(minutes=10),
    )

    clean_usd = BashOperator(
        task_id="run_clean_usd_egp_monthly",
        bash_command=spark_submit(PROJECT_DIR / "silver_cleaners" / "clean_usd_egp_monthly.py"),
        execution_timeout=timedelta(hours=1),
    )

    clean_stream = BashOperator(
        task_id="run_clean_listings_stream_incremental",
        bash_command=spark_submit(
            PROJECT_DIR / "silver_cleaners" / "clean_listings_stream.py",
            "--incremental",
        ),
        execution_timeout=timedelta(hours=1),
    )

    prepare_rebuild = PythonOperator(
        task_id="prepare_silver_rebuild",
        python_callable=run_sql_file,
        op_args=["prepare_silver_rebuild.sql"],
    )

    build_star_schema = BashOperator(
        task_id="build_silver_star_schema_incremental",
        bash_command=spark_submit(
            PROJECT_DIR / "build_silver_star_schema.py",
            "--incremental",
        ),
        execution_timeout=timedelta(hours=1),
    )

    apply_constraints = PythonOperator(
        task_id="apply_silver_constraints",
        python_callable=run_sql_file,
        op_args=["constraints.sql"],
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"set -euo pipefail\n{DBT} run {DBT_ARGS}",
        execution_timeout=timedelta(hours=1),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"set -euo pipefail\n{DBT} test {DBT_ARGS}",
        execution_timeout=timedelta(hours=1),
    )

    (
        fetch_usd
        >> clean_usd
        >> clean_stream
        >> prepare_rebuild
        >> build_star_schema
        >> apply_constraints
        >> dbt_run
        >> dbt_test
    )