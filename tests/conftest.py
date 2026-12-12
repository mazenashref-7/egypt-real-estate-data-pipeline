import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))                      # fabric/
sys.path.insert(0, str(ROOT / "streaming_project"))  # silver_cleaners/

# Spark starts its Python workers with the command "python3". On Windows that name
# can point to the Microsoft Store shortcut, so use the interpreter running pytest.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("silver-rules-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture()
def pg():
    """Connection to a throwaway PostgreSQL database.

    Set TEST_PG_DSN to a database used only for tests, for example
    "dbname=realestate_test user=postgres host=localhost". The tests create and
    drop tables in the bronze and silver schemas, so the database name must
    contain "test".
    """
    dsn = os.getenv("TEST_PG_DSN")
    if not dsn:
        pytest.skip("TEST_PG_DSN is not set")
    psycopg2 = pytest.importorskip("psycopg2")
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SELECT current_database()")
    name = cur.fetchone()[0]
    if "test" not in name:
        conn.close()
        pytest.fail(f"Refusing to run against database {name!r}: its name must contain 'test'")
    cur.execute("DROP SCHEMA IF EXISTS bronze CASCADE; DROP SCHEMA IF EXISTS silver CASCADE;")
    cur.execute("CREATE SCHEMA bronze; CREATE SCHEMA silver;")
    cur.execute('CREATE TABLE bronze.raw_listings_stream (listing_id text, "_ingested_at" timestamp)')
    cur.execute('CREATE TABLE silver.listings_stream (listing_id text, "_ingested_at" timestamp)')
    for t in ("listing", "listing_stg"):
        cur.execute(f'CREATE TABLE silver.{t} (listing_id text, price_egp double precision, "_ingested_at" timestamp)')
    yield cur
    cur.execute("DROP SCHEMA IF EXISTS bronze CASCADE; DROP SCHEMA IF EXISTS silver CASCADE;")
    conn.close()