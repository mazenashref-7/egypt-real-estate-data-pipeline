"""Tests for the incremental load SQL. They need a throwaway PostgreSQL database."""
from silver_cleaners.incremental_sql import (
    NEW_LISTING_IDS_SQL, bronze_rows_after, upsert_listing_sql, watermark_sql,
)

T1, T2, T3 = "2026-01-01 10:00:00", "2026-01-02 10:00:00", "2026-01-03 10:00:00"


def ids(cur, sql):
    cur.execute(f"SELECT listing_id FROM {sql} ORDER BY listing_id")
    return [r[0] for r in cur.fetchall()]


def test_watermark_is_the_latest_ingested_at_in_silver(pg):
    pg.execute(f"SELECT v FROM {watermark_sql('silver.listings_stream')}")
    assert pg.fetchone()[0] is None  # empty Silver: no watermark yet
    pg.execute(f"INSERT INTO silver.listings_stream VALUES ('A', '{T1}'), ('B', '{T2}')")
    pg.execute(f"SELECT v FROM {watermark_sql('silver.listings_stream')}")
    assert pg.fetchone()[0] == T2


def test_without_a_watermark_all_bronze_rows_are_read():
    assert bronze_rows_after("bronze.raw_listings_stream", None) == "bronze.raw_listings_stream"


def test_only_bronze_rows_newer_than_the_watermark_are_read(pg):
    pg.execute(f"INSERT INTO bronze.raw_listings_stream VALUES ('A', '{T1}'), ('B', '{T2}'), ('C', '{T3}')")
    assert ids(pg, bronze_rows_after("bronze.raw_listings_stream", T2)) == ["C"]


def test_new_listing_ids_are_those_newer_than_silver_listing(pg):
    pg.execute(f"INSERT INTO silver.listings_stream VALUES ('A', '{T1}'), ('B', '{T2}'), ('C', '{T3}'), ('D', '{T3}')")
    pg.execute(f"INSERT INTO silver.listing VALUES ('A', 1, '{T1}'), ('B', 2, '{T2}')")
    assert ids(pg, NEW_LISTING_IDS_SQL) == ["C", "D"]


def test_everything_is_new_when_silver_listing_is_empty(pg):
    pg.execute(f"INSERT INTO silver.listings_stream VALUES ('A', '{T1}'), ('B', '{T2}')")
    assert ids(pg, NEW_LISTING_IDS_SQL) == ["A", "B"]


def test_upsert_replaces_changed_listings_without_duplicates(pg):
    pg.execute(f"INSERT INTO silver.listing VALUES ('A', 1, '{T1}'), ('B', 2, '{T1}')")
    pg.execute(f"INSERT INTO silver.listing_stg VALUES ('B', 9, '{T2}'), ('C', 3, '{T2}')")
    pg.execute(upsert_listing_sql(["listing_id", "price_egp", "_ingested_at"]))
    pg.execute("SELECT listing_id, price_egp FROM silver.listing ORDER BY listing_id")
    assert pg.fetchall() == [("A", 1.0), ("B", 9.0), ("C", 3.0)]


def test_running_the_upsert_twice_changes_nothing(pg):
    pg.execute(f"INSERT INTO silver.listing VALUES ('A', 1, '{T1}')")
    pg.execute(f"INSERT INTO silver.listing_stg VALUES ('A', 5, '{T2}'), ('B', 3, '{T2}')")
    sql = upsert_listing_sql(["listing_id", "price_egp", "_ingested_at"])
    pg.execute(sql)
    pg.execute("SELECT * FROM silver.listing ORDER BY listing_id")
    first = pg.fetchall()
    pg.execute(sql)
    pg.execute("SELECT * FROM silver.listing ORDER BY listing_id")
    assert pg.fetchall() == first


def test_a_second_incremental_run_finds_nothing_new(pg):
    pg.execute(f"INSERT INTO silver.listings_stream VALUES ('A', '{T1}'), ('B', '{T2}')")
    pg.execute(f"INSERT INTO silver.listing VALUES ('A', 1, '{T1}')")
    assert ids(pg, NEW_LISTING_IDS_SQL) == ["B"]
    pg.execute(f"INSERT INTO silver.listing_stg VALUES ('B', 2, '{T2}')")
    pg.execute(upsert_listing_sql(["listing_id", "price_egp", "_ingested_at"]))
    assert ids(pg, NEW_LISTING_IDS_SQL) == []
