"""Tests for the Silver star-schema rules: keys, latest version and re-posts."""
import hashlib
from datetime import datetime

from pyspark.sql.functions import col

from silver_cleaners.rules import collapse_reposts, hash_key, latest_per_listing


def test_hash_key_ignores_case_and_spaces_and_marks_null(spark):
    df = spark.createDataFrame(
        [("Cairo", " New Cairo ", None), ("cairo", "new cairo", None), ("Cairo", "Maadi", None)],
        "city string, town string, district string",
    ).withColumn("k", hash_key("city", "town", "district"))
    keys = [r.k for r in df.collect()]
    assert keys[0] == keys[1]
    assert keys[0] != keys[2]
    assert keys[0] == hashlib.md5("cairo|new cairo|~".encode()).hexdigest()
    assert len(keys[0]) == 32


def test_latest_per_listing_keeps_most_recent_scrape(spark):
    rows = [
        ("A", 100.0, datetime(2026, 1, 1)),
        ("A", 120.0, datetime(2026, 2, 1)),
        ("B", 50.0, None),
        ("B", 55.0, datetime(2026, 1, 1)),
    ]
    df = spark.createDataFrame(rows, "listing_id string, price_egp double, scraped_at timestamp")
    out = {r.listing_id: r.price_egp for r in latest_per_listing(df).collect()}
    assert out == {"A": 120.0, "B": 55.0}


# Dates are written as text and cast inside Spark. A Python datetime is converted with
# the time zone of the computer, which shifts midnight and breaks the time-of-day rule.
COLS = ("listing_id string, city string, town string, district string, subdistrict string, "
        "category string, property_type string, offering_type string, listed_date string, "
        "bedrooms int, bathrooms int, area_value double, price_egp double, price_period string, "
        "scraped_at string")


def listing(listing_id, scraped, listed, price=5_000_000.0):
    return (listing_id, "Cairo", "New Cairo", "5th Settlement", None, "Residential", "Apartment",
            "sale", listed, 3, 2, 150.0, price, "one_time", scraped)


def make_df(spark, rows):
    df = spark.createDataFrame(rows, COLS)
    return df.withColumn("listed_date", col("listed_date").cast("timestamp")) \
             .withColumn("scraped_at", col("scraped_at").cast("timestamp"))


def test_reposts_with_a_real_time_of_day_collapse_to_the_oldest_copy(spark):
    listed = "2026-03-01 14:30:05"
    df = make_df(spark, [
        listing("late", "2026-03-10 00:00:00", listed),
        listing("early", "2026-03-02 00:00:00", listed),
    ])
    assert [r.listing_id for r in collapse_reposts(df).collect()] == ["early"]


def test_listings_dated_at_midnight_are_not_collapsed(spark):
    listed = "2026-03-01 00:00:00"
    df = make_df(spark, [
        listing("one", "2026-03-02 00:00:00", listed),
        listing("two", "2026-03-03 00:00:00", listed),
    ])
    assert sorted(r.listing_id for r in collapse_reposts(df).collect()) == ["one", "two"]


def test_different_prices_are_not_reposts(spark):
    listed = "2026-03-01 14:30:05"
    df = make_df(spark, [
        listing("a", "2026-03-02 00:00:00", listed, 5_000_000.0),
        listing("b", "2026-03-03 00:00:00", listed, 5_100_000.0),
    ])
    assert sorted(r.listing_id for r in collapse_reposts(df).collect()) == ["a", "b"]