"""Tests for the cleaning rules of the propertyfinder cleaner."""
from pyspark.sql.functions import col

from silver_cleaners.rules import (
    drop_bad_rent, map_offering_type, map_price_period,
    normalize_city, null_small_area, parse_number,
)


def values(spark, data, column, fn):
    df = spark.createDataFrame([(v,) for v in data], "v string" if isinstance(data[0], (str, type(None))) else "v double")
    return [r[0] for r in df.select(fn(col("v")).alias(column)).collect()]


def test_parse_number_keeps_scientific_notation(spark):
    # Regression: 2.5E7 used to lose its "E" and become 2.57.
    assert values(spark, ["2.5E7", "25000000.0"], "n", parse_number) == [25000000.0, 25000000.0]


def test_parse_number_strips_text_only_when_cast_fails(spark):
    assert values(spark, ["EGP 1,200,000", "12.5", "", None], "n", parse_number) == [1200000.0, 12.5, None, None]


def test_small_areas_become_null(spark):
    out = values(spark, [15.0, 20.0, 21.0, 150.0, None], "a", null_small_area)
    assert out == [None, None, 21.0, 150.0, None]


def test_city_spelling_and_matruh_merge(spark):
    cities = ["South Sainai", "Al Daqahlya", "Demyat", "North Coast", " Matrouh ", "Cairo", None]
    assert values(spark, cities, "c", normalize_city) == [
        "South Sinai", "Dakahlia", "Damietta", "Matruh", "Matruh", "Cairo", None,
    ]


def test_offering_type_mapping(spark):
    out = values(spark, ["RS", "Residential For Sale", "rr", "residential for rent", "commercial", None], "o", map_offering_type)
    assert out == ["sale", "sale", "rent", "rent", None, None]


def test_price_period_sell_becomes_one_time(spark):
    assert values(spark, ["sell", "monthly", "one_time", None], "p", map_price_period) == [
        "one_time", "monthly", "one_time", None,
    ]


def test_drop_bad_rent_applies_only_to_monthly_rent_above_the_cap(spark):
    rows = [
        ("high monthly rent", "rent", "monthly", 100.0, 600000.0),   # 6,000 per sqm: dropped
        ("normal monthly rent", "rent", "monthly", 100.0, 30000.0),  # 300 per sqm
        ("exactly at the cap", "rent", "monthly", 100.0, 500000.0),  # 5,000 per sqm: kept
        ("expensive sale", "sale", "one_time", 100.0, 90000000.0),   # sales are not capped
        ("yearly rent", "rent", "yearly", 100.0, 600000.0),          # not monthly: kept
        ("unknown area", "rent", "monthly", None, 600000.0),         # no area: kept
    ]
    df = spark.createDataFrame(rows, "name string, offering_type string, price_period string, area_value double, price_egp double")
    kept = [r.name for r in drop_bad_rent(df).collect()]
    assert kept == ["normal monthly rent", "exactly at the cap", "expensive sale", "yearly rent", "unknown area"]
