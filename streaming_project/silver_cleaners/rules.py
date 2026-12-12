"""Pure Spark cleaning and star-schema rules.

These functions hold the rules that the Silver scripts apply. They use no
database, so tests can run them on small in-memory DataFrames.
"""
from pyspark.sql import Window
from pyspark.sql.functions import (
    coalesce, col, concat_ws, date_format, lit, lower, md5,
    regexp_replace, row_number, trim, when,
)
from pyspark.sql.types import DoubleType, StringType

MIN_AREA_SQM = 20          # areas at or below this value are placeholders
MAX_RENT_PER_SQM = 5000    # monthly rents above this per sqm are data errors

REPOST_COLUMNS = [
    "city", "town", "district", "subdistrict", "category", "property_type",
    "offering_type", "listed_date", "bedrooms", "bathrooms", "area_value",
    "price_egp", "price_period",
]


def parse_number(c):
    """Cast to double directly; only strip characters when the cast fails.

    Spark writes 25000000.0 as the text 2.5E7. Stripping every non-digit first
    turned it into 2.57, so the direct cast must come first.
    """
    direct = c.cast(DoubleType())
    stripped = regexp_replace(c.cast(StringType()), "[^0-9.-]", "")
    return coalesce(direct, when(stripped == "", None).otherwise(stripped).cast(DoubleType()))


def null_small_area(c, limit=MIN_AREA_SQM):
    """Areas of `limit` sqm or less are placeholders and become NULL."""
    return when(c <= limit, None).otherwise(c)


def normalize_city(c):
    """Fix known spellings and merge North Coast and Matrouh into Matruh."""
    key = lower(trim(c))
    return (
        when(key == "south sainai", "South Sinai")
        .when(key == "al daqahlya", "Dakahlia")
        .when(key == "demyat", "Damietta")
        .when(key.isin("north coast", "matrouh"), "Matruh")
        .otherwise(c)
    )


def map_offering_type(c):
    key = lower(trim(c))
    return (
        when(key.isin("rs", "residential for sale"), "sale")
        .when(key.isin("rr", "residential for rent"), "rent")
        .otherwise(None)
    )


def map_price_period(c):
    """`sell` (propertyfinder) and `one_time` (stream) mean the same thing."""
    return when(c == "sell", "one_time").otherwise(c)


def drop_bad_rent(df, max_per_sqm=MAX_RENT_PER_SQM):
    """Remove monthly rents whose price per sqm is above the cap."""
    bad_rent = (
        (col("offering_type") == "rent")
        & (col("price_period") == "monthly")
        & col("area_value").isNotNull()
        & (col("area_value") > 0)
        & (col("price_egp") / col("area_value") > max_per_sqm)
    )
    return df.filter(~when(bad_rent, True).otherwise(False))


def hash_key(*names):
    """MD5 of lower-cased, trimmed values joined by `|` (NULL becomes `~`)."""
    return md5(concat_ws("|", *[coalesce(lower(trim(col(n))), lit("~")) for n in names]))


def latest_per_listing(df):
    """Keep the most recently scraped row of every listing_id."""
    w = Window.partitionBy("listing_id").orderBy(col("scraped_at").desc_nulls_last())
    return df.withColumn("rn", row_number().over(w)).filter(col("rn") == 1).drop("rn")


def collapse_reposts(df):
    """Keep the earliest-scraped copy of re-posted listings.

    A re-post has identical attributes under a different listing_id. Only
    listings whose listed_date carries a real time of day are collapsed.
    """
    has_time = col("listed_date").isNotNull() & (date_format(col("listed_date"), "HH:mm:ss") != "00:00:00")
    guard = when(has_time, lit(None).cast("string")).otherwise(col("listing_id"))
    w = Window.partitionBy(*[col(c) for c in REPOST_COLUMNS], guard) \
        .orderBy(col("scraped_at").asc_nulls_last(), col("listing_id").asc())
    return df.withColumn("rn", row_number().over(w)).filter(col("rn") == 1).drop("rn")
