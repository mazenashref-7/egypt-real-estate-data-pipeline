import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, initcap, lower, current_timestamp,
    regexp_replace, when, coalesce, to_timestamp, date_format,
)
from pyspark.sql.types import DoubleType, IntegerType, BooleanType, StringType
from _common import postgres_connection
from incremental_sql import watermark_sql, bronze_rows_after

import os

if os.getenv("STREAM_ENABLED", "true").lower() in ("0", "false", "no"):
    print("STREAM_ENABLED=false: listings stream cleaner skipped")
    sys.exit(0)

spark = SparkSession.builder \
    .appName("01_CleanListingsStream") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3") \
    .config("spark.sql.shuffle.partitions", "16") \
    .getOrCreate()

db_url, db_properties = postgres_connection()

BRONZE_TABLE = "bronze.raw_listings_stream"
SILVER_TABLE = "silver.listings_stream"
INCREMENTAL = "--incremental" in sys.argv
SKIP_INITCAP = [
    "url", "link", "image", "video", "description", "email",
    "id", "date", "month", "phone", "whatsapp", "reference", "code", "rera"
]
BOOL_COLS = [
    "is_premium", "is_verified", "is_featured",
    "is_new_construction", "is_direct_from_dev", "is_exclusive",
    "has_view_360", "agent_is_super"
]
INT_COLS = ["bedrooms", "bathrooms", "images_count"]

if INCREMENTAL:
    last_ts = spark.read.jdbc(
        db_url, watermark_sql(SILVER_TABLE), properties=db_properties
    ).collect()[0][0]
    source = bronze_rows_after(BRONZE_TABLE, last_ts)
else:
    source = BRONZE_TABLE

df = spark.read.jdbc(db_url, source, properties=db_properties)
df = df.cache()
initial_count = df.count()

if initial_count == 0:
    df.unpersist()
    spark.stop()
    if INCREMENTAL:
        print("No new rows; nothing to do")
        sys.exit(0)
    raise ValueError(f"{BRONZE_TABLE} is empty; refusing to replace {SILVER_TABLE}")
# ---------------------------------------------------------------
# Cleaning (unchanged)
# ---------------------------------------------------------------
if "listing_id" in df.columns:
    df = df.dropDuplicates(["listing_id"])

for field in df.schema.fields:
    c = field.name
    if isinstance(field.dataType, StringType):
        df = df.withColumn(c, trim(col(c)))
        df = df.withColumn(c, when(col(c) == "", None).otherwise(col(c)))
        if not any(k in c.lower() for k in SKIP_INITCAP):
            df = df.withColumn(c, initcap(col(c)))
if "city" in df.columns:
    city_key = lower(trim(col("city")))
    df = df.withColumn(
        "city",
        when(city_key == "south sainai", "South Sinai")
        .when(city_key == "al daqahlya", "Dakahlia")
        .when(city_key == "demyat", "Damietta")
        .when(city_key.isin("north coast", "matrouh"), "Matruh")
        .otherwise(col("city"))
    )
if "offering_type" in df.columns:
    ot = lower(trim(col("offering_type")))
    df = df.withColumn(
        "offering_type",
        when(ot.isin("rs", "residential for sale"), "sale")
        .when(ot.isin("rr", "residential for rent"), "rent")
        .otherwise(None)
    )
for c in ["price_egp", "area_value", "lat", "lon"]:
    if c in df.columns:
        cleaned = regexp_replace(col(c).cast(StringType()), "[^0-9.-]", "")
        df = df.withColumn(c, when(cleaned == "", None).otherwise(cleaned).cast(DoubleType()))

for c in INT_COLS:
    if c in df.columns:
        cleaned = regexp_replace(col(c).cast(StringType()), "[^0-9-]", "")
        df = df.withColumn(c, when(cleaned == "", None).otherwise(cleaned).cast(IntegerType()))

for c in BOOL_COLS:
    if c in df.columns:
        v = lower(trim(col(c).cast(StringType())))
        df = df.withColumn(
            c,
            when(v.isin("true", "1", "yes", "y", "t"), True)
            .when(v.isin("false", "0", "no", "n", "f"), False)
            .otherwise(None)
            .cast(BooleanType())
        )

for c in ["price_currency", "price_period", "area_unit"]:
    if c in df.columns:
        df = df.withColumn(c, lower(trim(col(c).cast(StringType()))))
        df = df.withColumn(c, when(col(c) == "", None).otherwise(col(c)))

if "price_egp" in df.columns and "price_currency" in df.columns:
    df = df.withColumn(
        "price_currency",
        when(col("price_currency").isNull() & col("price_egp").isNotNull(), "egp")
        .otherwise(col("price_currency"))
    )

if "scraped_at" in df.columns:
    cleaned_scraped = trim(regexp_replace(lower(col("scraped_at").cast(StringType())), "z$", ""))
    df = df.withColumn(
        "scraped_at",
        coalesce(
            to_timestamp(cleaned_scraped, "yyyy-MM-dd't'HH:mm:ss.SSSSSS"),
            to_timestamp(cleaned_scraped, "yyyy-MM-dd't'HH:mm:ss.SSS"),
            to_timestamp(cleaned_scraped, "yyyy-MM-dd't'HH:mm:ss"),
            to_timestamp(cleaned_scraped, "yyyy-MM-dd HH:mm:ss"),
            to_timestamp(col("scraped_at"))
        )
    )

listed_ts = None
if "listed_date" in df.columns:
    cleaned_listed = trim(regexp_replace(lower(col("listed_date").cast(StringType())), "z$", ""))
    listed_ts = coalesce(
        to_timestamp(cleaned_listed, "yyyy-MM-dd't'HH:mm:ss.SSSSSS"),
        to_timestamp(cleaned_listed, "yyyy-MM-dd't'HH:mm:ss.SSS"),
        to_timestamp(cleaned_listed, "yyyy-MM-dd't'HH:mm:ss"),
        to_timestamp(cleaned_listed, "yyyy-MM-dd"),
        to_timestamp(col("listed_date"))
    )

ref_ts = coalesce(
    col("scraped_at") if "scraped_at" in df.columns else None,
    listed_ts,
    to_timestamp(col("_ingested_at")) if "_ingested_at" in df.columns else None
)
df = df.withColumn("listing_year_month", date_format(ref_ts, "yyyy-MM"))

if "price_egp" in df.columns:
    df = df.filter(col("price_egp").isNotNull() & (col("price_egp") > 0))
if "area_value" in df.columns:
    df = df.filter(col("area_value").isNull() | (col("area_value") > 0))

df = df.withColumn("_silver_processed_at", current_timestamp()).cache()
final_count = df.count()

# ---------------------------------------------------------------
# Batch: rebuild the whole table from Bronze. Incremental: append only new rows.
# ---------------------------------------------------------------
df.write.jdbc(db_url, SILVER_TABLE, mode="append" if INCREMENTAL else "overwrite", properties=db_properties)
df.unpersist()
spark.stop()
mode = "incremental append" if INCREMENTAL else "full snapshot"
print(f"✅ Done {SILVER_TABLE} ({mode}): {initial_count} -> {final_count}")