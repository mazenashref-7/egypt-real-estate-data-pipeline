from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, initcap, lower, current_timestamp,
    regexp_replace, when, coalesce, to_timestamp, date_format
)
from pyspark.sql.types import DoubleType, IntegerType, BooleanType, StringType
from _common import postgres_connection
from rules import (
    parse_number, null_small_area, normalize_city, map_offering_type,
    map_price_period, drop_bad_rent,
)

spark = SparkSession.builder \
    .appName("02_CleanPropertyFinder") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3") \
    .getOrCreate()

db_url, db_properties = postgres_connection()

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
ID_PHONE_COLS = ["internal_id", "agent_id", "broker_id", "broker_phone", "contact_phone", "contact_whatsapp"]

df = spark.read.jdbc(db_url, "bronze.raw_propertyfinder", properties=db_properties)
initial_count = df.count()

if "listing_id" in df.columns:
    df = df.dropDuplicates(["listing_id"])

for c in ID_PHONE_COLS:
    if c in df.columns:
        df = df.withColumn(c, regexp_replace(col(c).cast(StringType()), r"\.0$", ""))

for field in df.schema.fields:
    c = field.name
    if isinstance(field.dataType, StringType):
        df = df.withColumn(c, trim(col(c)))
        df = df.withColumn(c, when(col(c) == "", None).otherwise(col(c)))
        if not any(k in c.lower() for k in SKIP_INITCAP):
            df = df.withColumn(c, initcap(col(c)))
if "city" in df.columns:
    df = df.withColumn("city", normalize_city(col("city")))
if "offering_type" in df.columns:
    df = df.withColumn("offering_type", map_offering_type(col("offering_type")))
if "category" in df.columns:
    cat = lower(trim(col("category")))
    df = df.withColumn(
        "category",
        when(cat.isin("buy", "rent"), "Residential").otherwise(col("category"))
    )
for c in ["price_egp", "area_value", "lat", "lon"]:
    if c in df.columns:
        df = df.withColumn(c, parse_number(col(c)))
if "area_value" in df.columns:
    df = df.withColumn("area_value", null_small_area(col("area_value")))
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
if "price_period" in df.columns:
    df = df.withColumn("price_period", map_price_period(col("price_period")))
if "price_egp" in df.columns and "price_currency" in df.columns:
    df = df.withColumn(
        "price_currency",
        when(col("price_currency").isNull() & col("price_egp").isNotNull(), "egp")
        .otherwise(col("price_currency"))
    )

for date_c in ["listed_date", "scraped_at"]:
    if date_c in df.columns:
        df = df.withColumn(date_c, to_timestamp(col(date_c)))

ref_ts = coalesce(
    col("listed_date") if "listed_date" in df.columns else None,
    col("scraped_at") if "scraped_at" in df.columns else None
)
df = df.withColumn("listing_year_month", date_format(ref_ts, "yyyy-MM"))
if {"offering_type", "price_period", "area_value", "price_egp"} <= set(df.columns):
    df = drop_bad_rent(df)
if "price_egp" in df.columns:
    df = df.filter(col("price_egp").isNotNull() & (col("price_egp") > 0))
if "area_value" in df.columns:
    df = df.filter(col("area_value").isNull() | (col("area_value") > 0))

df = df.withColumn("_silver_processed_at", current_timestamp()).cache()
final_count = df.count()

df.write.jdbc(db_url, "silver.propertyfinder_listings", mode="overwrite", properties=db_properties)
df.unpersist()
spark.stop()
print(f"✅ Done silver.propertyfinder_listings: {initial_count} -> {final_count}")