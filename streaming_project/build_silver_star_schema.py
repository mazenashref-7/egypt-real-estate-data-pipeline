import os
import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, lit, md5, concat_ws, coalesce, lower, trim, row_number,when,
    split, explode, regexp_replace, to_timestamp, current_timestamp,date_format
)
from silver_cleaners._common import postgres_connection
from silver_cleaners.rules import latest_per_listing, collapse_reposts, hash_key
from silver_cleaners.incremental_sql import NEW_LISTING_IDS_SQL, upsert_listing_sql

spark = SparkSession.builder \
    .appName("07_BuildSilverStarSchema") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3") \
    .getOrCreate()

db_url, db_properties = postgres_connection()
INCREMENTAL = "--incremental" in sys.argv
STREAM_ENABLED = os.getenv("STREAM_ENABLED", "true").lower() not in ("0", "false", "no")


def run_sql(sql):
    jvm = spark._jvm
    loader = jvm.Thread.currentThread().getContextClassLoader()
    driver = loader.loadClass("org.postgresql.Driver").newInstance()
    props = jvm.java.util.Properties()
    props.setProperty("user", db_properties["user"])
    props.setProperty("password", db_properties["password"])
    conn = driver.connect(db_url, props)
    try:
        st = conn.createStatement()
        st.execute(sql)
        st.close()
    finally:
        conn.close()

def read(table, source):
    df = spark.read.jdbc(db_url, table, properties=db_properties).withColumn("source", lit(source))
    for c in ["listed_date", "scraped_at"]:
        df = df.withColumn(c, to_timestamp(col(c)))
    return df


def write(df, table):
    df = df.withColumn("_silver_processed_at", current_timestamp())
    df.write.jdbc(db_url, table, mode="overwrite", properties=db_properties)


def n(c):
    return coalesce(lower(trim(col(c))), lit("~"))


df = read("silver.propertyfinder_listings", "propertyfinder")
if STREAM_ENABLED:
    df = df.unionByName(read("silver.listings_stream", "listings_stream"), allowMissingColumns=True)
if "completion_stats" in df.columns:
    if "completion_status" in df.columns:
        df = df.withColumn(
            "completion_status",
            coalesce(col("completion_status"), col("completion_stats")),
        ).drop("completion_stats")
    else:
        df = df.withColumnRenamed("completion_stats", "completion_status")
for c in ["agent_id", "broker_id"]:
    df = df.withColumn(c, regexp_replace(col(c).cast("string"), r"\.0$", ""))

df = latest_per_listing(df)
df = collapse_reposts(df)
df = df.withColumn("location_id", hash_key("city", "town", "district", "subdistrict")) \
       .withColumn("property_id", hash_key("category", "property_type", "offering_type")) \
       .cache()

location = df.select("location_id", "city", "town", "district", "subdistrict", "lat", "lon") \
    .dropDuplicates(["location_id"])

property_df = df.select("property_id", "category", "property_type", "offering_type") \
    .dropDuplicates(["property_id"])

agent = df.filter(col("agent_id").isNotNull()) \
    .select("agent_id", "agent_name", "agent_email", "broker_id") \
    .dropDuplicates(["agent_id"])

broker = df.filter(col("broker_id").isNotNull()) \
    .select("broker_id", "broker_name", "broker_email", "broker_phone") \
    .dropDuplicates(["broker_id"])

listing_amenity = df.select("listing_id", explode(split(col("amenities"), ",")).alias("amenity")) \
    .withColumn("amenity", lower(trim(col("amenity")))) \
    .filter(col("amenity") != "") \
    .dropDuplicates(["listing_id", "amenity"])

listing = df.drop("city", "town", "district", "subdistrict", "category", "property_type",
                  "offering_type", "agent_name", "agent_email", "broker_id", "broker_name",
                  "broker_email", "broker_phone", "amenities",
                  "price_currency", "area_unit", "listing_year_month") \
            .withColumn("year_month", date_format(col("listed_date"), "yyyy-MM"))

write(location, "silver.location")
write(property_df, "silver.property")
write(broker, "silver.broker")
write(agent, "silver.agent")
write(listing_amenity, "silver.listing_amenity")
if INCREMENTAL and not STREAM_ENABLED:
    print("STREAM_ENABLED=false: no stream listings to upsert; silver.listing unchanged")
elif INCREMENTAL:
    new_ids = spark.read.jdbc(db_url, NEW_LISTING_IDS_SQL, properties=db_properties)
    new_listing = listing.join(new_ids, "listing_id", "left_semi")
    n_new = new_listing.count()
    if n_new == 0:
        print("No new listings; silver.listing unchanged")
    else:
        stg = new_listing.withColumn("_silver_processed_at", current_timestamp())
        stg.write.jdbc(db_url, "silver.listing_stg", mode="overwrite", properties=db_properties)
        run_sql(upsert_listing_sql(stg.columns))
        print(f"Upserted {n_new} listings")
else:
    write(listing, "silver.listing")
df.unpersist()
spark.stop()
print("✅ Done star schema")