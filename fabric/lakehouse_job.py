"""Batch medallion pipeline for a Fabric Lakehouse Spark job definition."""

from __future__ import annotations

import os
from typing import Iterable, TypedDict

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


RAW_DIR = os.getenv("FABRIC_RAW_DIR", "Files/raw").rstrip("/")
TABLE_FORMAT = os.getenv("FABRIC_TABLE_FORMAT", "delta")


class SourceSpec(TypedDict):
    table: str
    file: str
    required: tuple[str, ...]


SOURCE_FILES: tuple[SourceSpec, ...] = (
    {
        "table": "bronze_raw_propertyfinder",
        "file": "propertyfinder.csv",
        "required": ("listing_id", "price_egp", "offering_type"),
    },
    {
        "table": "bronze_raw_listings",
        "file": "listings.csv",
        "required": ("listing_id", "price_egp", "offering_type"),
    },
    {
        "table": "bronze_raw_egypt_real_estate_listings",
        "file": "egypt_real_estate_listings.csv",
        "required": ("url", "price", "size"),
    },
    {
        "table": "bronze_raw_usd_egp_monthly",
        "file": "usd_egp_monthly_2021_2026.csv",
        "required": ("year_month", "usd_egp"),
    },
    {
        "table": "bronze_raw_egypt_inflation_monthly",
        "file": "egypt_inflation_monthly_2021_2026.csv",
        "required": ("year_month", "urban_annual_pct"),
    },
    {
        "table": "bronze_raw_egypt_locations",
        "file": "egypt_locations.csv",
        "required": ("city_id", "city_en"),
    },
)

LISTING_REQUIRED_COLUMNS = (
    "listing_id",
    "price_egp",
    "offering_type",
    "category",
    "property_type",
    "city",
    "town",
    "district",
    "subdistrict",
    "scraped_at",
    "listed_date",
)


def _write_table(df: DataFrame, table_name: str) -> None:
    (
        df.write.format(TABLE_FORMAT)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )


def _read_csv(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("encoding", "UTF-8")
        .option("mode", "FAILFAST")
        .option("escape", '"')
        .csv(path)
    )


def _validate_columns(
    df: DataFrame, required: Iterable[str], source_name: str
) -> None:
    actual = set(df.columns)
    missing = sorted(set(required) - actual)
    if missing:
        raise ValueError(f"{source_name} is missing required columns: {missing}")


def _clean_strings(df: DataFrame) -> DataFrame:
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            name = field.name
            trimmed = F.trim(F.col(name))
            df = df.withColumn(
                name,
                F.when(trimmed == "", F.lit(None)).otherwise(trimmed),
            )
    return df


def _cast_numeric(df: DataFrame, name: str, data_type: str) -> DataFrame:
    if name not in df.columns:
        return df
    raw = F.trim(F.col(name).cast("string"))
    cleaned = F.regexp_replace(raw, r"[^0-9.\-]", "")
    return df.withColumn(
        name,
        F.when((cleaned == "") | cleaned.isNull(), F.lit(None))
        .otherwise(cleaned.cast(data_type)),
    )


def _cast_boolean(df: DataFrame, name: str) -> DataFrame:
    if name not in df.columns:
        return df
    value = F.lower(F.trim(F.col(name).cast("string")))
    return df.withColumn(
        name,
        F.when(value.isin("true", "1", "yes", "y", "t"), F.lit(True))
        .when(value.isin("false", "0", "no", "n", "f"), F.lit(False))
        .otherwise(F.lit(None).cast("boolean")),
    )


def _latest_per_key(df: DataFrame, key: str) -> DataFrame:
    order: list[Column] = []
    if "scraped_at" in df.columns:
        order.append(F.col("scraped_at").desc_nulls_last())
    if "_loaded_at" in df.columns:
        order.append(F.col("_loaded_at").desc_nulls_last())
    if "_source_file" in df.columns:
        order.append(F.col("_source_file").asc_nulls_last())
    order.append(
        F.sha2(
            F.to_json(
                F.struct(*[F.col(name) for name in df.columns]),
                {"ignoreNullFields": "false"},
            ),
            256,
        ).asc()
    )
    window = Window.partitionBy(key).orderBy(*order)
    return (
        df.withColumn("_dedupe_rank", F.row_number().over(window))
        .filter(F.col("_dedupe_rank") == 1)
        .drop("_dedupe_rank")
    )


def _prepare_bronze_source(
    spark: SparkSession, raw_dir: str, source: SourceSpec
) -> tuple[DataFrame, str, int]:
    file_name = str(source["file"])
    table_name = str(source["table"])
    input_path = f"{raw_dir}/{file_name}"
    df = _read_csv(spark, input_path)

    renamed = [name.strip().lstrip("\ufeff") for name in df.columns]
    if len(renamed) != len(set(renamed)):
        raise ValueError(f"{file_name} has duplicate column names after trimming")
    df = df.toDF(*renamed)

    _validate_columns(df, source["required"], file_name)
    df = (
        df.withColumn("_source_file", F.lit(file_name))
        .withColumn("_loaded_at", F.current_timestamp())
    )
    row_count = df.count()
    if row_count == 0:
        raise ValueError(f"{file_name} contains no usable records")

    return df, table_name, row_count


def load_bronze(spark: SparkSession, raw_dir: str = RAW_DIR) -> None:
    prepared_sources = [
        _prepare_bronze_source(spark, raw_dir, source)
        for source in SOURCE_FILES
    ]
    for df, table_name, row_count in prepared_sources:
        _write_table(df, table_name)
        print(f"Bronze {table_name}: {row_count:,} rows")

def _clean_monthly_tables(spark: SparkSession) -> None:
    fx = _clean_strings(spark.table("bronze_raw_usd_egp_monthly"))
    fx = _cast_numeric(fx, "usd_egp", "double")
    fx = (
        fx.filter(F.col("year_month").rlike(r"^\d{4}-\d{2}$"))
        .filter(F.col("usd_egp").isNotNull() & (F.col("usd_egp") > 0))
    )
    fx = _latest_per_key(fx, "year_month")
    _write_table(fx, "silver_usd_egp_monthly")

    inflation = _clean_strings(
        spark.table("bronze_raw_egypt_inflation_monthly")
    )
    for name in (
        "urban_annual_pct",
        "urban_mom_pct",
        "national_annual_pct",
        "core_annual_pct",
    ):
        inflation = _cast_numeric(inflation, name, "double")
    inflation = inflation.filter(
        F.col("year_month").rlike(r"^\d{4}-\d{2}$")
    )
    inflation = _latest_per_key(inflation, "year_month")
    _write_table(inflation, "silver_egypt_inflation_monthly")


def _clean_locations(spark: SparkSession) -> None:
    locations = _clean_strings(spark.table("bronze_raw_egypt_locations"))
    for name in ("city_id", "governorate_id"):
        locations = _cast_numeric(locations, name, "long")
    if "city_en" in locations.columns:
        locations = locations.withColumn(
            "city_en", F.initcap(F.col("city_en"))
        )
    if "governorate_en" in locations.columns:
        locations = locations.withColumn(
            "governorate_en", F.initcap(F.col("governorate_en"))
        )
    if "governorate_code" in locations.columns:
        locations = locations.withColumn(
            "governorate_code", F.upper(F.col("governorate_code"))
        )
    locations = locations.filter(F.col("city_id").isNotNull())
    locations = _latest_per_key(locations, "city_id")
    _write_table(locations, "silver_egypt_locations")


def _clean_egypt_real_estate(spark: SparkSession) -> None:
    listings = _clean_strings(
        spark.table("bronze_raw_egypt_real_estate_listings")
    )
    listings = _cast_numeric(listings, "price", "double")
    listings = _cast_numeric(listings, "size", "double")
    listings = _cast_numeric(listings, "bedrooms", "int")
    listings = _cast_numeric(listings, "bathrooms", "int")
    if "down_payment" in listings.columns:
        listings = _cast_numeric(listings, "down_payment", "double")
        listings = listings.withColumnRenamed(
            "down_payment", "down_payment_egp"
        )
    if "available_from" in listings.columns:
        listings = listings.withColumn(
            "available_from_date",
            F.coalesce(
                F.to_date("available_from", "d MMM yyyy"),
                F.to_date("available_from"),
            ),
        )
        listings = listings.withColumn(
            "listing_year_month",
            F.date_format("available_from_date", "yyyy-MM"),
        )
    listings = listings.filter(F.col("price").isNotNull() & (F.col("price") > 0))
    listings = listings.filter(
        F.col("size").isNull() | (F.col("size") > 0)
    )
    listings = listings.filter(F.col("url").isNotNull())
    listings = _latest_per_key(listings, "url")
    _write_table(listings, "silver_egypt_real_estate_listings")


def _normalize_listing_sources(spark: SparkSession) -> DataFrame:
    propertyfinder = spark.table("bronze_raw_propertyfinder")
    listings_file = spark.table("bronze_raw_listings")
    frames = []
    for frame, source_name in (
        (propertyfinder, "propertyfinder"),
        (listings_file, "listings_file"),
    ):
        if "completion_stats" in frame.columns:
            if "completion_status" in frame.columns:
                frame = frame.withColumn(
                    "completion_status",
                    F.coalesce(
                        F.col("completion_status"),
                        F.col("completion_stats"),
                    ),
                ).drop("completion_stats")
            else:
                frame = frame.withColumnRenamed(
                    "completion_stats", "completion_status"
                )
        frame = frame.withColumn("_source_name", F.lit(source_name))
        frames.append(frame)

    df = frames[0].unionByName(frames[1], allowMissingColumns=True)
    _validate_columns(df, LISTING_REQUIRED_COLUMNS, "combined listing inputs")
    df = _clean_strings(df)

    for name in ("internal_id", "agent_id", "broker_id"):
        if name in df.columns:
            df = df.withColumn(
                name,
                F.regexp_replace(F.col(name).cast("string"), r"\.0$", ""),
            )
    for name in ("price_egp", "area_value", "lat", "lon"):
        df = _cast_numeric(df, name, "double")
    for name in ("bedrooms", "bathrooms", "images_count"):
        df = _cast_numeric(df, name, "int")
    for name in (
        "is_premium",
        "is_verified",
        "is_featured",
        "is_new_construction",
        "is_direct_from_dev",
        "is_exclusive",
        "has_view_360",
        "agent_is_super",
    ):
        df = _cast_boolean(df, name)
    for name in ("price_currency", "price_period", "area_unit"):
        if name in df.columns:
            df = df.withColumn(name, F.lower(F.trim(F.col(name))))
    for name in ("listed_date", "scraped_at"):
        if name in df.columns:
            df = df.withColumn(name, F.to_timestamp(F.col(name)))

    normalized_offering = F.lower(F.trim(F.col("offering_type")))
    df = df.withColumn(
        "offering_type",
        F.when(
            normalized_offering.isin(
                "rs", "residential for sale", "buy", "sale"
            ),
            F.lit("sale"),
        )
        .when(
            normalized_offering.isin(
                "rr", "residential for rent", "rent", "rental"
            ),
            F.lit("rent"),
        )
        .otherwise(normalized_offering),
    )
    df = df.withColumn(
        "price_currency",
        F.when(
            F.col("price_currency").isNull()
            & F.col("price_egp").isNotNull(),
            F.lit("egp"),
        ).otherwise(F.col("price_currency")),
    )
    event_time = F.coalesce(
        F.col("listed_date"),
        F.col("scraped_at"),
        F.col("_loaded_at"),
    )
    df = df.withColumn(
        "year_month", F.date_format(event_time, "yyyy-MM")
    )
    df = df.filter(
        F.col("listing_id").isNotNull()
        & F.col("price_egp").isNotNull()
        & (F.col("price_egp") > 0)
    )
    df = df.filter(
        F.col("area_value").isNull() | (F.col("area_value") > 0)
    )

    dedupe_order = [
        F.col("scraped_at").desc_nulls_last(),
        F.col("_loaded_at").desc_nulls_last(),
        F.col("_source_name").asc(),
        F.col("title").asc_nulls_last()
        if "title" in df.columns
        else F.col("listing_id").asc(),
        F.sha2(
            F.to_json(
                F.struct(*[F.col(name) for name in df.columns]),
                {"ignoreNullFields": "false"},
            ),
            256,
        ).asc(),
    ]
    window = Window.partitionBy("listing_id").orderBy(*dedupe_order)
    df = (
        df.withColumn("_dedupe_rank", F.row_number().over(window))
        .filter(F.col("_dedupe_rank") == 1)
        .drop("_dedupe_rank")
    )

    def normalized(name: str) -> Column:
        return F.coalesce(
            F.lower(F.trim(F.col(name).cast("string"))),
            F.lit("~"),
        )

    df = df.withColumn(
        "location_id",
        F.md5(
            F.concat_ws(
                "|",
                normalized("city"),
                normalized("town"),
                normalized("district"),
                normalized("subdistrict"),
            )
        ),
    )
    df = df.withColumn(
        "property_id",
        F.md5(
            F.concat_ws(
                "|",
                normalized("category"),
                normalized("property_type"),
                normalized("offering_type"),
            )
        ),
    )
    return df.withColumn("_silver_processed_at", F.current_timestamp())


def _build_silver_star(spark: SparkSession, listings: DataFrame) -> None:
    location_columns = [
        name
        for name in (
            "location_id",
            "city",
            "town",
            "district",
            "subdistrict",
            "lat",
            "lon",
            "scraped_at",
            "_loaded_at",
            "_source_file",
        )
        if name in listings.columns
    ]
    property_columns = [
        name
        for name in (
            "property_id",
            "category",
            "property_type",
            "offering_type",
            "scraped_at",
            "_loaded_at",
            "_source_file",
        )
        if name in listings.columns
    ]

    location = _latest_per_key(
        listings.select(*location_columns), "location_id"
    ).drop("scraped_at", "_loaded_at", "_source_file")
    property_df = _latest_per_key(
        listings.select(*property_columns), "property_id"
    ).drop("scraped_at", "_loaded_at", "_source_file")

    agent_columns = [
        name
        for name in (
            "agent_id",
            "agent_name",
            "agent_email",
            "agent_is_super",
            "agent_languages",
            "broker_id",
            "scraped_at",
            "_loaded_at",
            "_source_file",
        )
        if name in listings.columns
    ]
    agent = listings.filter(F.col("agent_id").isNotNull())
    agent = _latest_per_key(agent.select(*agent_columns), "agent_id")
    agent = agent.drop("scraped_at", "_loaded_at", "_source_file")

    broker_columns = [
        name
        for name in (
            "broker_id",
            "broker_name",
            "broker_email",
            "broker_phone",
            "scraped_at",
            "_loaded_at",
            "_source_file",
        )
        if name in listings.columns
    ]
    broker = listings.filter(F.col("broker_id").isNotNull())
    broker = _latest_per_key(broker.select(*broker_columns), "broker_id")
    broker = broker.drop("scraped_at", "_loaded_at", "_source_file")

    amenity = listings.select(
        "listing_id",
        F.explode(
            F.split(F.coalesce(F.col("amenities"), F.lit("")), r"\s*\|\s*|\s*,\s*")
        ).alias("amenity"),
    )
    amenity = (
        amenity.withColumn("amenity", F.lower(F.trim(F.col("amenity"))))
        .filter(F.col("amenity") != "")
        .dropDuplicates(["listing_id", "amenity"])
    )

    _write_table(location, "silver_location")
    _write_table(property_df, "silver_property")
    _write_table(agent, "silver_agent")
    _write_table(broker, "silver_broker")
    _write_table(amenity, "silver_listing_amenity")

    listing_columns = [
        name
        for name in (
            "listing_id",
            "location_id",
            "property_id",
            "agent_id",
            "broker_id",
            "year_month",
            "listed_date",
            "scraped_at",
            "bedrooms",
            "bathrooms",
            "area_value",
            "price_egp",
            "price_period",
            "offering_type",
            "source_name",
            "_source_name",
            "_source_file",
            "_loaded_at",
            "_silver_processed_at",
        )
        if name in listings.columns
    ]
    _write_table(listings.select(*listing_columns), "silver_listing")
    _write_table(listings, "silver_listings")


def build_silver(spark: SparkSession) -> None:
    _clean_monthly_tables(spark)
    _clean_locations(spark)
    _clean_egypt_real_estate(spark)
    listings = _normalize_listing_sources(spark)
    if listings.limit(1).count() == 0:
        raise ValueError("No valid listings remain after Silver cleaning")
    _build_silver_star(spark, listings)


def _assert_unique(df: DataFrame, key: str, table_name: str) -> None:
    if df.filter(F.col(key).isNull()).limit(1).count():
        raise ValueError(f"{table_name}.{key} contains null values")
    if (
        df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    ):
        raise ValueError(f"{table_name}.{key} contains duplicates")


def build_gold(spark: SparkSession) -> None:
    location = spark.table("silver_location").select(
        "location_id", "city", "town", "district", "subdistrict", "lat", "lon"
    )
    property_df = spark.table("silver_property").select(
        "property_id", "category", "property_type", "offering_type"
    )
    agent = spark.table("silver_agent").select(
        "agent_id", "agent_name", "broker_id"
    )
    broker = spark.table("silver_broker").select("broker_id", "broker_name")

    listings = spark.table("silver_listing")
    fx = spark.table("silver_usd_egp_monthly").select(
        "year_month", "usd_egp"
    )
    inflation = spark.table("silver_egypt_inflation_monthly").select(
        "year_month",
        "urban_annual_pct",
        "urban_mom_pct",
        "national_annual_pct",
        "core_annual_pct",
    )

    dim_location = location.dropDuplicates(["location_id"])
    dim_property = property_df.dropDuplicates(["property_id"])
    dim_agent = agent.dropDuplicates(["agent_id"])
    dim_broker = broker.dropDuplicates(["broker_id"])

    months = (
        listings.select("year_month")
        .unionByName(fx.select("year_month"))
        .unionByName(inflation.select("year_month"))
        .filter(F.col("year_month").rlike(r"^\d{4}-\d{2}$"))
        .dropDuplicates(["year_month"])
        .withColumn(
            "month_start",
            F.to_date(F.concat(F.col("year_month"), F.lit("-01"))),
        )
    )
    dim_month = months.select(
        "year_month",
        "month_start",
        F.year("month_start").alias("year"),
        F.month("month_start").alias("month"),
        F.quarter("month_start").alias("quarter"),
    )

    fact = (
        listings.alias("li")
        .join(
            fx.alias("fx"),
            F.col("li.year_month") == F.col("fx.year_month"),
            "left",
        )
        .join(
            inflation.alias("inf"),
            F.col("li.year_month") == F.col("inf.year_month"),
            "left",
        )
    )
    fact = fact.withColumn(
        "offering_type",
        F.when(F.col("li.offering_type").isin("sale", "rent"), F.col("li.offering_type"))
        .otherwise(F.lit(None).cast("string")),
    )
    fact = fact.withColumn(
        "price_usd",
        F.when(
            F.col("fx.usd_egp").isNotNull() & (F.col("fx.usd_egp") > 0),
            F.col("li.price_egp") / F.col("fx.usd_egp"),
        ),
    )
    fact = fact.withColumn(
        "sale_price_per_sqm_egp",
        F.when(
            (F.col("offering_type") == "sale")
            & F.col("li.area_value").isNotNull()
            & (F.col("li.area_value") > 0),
            F.col("li.price_egp") / F.col("li.area_value"),
        ),
    )
    fact = fact.withColumn(
        "monthly_rent_per_sqm_egp",
        F.when(
            (F.col("offering_type") == "rent")
            & (F.col("li.price_period") == "monthly")
            & F.col("li.area_value").isNotNull()
            & (F.col("li.area_value") > 0),
            F.col("li.price_egp") / F.col("li.area_value"),
        ),
    )
    gold_fact = fact.select(
        "li.listing_id",
        "li.location_id",
        "li.property_id",
        "li.agent_id",
        "li.broker_id",
        "li.year_month",
        "li.listed_date",
        "li.bedrooms",
        "li.bathrooms",
        "li.area_value",
        "li.price_egp",
        "li.price_period",
        "offering_type",
        "price_usd",
        "sale_price_per_sqm_egp",
        "monthly_rent_per_sqm_egp",
        "fx.usd_egp",
        "inf.urban_annual_pct",
        "inf.urban_mom_pct",
        "inf.national_annual_pct",
        "inf.core_annual_pct",
    )

    _assert_unique(gold_fact, "listing_id", "gold_fact_listing")
    for key, dimension in (
        ("location_id", dim_location),
        ("property_id", dim_property),
        ("agent_id", dim_agent),
        ("broker_id", dim_broker),
    ):
        required_fact_rows = gold_fact.filter(F.col(key).isNotNull())
        missing = required_fact_rows.join(
            dimension.select(key), key, "left_anti"
        ).limit(1)
        if missing.count():
            raise ValueError(f"gold_fact_listing has invalid {key} references")

    _write_table(dim_location, "gold_dim_location")
    _write_table(dim_property, "gold_dim_property")
    _write_table(dim_agent, "gold_dim_agent")
    _write_table(dim_broker, "gold_dim_broker")
    _write_table(dim_month, "gold_dim_month")
    _write_table(gold_fact, "gold_fact_listing")
    _write_table(spark.table("silver_listing_amenity"), "gold_listing_amenity")


def run_pipeline(spark: SparkSession, raw_dir: str = RAW_DIR) -> None:
    load_bronze(spark, raw_dir)
    build_silver(spark)
    build_gold(spark)
    for table_name in (
        "bronze_raw_propertyfinder",
        "bronze_raw_listings",
        "silver_listing",
        "gold_fact_listing",
    ):
        print(f"{table_name}: {spark.table(table_name).count():,} rows")


def main() -> None:
    spark = SparkSession.builder.appName(
        "EgyptRealEstateFabricLakehouseBatch"
    ).getOrCreate()
    try:
        run_pipeline(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
