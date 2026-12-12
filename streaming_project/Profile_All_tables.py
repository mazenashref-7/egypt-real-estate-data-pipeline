import os
from contextlib import redirect_stdout

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructField, StructType, StringType, LongType


FABRIC_TABLES = (
    "bronze_raw_propertyfinder",
    "bronze_raw_listings",
    "bronze_raw_egypt_real_estate_listings",
    "bronze_raw_usd_egp_monthly",
    "bronze_raw_egypt_inflation_monthly",
    "bronze_raw_egypt_locations",
    "silver_listings",
    "silver_listing",
    "silver_location",
    "silver_property",
    "silver_agent",
    "silver_broker",
    "silver_listing_amenity",
    "silver_egypt_locations",
    "silver_egypt_real_estate_listings",
    "silver_egypt_inflation_monthly",
    "silver_usd_egp_monthly",
    "gold_fact_listing",
    "gold_dim_location",
    "gold_dim_property",
    "gold_dim_agent",
    "gold_dim_broker",
    "gold_dim_month",
    "gold_listing_amenity",
)

FABRIC_KEYS = {
    "bronze_raw_propertyfinder": "listing_id",
    "bronze_raw_listings": "listing_id",
    "bronze_raw_egypt_real_estate_listings": "url",
    "bronze_raw_usd_egp_monthly": "year_month",
    "bronze_raw_egypt_inflation_monthly": "year_month",
    "bronze_raw_egypt_locations": "city_id",
    "silver_listing": "listing_id",
    "silver_location": "location_id",
    "silver_property": "property_id",
    "silver_agent": "agent_id",
    "silver_broker": "broker_id",
    "silver_usd_egp_monthly": "year_month",
    "gold_fact_listing": "listing_id",
    "gold_dim_location": "location_id",
    "gold_dim_property": "property_id",
    "gold_dim_agent": "agent_id",
    "gold_dim_broker": "broker_id",
    "gold_dim_month": "year_month",
}

STREAM_TABLES = ("bronze.raw_listings_stream", "bronze.stg_listings")
STREAM_ENABLED = os.getenv("STREAM_ENABLED", "true").lower() not in ("0", "false", "no")
POSTGRES_TABLES = tuple(
    t
    for t in (
        "bronze.raw_egypt_inflation_monthly_2021_2026",
        "bronze.raw_egypt_locations",
        "bronze.raw_egypt_real_estate_listings",
        "bronze.raw_listings_stream",
        "bronze.raw_propertyfinder",
        "bronze.raw_usd_egp_monthly",
        "bronze.stg_listings",
    )
    if STREAM_ENABLED or t not in STREAM_TABLES
)


def _spark_session(mode):
    builder = SparkSession.builder.appName("ComprehensiveDataProfiling")
    if mode == "postgres":
        builder = builder.config(
            "spark.jars.packages", "org.postgresql:postgresql:42.7.3"
        )
    return builder.getOrCreate()


def _profile_fabric(spark):
    records = []
    for table_name in FABRIC_TABLES:
        df = spark.table(table_name)
        total_rows = df.count()
        records.append(
            {
                "table_name": table_name,
                "metric": "row_count",
                "column_name": None,
                "metric_value": total_rows,
            }
        )
        records.append(
            {
                "table_name": table_name,
                "metric": "column_count",
                "column_name": None,
                "metric_value": len(df.columns),
            }
        )

        null_expressions = []
        for index, (column_name, data_type) in enumerate(df.dtypes):
            column = F.col(column_name)
            missing = column.isNull()
            if data_type in ("double", "float"):
                missing = missing | F.isnan(column)
            null_expressions.append(
                F.sum(F.when(missing, 1).otherwise(0)).alias(f"null_{index}")
            )
        if null_expressions:
            null_counts = df.agg(*null_expressions).first()
            for index, (column_name, _) in enumerate(df.dtypes):
                records.append(
                    {
                        "table_name": table_name,
                        "metric": "missing_count",
                        "column_name": column_name,
                        "metric_value": int(null_counts[index] or 0),
                    }
                )

        key = FABRIC_KEYS.get(table_name)
        if key:
            duplicate_rows = (
                df.groupBy(key)
                .count()
                .filter(F.col("count") > 1)
                .agg(F.sum(F.col("count") - 1))
                .first()[0]
            )
            records.append(
                {
                    "table_name": table_name,
                    "metric": "duplicate_key_rows",
                    "column_name": key,
                    "metric_value": int(duplicate_rows or 0),
                }
            )

    schema = StructType(
        [
            StructField("table_name", StringType(), False),
            StructField("metric", StringType(), False),
            StructField("column_name", StringType(), True),
            StructField("metric_value", LongType(), False),
        ]
    )
    profile = spark.createDataFrame(records, schema)
    (
        profile.write.format(os.getenv("FABRIC_TABLE_FORMAT", "delta"))
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("gold_table_profile")
    )
    print(f"Saved {len(records):,} profile metrics to gold_table_profile")


def _profile_postgres(spark):
    from silver_cleaners._common import postgres_connection

    db_url, db_properties = postgres_connection()
    report_file = os.getenv(
        "PROFILE_REPORT_FILE", "/app/logs/profiling_report.txt"
    )
    os.makedirs(os.path.dirname(report_file) or ".", exist_ok=True)
    with open(report_file, "w", encoding="utf-8") as report:
        with redirect_stdout(report):
            for table_name in POSTGRES_TABLES:
                print(f"\n{'=' * 60}")
                print(f"Comprehensive Profiling for Table: {table_name}")
                print(f"{'=' * 60}")

                df = spark.read.jdbc(
                    url=db_url, table=table_name, properties=db_properties
                )
                total_rows = df.count()
                distinct_rows = df.dropDuplicates().count()
                duplicate_rows = total_rows - distinct_rows
                duplicate_pct = (
                    (duplicate_rows / total_rows) * 100 if total_rows else 0
                )
                print(f"Total Rows: {total_rows}")
                print(f"Total Columns: {len(df.columns)}")
                print(
                    f"Duplicate Rows: {duplicate_rows} "
                    f"({duplicate_pct:.2f}% of data)"
                )
                print("\n--- Schema ---")
                df.printSchema()

                missing_expressions = []
                for column_name, data_type in df.dtypes:
                    column = F.col(column_name)
                    missing = column.isNull()
                    if data_type in ("double", "float"):
                        missing = missing | F.isnan(column)
                    missing_expressions.append(
                        F.sum(F.when(missing, 1).otherwise(0)).alias(
                            column_name
                        )
                    )
                print("\n--- Missing Values ---")
                df.select(missing_expressions).show(vertical=True)
                print("\n--- Distinct Values Count ---")
                df.select(
                    [
                        F.countDistinct(column).alias(column)
                        for column in df.columns
                    ]
                ).show(vertical=True)
                print("\n--- Summary Statistics ---")
                df.summary().show()
    print(f"Profiling report saved to {report_file}")


def main():
    mode = os.getenv("PROFILE_MODE", "fabric").lower()
    if mode not in ("fabric", "postgres"):
        raise ValueError("PROFILE_MODE must be 'fabric' or 'postgres'")

    spark = _spark_session(mode)
    try:
        if mode == "fabric":
            _profile_fabric(spark)
        else:
            _profile_postgres(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
