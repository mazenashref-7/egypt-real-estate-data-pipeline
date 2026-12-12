"""SQL used by the incremental load, kept apart so tests can run it on PostgreSQL."""


def bronze_rows_after(bronze_table, last_ts):
    """Derived table with the Bronze rows newer than the Silver watermark."""
    if not last_ts:
        return bronze_table
    return f"(SELECT * FROM {bronze_table} WHERE \"_ingested_at\" > '{last_ts}') src"


def watermark_sql(silver_table):
    """The watermark is the latest _ingested_at already stored in Silver."""
    return f'(SELECT MAX("_ingested_at")::text AS v FROM {silver_table}) q'


NEW_LISTING_IDS_SQL = """(
            SELECT DISTINCT listing_id FROM silver.listings_stream
            WHERE "_ingested_at" > (
                SELECT COALESCE(MAX("_ingested_at"), '-infinity'::timestamp)
                FROM silver.listing
            )
        ) n"""


def upsert_listing_sql(columns):
    """Replace the staged listings in silver.listing (delete, then insert)."""
    cols = ", ".join(f'"{c}"' for c in columns)
    return (
        "DELETE FROM silver.listing WHERE listing_id IN "
        "(SELECT listing_id FROM silver.listing_stg); "
        f"INSERT INTO silver.listing ({cols}) SELECT {cols} FROM silver.listing_stg"
    )
