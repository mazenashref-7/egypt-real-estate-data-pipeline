import os
import sys

import psycopg2

VALID_CITIES = (
    "Cairo", "Giza", "Alexandria", "Qalyubia", "Sharqia", "Dakahlia",
    "Damietta", "Suez", "Red Sea", "South Sinai", "Matruh",
)
MAX_RENT_SQM = 5000

# (name, SQL that counts the bad rows, params, level)
CHECKS = [
    ("price_period matches offering_type",
     "SELECT COUNT(*) FROM gold.fact_listing "
     "WHERE (offering_type = 'rent' AND price_period IS DISTINCT FROM 'monthly') "
     "OR (offering_type = 'sale' AND price_period IS DISTINCT FROM 'one_time')",
     (), "FAIL"),
    ("sale price between 50k and 5bn EGP",
     "SELECT COUNT(*) FROM gold.fact_listing "
     "WHERE offering_type = 'sale' AND (price_egp < 50000 OR price_egp > 5000000000)",
     (), "FAIL"),
    ("monthly rent at least 500 EGP",
     "SELECT COUNT(*) FROM gold.fact_listing "
     "WHERE offering_type = 'rent' AND price_period = 'monthly' AND price_egp < 500",
     (), "FAIL"),
    ("area is NULL or between 21 and 1,000,000",
     "SELECT COUNT(*) FROM gold.fact_listing "
     "WHERE area_value IS NOT NULL AND (area_value <= 20 OR area_value > 1000000)",
     (), "FAIL"),
    ("sale price per sqm between 100 and 10M",
     "SELECT COUNT(*) FROM gold.fact_listing "
     "WHERE sale_price_per_sqm_egp IS NOT NULL "
     "AND (sale_price_per_sqm_egp < 100 OR sale_price_per_sqm_egp > 10000000)",
     (), "FAIL"),
    ("monthly rent per sqm under the cap",
     "SELECT COUNT(*) FROM gold.fact_listing WHERE monthly_rent_per_sqm_egp > %s",
     (MAX_RENT_SQM,), "FAIL"),
    ("no re-posted duplicates",
     "SELECT COUNT(*) FROM (SELECT 1 FROM gold.fact_listing "
     "WHERE listed_date IS NOT NULL AND to_char(listed_date, 'HH24:MI:SS') <> '00:00:00' "
     "GROUP BY location_id, property_id, listed_date, bedrooms, bathrooms, "
     "area_value, price_egp, price_period HAVING COUNT(*) > 1) d",
     (), "FAIL"),
    ("city names are known",
     "SELECT COUNT(*) FROM gold.dim_location WHERE city NOT IN %s",
     (VALID_CITIES,), "WARN"),
]

# (name, SQL returning a null rate, max allowed rate)
RATE_CHECKS = [
    ("bedrooms NULL rate",
     "SELECT AVG((bedrooms IS NULL)::int) FROM gold.fact_listing", 0.05),
    ("bathrooms NULL rate",
     "SELECT AVG((bathrooms IS NULL)::int) FROM gold.fact_listing", 0.01),
    ("district NULL rate",
     "SELECT AVG((district IS NULL)::int) FROM gold.dim_location", 0.02),
]


def main():
    conn = psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "realestate"),
        user=os.getenv("PG_USER", "postgres"),
        password=os.environ["PG_PASSWORD"],
    )
    failed = False
    with conn, conn.cursor() as cur:
        for name, sql, params, level in CHECKS:
            cur.execute(sql, params)
            bad = cur.fetchone()[0]
            status = "PASS" if bad == 0 else level
            failed |= status == "FAIL"
            print(f"{status:<5} {bad:>7}  {name}")
        for name, sql, limit in RATE_CHECKS:
            cur.execute(sql)
            rate = float(cur.fetchone()[0] or 0)
            status = "PASS" if rate <= limit else "WARN"
            print(f"{status:<5} {rate:>7.2%}  {name} (limit {limit:.0%})")
    conn.close()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()