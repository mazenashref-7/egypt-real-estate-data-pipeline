"""
Incremental USD/EGP extract from Yahoo Finance (EGP=X).
Fetches the previous and current month, averages the daily closes per month,
and upserts the result into bronze.raw_usd_egp_monthly.
The full history (2021 onward) comes from the initial batch load (CSV).
"""
import os
from datetime import date, timedelta

import pandas as pd
import psycopg2
import yfinance as yf

TICKER = "EGP=X"
TABLE = "bronze.raw_usd_egp_monthly"


def connect():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "realestate"),
        user=os.getenv("PG_USER", "postgres"),
        password=os.environ["PG_PASSWORD"],
    )


def fetch_monthly_avg(start, end):
    daily = yf.download(
        TICKER, start=start, end=end, interval="1d",
        auto_adjust=False, progress=False,
    )
    close = daily["Close"]
    if isinstance(close, pd.DataFrame):
        close = close.iloc[:, 0]
    close = close.dropna()
    close = close[close > 0]
    monthly = close.groupby(close.index.to_period("M")).mean().round(4)
    return {str(period): float(value) for period, value in monthly.items()}


def main():
    today = date.today()
    start = (today.replace(day=1) - timedelta(days=1)).replace(day=1)
    end = today + timedelta(days=1)

    rates = fetch_monthly_avg(start.isoformat(), end.isoformat())
    if not rates:
        raise RuntimeError(f"No USD/EGP data returned for {start} -> {today}")

    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            f"DELETE FROM {TABLE} WHERE year_month = ANY(%s)",
            (list(rates.keys()),),
        )
        cur.executemany(
            f"INSERT INTO {TABLE} (year_month, usd_egp) VALUES (%s, %s)",
            list(rates.items()),
        )

    for ym, value in sorted(rates.items()):
        print(f"Upserted {ym}: {value}")
    print(f"✅ Done {TABLE}: {len(rates)} month(s)")


if __name__ == "__main__":
    main()