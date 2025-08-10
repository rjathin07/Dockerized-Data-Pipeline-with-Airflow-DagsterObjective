import os
import logging
from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException

SCHEDULE_CRON = os.getenv("SCHEDULE_CRON", "0 * * * *")  # hourly by default
SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "AAPL,MSFT").split(",") if s.strip()]

DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

@dag(
    schedule=SCHEDULE_CRON,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["stocks", "alpha_vantage"],
)
def stock_prices_pipeline():
    """Fetch daily (or hourly) stock data and upsert into Postgres."""

    @task
    def ensure_table():
        from scripts.fetch_and_store import ensure_target_table
        ensure_target_table()
        return True

    @task
    def fetch_and_store(symbol: str):
        from scripts.fetch_and_store import run_for_symbol
        try:
            inserted = run_for_symbol(symbol)
            if inserted == 0:
                raise AirflowSkipException(f"No new rows for {symbol}")
            logging.info("Inserted/updated %s rows for %s", inserted, symbol)
            return {"symbol": symbol, "rows": inserted}
        except AirflowSkipException:
            raise
        except Exception as e:
            logging.exception("Failure processing %s: %s", symbol, e)
            raise

    _ = ensure_table()
    results = fetch_and_store.expand(symbol=SYMBOLS)

stock_prices_pipeline()