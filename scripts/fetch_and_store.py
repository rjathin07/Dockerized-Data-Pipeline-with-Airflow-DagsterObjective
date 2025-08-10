import os
import time
import logging
from typing import Dict
from datetime import datetime

import requests
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

API_KEY = os.getenv("ALPHAVANTAGE_API_KEY")
OUTPUT_SIZE = os.getenv("OUTPUT_SIZE", "compact").lower()  # 'compact' or 'full'

DB_HOST = os.getenv("TARGET_DB_HOST", "postgres")
DB_PORT = int(os.getenv("TARGET_DB_PORT", 5432))
DB_NAME = os.getenv("TARGET_DB_NAME", "stocks")
DB_USER = os.getenv("TARGET_DB_USER", "airflow")
DB_PASS = os.getenv("TARGET_DB_PASSWORD", "airflow")

CONN_STR = f"postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

ALPHA_URL = "https://www.alphavantage.co/query"

# ---------- DB Helpers ----------

def engine() -> Engine:
    return create_engine(CONN_STR, pool_pre_ping=True, pool_size=5, max_overflow=5)


def ensure_target_table() -> None:
    ddl = """
    CREATE TABLE IF NOT EXISTS public.stock_prices (
      symbol       TEXT        NOT NULL,
      ts           TIMESTAMP   NOT NULL,
      open         NUMERIC,
      high         NUMERIC,
      low          NUMERIC,
      close        NUMERIC,
      volume       BIGINT,
      source       TEXT        DEFAULT 'alpha_vantage',
      ingested_at  TIMESTAMP   DEFAULT NOW(),
      PRIMARY KEY (symbol, ts)
    );
    CREATE INDEX IF NOT EXISTS idx_stock_prices_symbol_ts ON public.stock_prices(symbol, ts DESC);
    """
    with engine().begin() as conn:
        conn.execute(text(ddl))


# ---------- API + Transform ----------

def fetch_alpha_vantage_daily(symbol: str, retries: int = 3, backoff: float = 1.5) -> Dict:
    if not API_KEY:
        raise RuntimeError("Missing ALPHAVANTAGE_API_KEY")
    params = {
        "function": "TIME_SERIES_DAILY_ADJUSTED",
        "symbol": symbol,
        "apikey": API_KEY,
        "datatype": "json",
        "outputsize": OUTPUT_SIZE,
    }
    attempt = 0
    while True:
        attempt += 1
        resp = requests.get(ALPHA_URL, params=params, timeout=30)
        if resp.status_code == 200:
            data = resp.json()
            if "Error Message" in data:
                raise RuntimeError(f"API Error for {symbol}: {data['Error Message']}")
            if "Note" in data:
                logging.warning("Alpha Vantage Note for %s: %s", symbol, data.get("Note"))
                if attempt <= retries:
                    time.sleep(backoff ** attempt)
                    continue
                else:
                    break
            return data
        else:
            if attempt >= retries:
                resp.raise_for_status()
            time.sleep(backoff ** attempt)


def parse_daily_payload(symbol: str, payload: Dict) -> pd.DataFrame:
    ts_key = next((k for k in payload.keys() if "Time Series" in k), None)
    if not ts_key:
        logging.warning("Unexpected payload keys: %s", list(payload.keys()))
        return pd.DataFrame()
    records = []
    for date_str, vals in payload[ts_key].items():
        try:
            records.append({
                "symbol": symbol,
                "ts": datetime.fromisoformat(date_str),
                "open": float(vals.get("1. open", "nan")),
                "high": float(vals.get("2. high", "nan")),
                "low": float(vals.get("3. low", "nan")),
                "close": float(vals.get("4. close", vals.get("5. adjusted close", "nan"))),
                "volume": int(vals.get("6. volume", 0)),
                "source": "alpha_vantage",
                "ingested_at": datetime.utcnow(),
            })
        except Exception as e:
            logging.warning("Skipping malformed row for %s %s: %s", symbol, date_str, e)
    df = pd.DataFrame.from_records(records)
    if not df.empty:
        df.sort_values("ts", inplace=True)
    return df


# ---------- Load (Upsert) ----------

def upsert_prices(df: pd.DataFrame) -> int:
    if df is None or df.empty:
        return 0
    rows = df.to_dict(orient="records")
    sql = text(
        """
        INSERT INTO public.stock_prices (
          symbol, ts, open, high, low, close, volume, source, ingested_at
        ) VALUES (
          :symbol, :ts, :open, :high, :low, :close, :volume, :source, :ingested_at
        )
        ON CONFLICT (symbol, ts) DO UPDATE SET
          open = EXCLUDED.open,
          high = EXCLUDED.high,
          low = EXCLUDED.low,
          close = EXCLUDED.close,
          volume = EXCLUDED.volume,
          source = EXCLUDED.source,
          ingested_at = NOW();
        """
    )
    count = 0
    with engine().begin() as conn:
        for chunk_start in range(0, len(rows), 500):
            chunk = rows[chunk_start: chunk_start + 500]
            conn.execute(sql, chunk)
            count += len(chunk)
    return count


# ---------- Orchestrated per-symbol runner ----------

def run_for_symbol(symbol: str) -> int:
    try:
        payload = fetch_alpha_vantage_daily(symbol)
        df = parse_daily_payload(symbol, payload)
        inserted = upsert_prices(df)
        return inserted
    except Exception as e:
        logging.exception("run_for_symbol failed for %s: %s", symbol, e)
        raise