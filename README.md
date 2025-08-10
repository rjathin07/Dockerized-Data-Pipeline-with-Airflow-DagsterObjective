# Dockerized Stock Data Pipeline (Airflow + Postgres)

A production-ready template to fetch stock market data from **Alpha Vantage**, parse it, and **upsert** into **PostgreSQL** on a schedule using **Apache Airflow**.

## Features
- **Docker Compose** one-liner boot
- **Airflow DAG** with TaskFlow API and **dynamic task mapping** over symbols
- **Robust error handling** (retries, backoff, graceful skips, malformed-row tolerance)
- **Idempotent upserts** with `ON CONFLICT`
- **Env-var–driven secrets/config** (API key, DB creds, schedule, symbols)
- **Scalable**: LocalExecutor + chunked inserts

## Quick Start
1. **Clone & configure**
   ```bash
   cp .env.example .env
   # Edit .env to add your ALPHAVANTAGE_API_KEY and desired SYMBOLS