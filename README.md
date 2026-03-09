# Event-Driven Analytics Data Pipeline

End-to-end data engineering project that ingests synthetic e-commerce events from Kafka, processes them with Spark through Bronze/Silver/Gold layers, orchestrates with Airflow, and loads analytics-ready data into PostgreSQL.

## Tech Stack

- Kafka + Zookeeper
- Apache Spark
- Apache Airflow
- PostgreSQL
- Python
- SQL
- Docker Compose

## Architecture

1. `scripts/event_producer.py` publishes events to Kafka topic `raw_events`.
2. `scripts/kafka_consumer_bronze.py` consumes Kafka events into Bronze JSONL files.
3. `spark/bronze_to_silver.py` validates/deduplicates/cleans into Silver Parquet.
4. `spark/silver_to_gold.py` builds Gold fact and dimension datasets.
5. `scripts/load_to_postgres.py` loads warehouse tables in `analytics` schema.
6. `sql/analytics_queries.sql` provides business insight queries.
7. `airflow/dags/analytics_pipeline_dag.py` defines scheduled orchestration.

## Project Structure

```text
.
├── airflow/
├── scripts/
├── spark/
├── sql/
├── data/                 # generated at runtime (ignored in git)
├── docker-compose.yml
├── run_pipeline.sh
└── requirements.txt
```

## Quick Start (Docker)

1. Install Docker + Docker Compose.
2. Create local runtime config:

```bash
cp .env.example .env
```

3. Generate a Fernet key and set it in `.env`:

```bash
openssl rand -base64 32
```

4. Ensure these required values are set in `.env`:
- `PG_PASSWORD`
- `AIRFLOW_ADMIN_PASSWORD`
- `AIRFLOW__CORE__FERNET_KEY`

5. Run:

```bash
./run_pipeline.sh docker
```

6. Access services:
   - Airflow UI: `http://localhost:8081` (`AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD` from `.env`)
   - Streamlit Dashboard: `http://localhost:8501`
   - PostgreSQL: `localhost:5432` (`PG_USER` / `PG_PASSWORD` from `.env`)

## Local Setup (Optional)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
./run_pipeline.sh local
```

## Business Insights Notebook

After pipeline data is loaded into PostgreSQL:

```bash
jupyter notebook notebooks/business_insights_dashboard.ipynb
```

## Streamlit Dashboard

A simple UI is available at `dashboard/app.py`.

```bash
streamlit run dashboard/app.py
```

By default, it connects to:
- `PG_HOST=localhost`
- `PG_PORT=5432`
- `PG_DB=airflow`
- `PG_USER=pipeline`
- `PG_PASSWORD` from your shell or `.env`

### Run Dashboard in Docker

```bash
docker compose up -d dashboard
```

Open: `http://localhost:8501`

## Notes

- First Docker run may take several minutes while images build and dependencies install.
- Spark jobs run in local mode inside containers, so startup and transformation steps can appear slow on first execution.

## Security and Git Push Hygiene

- Never commit `.env` or other secret-bearing env files (`.env.*` is ignored, except `.env.example`).
- Keep credentials in environment variables only; avoid hardcoding passwords or keys in source files.
- Before each push, run:

```bash
git status --short
git diff --cached
```

- Optional local secret scan before push:

```bash
rg -n "(?i)(password|secret|api[_-]?key|token)" .
```

## Resume Summary

- Processes 10,000+ synthetic events per run/day scenario.
- Implements Bronze-Silver-Gold lakehouse-style layering.
- Produces warehouse-ready fact/dimension tables for analytics.
