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
2. Run:

```bash
./run_pipeline.sh docker
```

3. Access services:
   - Spark UI: `http://localhost:8080`
   - Airflow UI: `http://localhost:8081` (`admin/admin`)
   - PostgreSQL: `localhost:5432` (`pipeline/pipeline123`)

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

## Resume Summary

- Processes 10,000+ synthetic events per run/day scenario.
- Implements Bronze-Silver-Gold lakehouse-style layering.
- Produces warehouse-ready fact/dimension tables for analytics.

