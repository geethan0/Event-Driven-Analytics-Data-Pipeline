#!/usr/bin/env bash
# ============================================================
# run_pipeline.sh - Execute the full pipeline end-to-end
# Usage: ./run_pipeline.sh [docker|local]
# ============================================================
set -euo pipefail

MODE="${1:-docker}"
PROCESS_DATE=$(date +%Y-%m-%d)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DATA_ROOT="${DATA_ROOT:-$SCRIPT_DIR/data}"

mkdir -p "$DATA_ROOT"/bronze "$DATA_ROOT"/silver "$DATA_ROOT"/gold

echo "╔══════════════════════════════════════════════════╗"
echo "║  Event-Driven Analytics Pipeline                 ║"
echo "║  Mode: ${MODE} | Date: ${PROCESS_DATE}               ║"
echo "╚══════════════════════════════════════════════════╝"

if [ "$MODE" == "docker" ]; then
    echo ""
    echo "── Step 0: Start Infrastructure ──"
    docker compose up -d zookeeper kafka postgres spark-master spark-worker
    echo "Waiting for services to be healthy..."
    sleep 30

    echo ""
    echo "── Step 1: Create Kafka Topic ──"
    docker compose exec kafka kafka-topics \
        --create --if-not-exists \
        --bootstrap-server localhost:29092 \
        --topic raw_events \
        --partitions 3 \
        --replication-factor 1
    echo "Topic 'raw_events' ready."

    echo ""
    echo "── Step 2: Produce Events ──"
    docker compose exec -T -u 0 spark-master python3 -m pip install --no-cache-dir kafka-python faker
    docker compose exec -T -e DATA_ROOT=/opt/data -e PYTHONUNBUFFERED=1 spark-master python3 -u /opt/scripts/event_producer.py \
        --bootstrap-servers kafka:29092 \
        --events-per-second 100 \
        --total-events 10000

    echo ""
    echo "── Step 3: Consume to Bronze ──"
    docker compose exec -T -e DATA_ROOT=/opt/data -e PYTHONUNBUFFERED=1 spark-master python3 -u /opt/scripts/kafka_consumer_bronze.py \
        --bootstrap-servers kafka:29092 \
        --max-events 10000

    echo ""
    echo "── Step 4: Bronze → Silver (Spark) ──"
    docker compose exec -T -e DATA_ROOT=/opt/data spark-master /opt/spark/bin/spark-submit \
        --master local[*] \
        /opt/spark-jobs/bronze_to_silver.py "$PROCESS_DATE"

    echo ""
    echo "── Step 5: Silver → Gold (Spark) ──"
    docker compose exec -T -e DATA_ROOT=/opt/data spark-master /opt/spark/bin/spark-submit \
        --master local[*] \
        /opt/spark-jobs/silver_to_gold.py "$PROCESS_DATE"

    echo ""
    echo "── Step 6: Load to PostgreSQL ──"
    docker compose exec -T -u 0 spark-master python3 -m pip install --no-cache-dir psycopg2-binary
    docker compose exec -T -e DATA_ROOT=/opt/data -e PG_HOST=postgres spark-master \
        python3 -u /opt/scripts/load_to_postgres.py "$PROCESS_DATE"

    echo ""
    echo "── Step 7: Run Analytics Queries ──"
    if [ -f "$SCRIPT_DIR/sql/analytics_queries.sql" ]; then
        docker compose exec -T postgres psql -U pipeline -d airflow -f /opt/sql/analytics_queries.sql 2>/dev/null || \
            echo "(Analytics queries failed; run manually: docker compose exec -T postgres psql -U pipeline -d airflow -f /opt/sql/analytics_queries.sql)"
    else
        echo "(Missing file: $SCRIPT_DIR/sql/analytics_queries.sql)"
    fi

    echo ""
    echo "── Step 8: Start Airflow (optional) ──"
    docker compose up -d airflow-webserver airflow-scheduler
    echo "Airflow UI: http://localhost:8081 (admin/admin)"

    echo ""
    echo "── Step 9: Start Streamlit Dashboard ──"
    docker compose up -d dashboard
    echo "Dashboard UI: http://localhost:8501"

    echo ""
    echo "╔══════════════════════════════════════════════════╗"
    echo "║  Pipeline Complete!                              ║"
    echo "║                                                  ║"
    echo "║  UIs:                                            ║"
    echo "║    Airflow: http://localhost:8081                 ║"
    echo "║    Dashboard: http://localhost:8501               ║"
    echo "║    PostgreSQL: localhost:5432                     ║"
    echo "║                                                  ║"
    echo "║  Connect to warehouse:                           ║"
    echo "║    psql -h localhost -U pipeline -d airflow      ║"
    echo "╚══════════════════════════════════════════════════╝"

elif [ "$MODE" == "local" ]; then
    echo ""
    echo "Local mode requires Kafka, Spark, and PostgreSQL installed locally."
    echo "See documentation for local setup instructions."
    echo ""

    echo "── Step 1: Produce Events ──"
    DATA_ROOT="$DATA_ROOT" python3 "$SCRIPT_DIR/scripts/event_producer.py" \
        --bootstrap-servers localhost:9092 \
        --events-per-second 100 \
        --total-events 10000

    echo ""
    echo "── Step 2: Consume to Bronze ──"
    DATA_ROOT="$DATA_ROOT" python3 "$SCRIPT_DIR/scripts/kafka_consumer_bronze.py" \
        --bootstrap-servers localhost:9092 \
        --max-events 10000

    echo ""
    echo "── Step 3: Bronze → Silver ──"
    DATA_ROOT="$DATA_ROOT" spark-submit "$SCRIPT_DIR/spark/bronze_to_silver.py" "$PROCESS_DATE"

    echo ""
    echo "── Step 4: Silver → Gold ──"
    DATA_ROOT="$DATA_ROOT" spark-submit "$SCRIPT_DIR/spark/silver_to_gold.py" "$PROCESS_DATE"

    echo ""
    echo "── Step 5: Load to PostgreSQL ──"
    DATA_ROOT="$DATA_ROOT" python3 "$SCRIPT_DIR/scripts/load_to_postgres.py" "$PROCESS_DATE"

    echo ""
    echo "Pipeline complete! Run analytics queries in sql/analytics_queries.sql"
else
    echo "Usage: ./run_pipeline.sh [docker|local]"
    exit 1
fi
