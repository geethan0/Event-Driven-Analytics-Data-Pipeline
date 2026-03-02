"""
Airflow DAG: Event-Driven Analytics Pipeline
Orchestrates the full Bronze → Silver → Gold → Warehouse flow.

Schedule: Daily at 2:00 AM UTC
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
import os


# ─── DAG Configuration ───

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=1),
}

PROCESS_DATE = "{{ ds }}"  # Airflow execution date (YYYY-MM-DD)


def check_bronze_data(**context):
    """Check if Bronze data exists for the processing date."""
    ds = context["ds"]
    bronze_path = f"/opt/data/bronze/date={ds}"
    if os.path.exists(bronze_path) and os.listdir(bronze_path):
        return "bronze_to_silver"
    else:
        return "no_data_skip"


# ─── DAG Definition ───

with DAG(
    dag_id="analytics_pipeline",
    default_args=default_args,
    description="Event-driven analytics pipeline: Kafka → Bronze → Silver → Gold → Warehouse",
    schedule_interval="0 2 * * *",  # Daily at 2 AM UTC
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["analytics", "pipeline", "data-engineering"],
) as dag:

    # ─── Stage 1: Ingest from Kafka to Bronze ───
    ingest_to_bronze = BashOperator(
        task_id="ingest_to_bronze",
        bash_command="""
            cd /opt/scripts && \
            python3 kafka_consumer_bronze.py \
                --bootstrap-servers kafka:29092 \
                --max-events 10000
        """,
        doc="Consume events from Kafka topic and write to Bronze layer as JSONL files.",
    )

    # ─── Stage 2: Check if data landed ───
    check_data = BranchPythonOperator(
        task_id="check_bronze_data",
        python_callable=check_bronze_data,
        doc="Verify Bronze data exists before running transformations.",
    )

    no_data = EmptyOperator(
        task_id="no_data_skip",
        doc="Skip path when no Bronze data exists.",
    )

    # ─── Stage 3: Bronze → Silver (Spark) ───
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"""
            cd /opt/spark-jobs && \
            spark-submit \
                --master local[*] \
                --driver-memory 1g \
                --conf spark.sql.adaptive.enabled=true \
                bronze_to_silver.py {PROCESS_DATE}
        """,
        doc="Spark job: validate, deduplicate, and clean Bronze data into Silver Parquet.",
    )

    # ─── Stage 4: Silver → Gold (Spark) ───
    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"""
            cd /opt/spark-jobs && \
            spark-submit \
                --master local[*] \
                --driver-memory 1g \
                --conf spark.sql.adaptive.enabled=true \
                silver_to_gold.py {PROCESS_DATE}
        """,
        doc="Spark job: build fact/dimension tables from Silver into Gold layer.",
    )

    # ─── Stage 5: Load Gold → PostgreSQL Warehouse ───
    load_warehouse = BashOperator(
        task_id="load_to_warehouse",
        bash_command=f"""
            cd /opt/scripts && \
            PG_HOST=postgres PG_PORT=5432 PG_DB=airflow \
            PG_USER=pipeline PG_PASSWORD=pipeline123 \
            python3 load_to_postgres.py {PROCESS_DATE}
        """,
        doc="Load Gold layer data into PostgreSQL analytics warehouse.",
    )

    # ─── Stage 6: Data Quality Checks ───
    quality_checks = BashOperator(
        task_id="data_quality_checks",
        bash_command="""
            PGPASSWORD=pipeline123 psql -h postgres -U pipeline -d airflow -c "
                SELECT 'fact_events' AS table_name, COUNT(*) AS row_count FROM analytics.fact_events
                UNION ALL
                SELECT 'dim_users', COUNT(*) FROM analytics.dim_users
                UNION ALL
                SELECT 'dim_products', COUNT(*) FROM analytics.dim_products
                UNION ALL
                SELECT 'fact_daily_metrics', COUNT(*) FROM analytics.fact_daily_metrics;
            "
        """,
        doc="Run post-load quality checks on warehouse tables.",
    )

    # ─── Stage 7: Join path ───
    pipeline_complete = EmptyOperator(
        task_id="pipeline_complete",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        doc="Pipeline completion marker.",
    )

    # ─── DAG Dependencies ───
    ingest_to_bronze >> check_data
    check_data >> [bronze_to_silver, no_data]
    bronze_to_silver >> silver_to_gold >> load_warehouse >> quality_checks >> pipeline_complete
    no_data >> pipeline_complete
