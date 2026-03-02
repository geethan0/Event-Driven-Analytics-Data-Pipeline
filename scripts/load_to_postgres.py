"""
Gold → PostgreSQL Loader
Reads Gold layer Parquet files and loads into analytics warehouse.
"""

import os
import sys
import json
import psycopg2
import psycopg2.extras
from datetime import datetime

DB_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", 5432)),
    "dbname": os.getenv("PG_DB", "airflow"),
    "user": os.getenv("PG_USER", "pipeline"),
    "password": os.getenv("PG_PASSWORD", "pipeline123"),
}

DATA_ROOT = os.getenv("DATA_ROOT", "/opt/data")


def load_dim_users(cursor):
    """Load user dimension from Gold Parquet (as JSON fallback)."""
    users_file = os.path.join(DATA_ROOT, "users.json")
    if not os.path.exists(users_file):
        print("  dim_users: no source data found, skipping")
        return

    with open(users_file) as f:
        users = json.load(f)

    sql = """
        INSERT INTO analytics.dim_users (user_id, user_name, user_email, user_tier, signup_date, country)
        VALUES (%(user_id)s, %(user_name)s, %(user_email)s, %(user_tier)s, %(signup_date)s, %(country)s)
        ON CONFLICT (user_id) DO UPDATE SET
            user_name = EXCLUDED.user_name,
            user_email = EXCLUDED.user_email,
            user_tier = EXCLUDED.user_tier,
            loaded_at = CURRENT_TIMESTAMP
    """
    psycopg2.extras.execute_batch(cursor, sql, users, page_size=100)
    print(f"  dim_users: loaded {len(users)} rows")


def load_dim_products(cursor):
    """Load product dimension."""
    products_file = os.path.join(DATA_ROOT, "products.json")
    if not os.path.exists(products_file):
        print("  dim_products: no source data found, skipping")
        return

    with open(products_file) as f:
        products = json.load(f)

    records = [{
        "product_id": p["product_id"],
        "product_name": p["name"],
        "category": p["category"],
        "subcategory": p["subcategory"],
        "price": p["price"],
    } for p in products]

    sql = """
        INSERT INTO analytics.dim_products (product_id, product_name, category, subcategory, price)
        VALUES (%(product_id)s, %(product_name)s, %(category)s, %(subcategory)s, %(price)s)
        ON CONFLICT (product_id) DO UPDATE SET
            product_name = EXCLUDED.product_name,
            price = EXCLUDED.price,
            loaded_at = CURRENT_TIMESTAMP
    """
    psycopg2.extras.execute_batch(cursor, sql, records)
    print(f"  dim_products: loaded {len(records)} rows")


def load_fact_events_from_jsonl(cursor, process_date: str):
    """
    Load fact events from Silver layer JSONL (fallback when Parquet isn't easily readable).
    In production, you'd use spark-submit to write directly to JDBC.
    """
    # Read from Gold CSV export or use Silver data
    import glob
    # For simplicity, read from Bronze and apply same logic
    bronze_path = os.path.join(DATA_ROOT, "bronze", f"date={process_date}")
    if not os.path.exists(bronze_path):
        print(f"  fact_events: no data for {process_date}, skipping")
        return

    events = []
    for filepath in glob.glob(f"{bronze_path}/*.jsonl"):
        with open(filepath) as f:
            for line in f:
                try:
                    event = json.loads(line.strip())
                    # Apply same validation as Spark
                    if not event.get("event_id") or not event.get("event_type") or not event.get("user_id"):
                        continue
                    if event.get("revenue", 0) < 0:
                        event["revenue"] = 0
                    events.append(event)
                except json.JSONDecodeError:
                    continue

    if not events:
        print(f"  fact_events: no valid events for {process_date}")
        return

    sql = """
        INSERT INTO analytics.fact_events
            (event_id, event_type, user_id, product_id, session_id,
             event_timestamp, date_key, revenue, quantity, device_type, browser)
        VALUES
            (%(event_id)s, %(event_type)s, %(user_id)s, %(product_id)s, %(session_id)s,
             %(event_timestamp)s, %(date_key)s, %(revenue)s, %(quantity)s, %(device_type)s, %(browser)s)
        ON CONFLICT (event_id) DO NOTHING
    """

    records = [{
        "event_id": e["event_id"],
        "event_type": e["event_type"],
        "user_id": e.get("user_id"),
        "product_id": e.get("product_id"),
        "session_id": e.get("session_id"),
        "event_timestamp": e.get("event_timestamp"),
        "date_key": int(process_date.replace("-", "")),
        "revenue": e.get("revenue", 0),
        "quantity": e.get("quantity", 0),
        "device_type": e.get("device_type"),
        "browser": e.get("browser"),
    } for e in events]

    psycopg2.extras.execute_batch(cursor, sql, records, page_size=500)
    print(f"  fact_events: loaded {len(records)} rows for {process_date}")


def load_daily_metrics(cursor, process_date: str):
    """Compute and load daily aggregate metrics."""
    cursor.execute("""
        INSERT INTO analytics.fact_daily_metrics
            (metric_date, date_key, total_events, unique_users, total_revenue,
             page_views, add_to_carts, purchases, conversion_rate, avg_session_events)
        SELECT
            %(metric_date)s,
            %(date_key)s,
            COUNT(*),
            COUNT(DISTINCT user_id),
            COALESCE(SUM(revenue), 0),
            COUNT(*) FILTER (WHERE event_type = 'page_view'),
            COUNT(*) FILTER (WHERE event_type = 'add_to_cart'),
            COUNT(*) FILTER (WHERE event_type = 'purchase'),
            CASE WHEN COUNT(DISTINCT user_id) > 0
                THEN COUNT(*) FILTER (WHERE event_type = 'purchase')::DECIMAL / COUNT(DISTINCT user_id)
                ELSE 0 END,
            AVG(session_count)
        FROM analytics.fact_events
        CROSS JOIN LATERAL (
            SELECT COUNT(*) AS session_count
            FROM analytics.fact_events fe2
            WHERE fe2.session_id = fact_events.session_id
            GROUP BY fe2.session_id
            LIMIT 1
        ) sc
        WHERE date_key = %(date_key)s
        ON CONFLICT (metric_date) DO UPDATE SET
            total_events = EXCLUDED.total_events,
            unique_users = EXCLUDED.unique_users,
            total_revenue = EXCLUDED.total_revenue,
            page_views = EXCLUDED.page_views,
            add_to_carts = EXCLUDED.add_to_carts,
            purchases = EXCLUDED.purchases,
            conversion_rate = EXCLUDED.conversion_rate,
            loaded_at = CURRENT_TIMESTAMP
    """, {
        "metric_date": process_date,
        "date_key": int(process_date.replace("-", "")),
    })
    print(f"  fact_daily_metrics: computed for {process_date}")


def main():
    process_date = sys.argv[1] if len(sys.argv) > 1 else datetime.now().strftime("%Y-%m-%d")

    print(f"═══ Gold → PostgreSQL | Date: {process_date} ═══")
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False

    try:
        with conn.cursor() as cur:
            load_dim_users(cur)
            load_dim_products(cur)
            load_fact_events_from_jsonl(cur, process_date)
            load_daily_metrics(cur, process_date)

        conn.commit()
        print("═══ Load complete ═══")
    except Exception as e:
        conn.rollback()
        print(f"ERROR: {e}")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
