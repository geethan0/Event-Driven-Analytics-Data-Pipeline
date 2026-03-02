import os
from datetime import date

import pandas as pd
import psycopg2
import streamlit as st


st.set_page_config(page_title="Event Analytics Dashboard", page_icon="📊", layout="wide")


DB_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", 5432)),
    "dbname": os.getenv("PG_DB", "airflow"),
    "user": os.getenv("PG_USER", "pipeline"),
    "password": os.getenv("PG_PASSWORD", "pipeline123"),
}


@st.cache_resource
def get_conn():
    return psycopg2.connect(**DB_CONFIG)


@st.cache_data(ttl=60)
def run_query(sql: str) -> pd.DataFrame:
    conn = get_conn()
    return pd.read_sql_query(sql, conn)


def as_money(value: float) -> str:
    return f"${value:,.2f}"


st.title("Event-Driven Analytics Dashboard")
st.caption("PostgreSQL-backed insights from Bronze-Silver-Gold pipeline outputs")

try:
    # Date bounds from warehouse metrics
    bounds_df = run_query(
        """
        SELECT MIN(metric_date) AS min_date, MAX(metric_date) AS max_date
        FROM analytics.fact_daily_metrics
        """
    )

    if bounds_df.empty or pd.isna(bounds_df.loc[0, "min_date"]):
        st.warning("No data found in analytics.fact_daily_metrics. Run the pipeline first.")
        st.stop()

    min_date = bounds_df.loc[0, "min_date"]
    max_date = bounds_df.loc[0, "max_date"]

    st.sidebar.header("Filters")
    start_date, end_date = st.sidebar.date_input(
        "Date range",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
    )

    if isinstance(start_date, tuple) or isinstance(end_date, tuple):
        st.error("Select a valid date range.")
        st.stop()

    if start_date > end_date:
        st.error("Start date cannot be after end date.")
        st.stop()

    date_filter = f"'{start_date}' AND '{end_date}'"

    # KPI block
    kpi_df = run_query(
        f"""
        SELECT
            COALESCE(SUM(total_events), 0) AS total_events,
            COALESCE(SUM(unique_users), 0) AS unique_users,
            COALESCE(SUM(total_revenue), 0) AS total_revenue,
            COALESCE(SUM(purchases), 0) AS purchases
        FROM analytics.fact_daily_metrics
        WHERE metric_date BETWEEN {date_filter}
        """
    )

    total_events = int(kpi_df.loc[0, "total_events"])
    unique_users = int(kpi_df.loc[0, "unique_users"])
    total_revenue = float(kpi_df.loc[0, "total_revenue"])
    purchases = int(kpi_df.loc[0, "purchases"])
    conv_rate = (purchases / unique_users * 100) if unique_users else 0.0

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Events", f"{total_events:,}")
    c2.metric("Unique Users", f"{unique_users:,}")
    c3.metric("Total Revenue", as_money(total_revenue))
    c4.metric("Conversion Rate", f"{conv_rate:.2f}%")

    st.divider()

    # Daily trends
    trends_df = run_query(
        f"""
        SELECT
            metric_date,
            total_events,
            unique_users,
            total_revenue,
            purchases,
            conversion_rate
        FROM analytics.fact_daily_metrics
        WHERE metric_date BETWEEN {date_filter}
        ORDER BY metric_date
        """
    )

    t1, t2 = st.columns(2)
    with t1:
        st.subheader("Daily Event Volume")
        st.line_chart(
            trends_df.set_index("metric_date")[["total_events", "unique_users"]],
            height=300,
        )
    with t2:
        st.subheader("Daily Revenue and Purchases")
        st.line_chart(
            trends_df.set_index("metric_date")[["total_revenue", "purchases"]],
            height=300,
        )

    st.divider()

    # Funnel
    funnel_df = run_query(
        f"""
        SELECT stage, stage_order, unique_users
        FROM (
            SELECT 'page_view' AS stage, 1 AS stage_order, COUNT(DISTINCT user_id) AS unique_users
            FROM analytics.fact_events
            WHERE event_type = 'page_view'
              AND event_timestamp::date BETWEEN {date_filter}
            UNION ALL
            SELECT 'product_view', 2, COUNT(DISTINCT user_id)
            FROM analytics.fact_events
            WHERE event_type = 'product_view'
              AND event_timestamp::date BETWEEN {date_filter}
            UNION ALL
            SELECT 'add_to_cart', 3, COUNT(DISTINCT user_id)
            FROM analytics.fact_events
            WHERE event_type = 'add_to_cart'
              AND event_timestamp::date BETWEEN {date_filter}
            UNION ALL
            SELECT 'purchase', 4, COUNT(DISTINCT user_id)
            FROM analytics.fact_events
            WHERE event_type = 'purchase'
              AND event_timestamp::date BETWEEN {date_filter}
        ) s
        ORDER BY stage_order
        """
    )

    f1, f2 = st.columns(2)
    with f1:
        st.subheader("User Funnel")
        st.bar_chart(funnel_df.set_index("stage")["unique_users"], height=300)
    with f2:
        st.subheader("Funnel Table")
        st.dataframe(funnel_df[["stage", "unique_users"]], use_container_width=True)

    st.divider()

    # Category revenue + device/browser mix
    cat_df = run_query(
        f"""
        SELECT
            p.category,
            SUM(e.revenue) AS total_revenue,
            SUM(e.quantity) AS units_sold
        FROM analytics.fact_events e
        JOIN analytics.dim_products p ON p.product_id = e.product_id
        WHERE e.event_type = 'purchase'
          AND e.event_timestamp::date BETWEEN {date_filter}
        GROUP BY p.category
        ORDER BY total_revenue DESC
        """
    )

    device_df = run_query(
        f"""
        SELECT
            device_type,
            browser,
            COUNT(*) AS total_events,
            SUM(revenue) AS total_revenue
        FROM analytics.fact_events
        WHERE event_timestamp::date BETWEEN {date_filter}
        GROUP BY device_type, browser
        ORDER BY total_events DESC
        """
    )

    d1, d2 = st.columns(2)
    with d1:
        st.subheader("Revenue by Category")
        if cat_df.empty:
            st.info("No purchase data in selected range.")
        else:
            st.bar_chart(cat_df.set_index("category")["total_revenue"], height=320)
            st.dataframe(cat_df, use_container_width=True)

    with d2:
        st.subheader("Device and Browser Mix")
        if device_df.empty:
            st.info("No event data in selected range.")
        else:
            pivot_df = (
                device_df.pivot(index="browser", columns="device_type", values="total_events")
                .fillna(0)
                .astype(int)
            )
            st.dataframe(pivot_df, use_container_width=True)

    st.divider()

    # Top users
    top_users_df = run_query(
        f"""
        SELECT
            u.user_id,
            u.user_tier,
            u.country,
            SUM(e.revenue) AS total_revenue,
            COUNT(*) FILTER (WHERE e.event_type = 'purchase') AS purchases
        FROM analytics.dim_users u
        JOIN analytics.fact_events e ON e.user_id = u.user_id
        WHERE e.event_timestamp::date BETWEEN {date_filter}
        GROUP BY u.user_id, u.user_tier, u.country
        HAVING SUM(e.revenue) > 0
        ORDER BY total_revenue DESC
        LIMIT 10
        """
    )

    st.subheader("Top 10 Users by Revenue")
    st.dataframe(top_users_df, use_container_width=True)

except Exception as exc:
    st.error(f"Dashboard failed to load: {exc}")
    st.info("Check PostgreSQL availability and that analytics tables are populated.")
