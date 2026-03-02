"""
Spark Job: Silver → Gold Transformation
- Reads validated Parquet from Silver layer
- Produces analytics-ready fact and dimension tables
- Loads aggregated metrics to Gold layer and PostgreSQL
"""

import sys
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main(process_date: str = None):
    spark = SparkSession.builder \
        .appName("Silver_to_Gold") \
        .master("local[*]") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    if not process_date:
        process_date = datetime.now().strftime("%Y-%m-%d")

    data_root = os.getenv("DATA_ROOT", "/opt/data")
    silver_path = os.path.join(data_root, "silver", "events")
    gold_path = os.path.join(data_root, "gold")

    print(f"═══ Silver → Gold | Processing date: {process_date} ═══")

    # ─── Read Silver ───
    try:
        df_silver = spark.read.parquet(silver_path) \
            .filter(F.col("event_date") == process_date)
    except Exception as e:
        print(f"No Silver data for {process_date}: {e}")
        spark.stop()
        return

    event_count = df_silver.count()
    print(f"  Read {event_count} events from Silver")

    if event_count == 0:
        print("  No events to process. Exiting.")
        spark.stop()
        return

    # ═══════════════════════════════════════════
    # FACT TABLE: fact_events (cleaned, flattened)
    # ═══════════════════════════════════════════
    df_fact_events = df_silver.select(
        "event_id", "event_type", "user_id", "product_id",
        "session_id", "event_timestamp", "date_key",
        "revenue", "quantity", "device_type", "browser"
    )

    df_fact_events.write \
        .mode("overwrite") \
        .partitionBy("date_key") \
        .parquet(f"{gold_path}/fact_events")

    print(f"  Gold: fact_events -> {df_fact_events.count()} rows")

    # ═══════════════════════════════════════════
    # FACT TABLE: fact_daily_metrics (aggregated)
    # ═══════════════════════════════════════════
    df_daily = df_silver.groupBy("event_date", "date_key").agg(
        F.count("*").alias("total_events"),
        F.countDistinct("user_id").alias("unique_users"),
        F.sum("revenue").alias("total_revenue"),
        F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_carts"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
    ).withColumn(
        "conversion_rate",
        F.when(F.col("unique_users") > 0,
               F.col("purchases") / F.col("unique_users")
        ).otherwise(0.0)
    )

    # Avg events per session
    df_session_avg = df_silver.groupBy("session_id").agg(
        F.count("*").alias("session_events")
    ).agg(
        F.avg("session_events").alias("avg_session_events")
    )

    avg_session = df_session_avg.collect()[0]["avg_session_events"] or 0
    df_daily = df_daily.withColumn("avg_session_events", F.lit(round(avg_session, 2)))

    df_daily.write \
        .mode("overwrite") \
        .parquet(f"{gold_path}/fact_daily_metrics")

    print(f"  Gold: fact_daily_metrics -> {df_daily.count()} rows")

    # ═══════════════════════════════════════════
    # DIMENSION: dim_users (from Silver + users.json)
    # ═══════════════════════════════════════════
    users_file = os.path.join(data_root, "users.json")
    if os.path.exists(users_file):
        df_users = spark.read.option("multiLine", "true").json(users_file).select(
            "user_id", "user_name", "user_email", "user_tier",
            "signup_date", "country"
        ).dropDuplicates(["user_id"])

        df_users.write.mode("overwrite").parquet(f"{gold_path}/dim_users")
        print(f"  Gold: dim_users -> {df_users.count()} rows")

    # ═══════════════════════════════════════════
    # DIMENSION: dim_products (from products.json)
    # ═══════════════════════════════════════════
    products_file = os.path.join(data_root, "products.json")
    if os.path.exists(products_file):
        df_products = spark.read.option("multiLine", "true").json(products_file).select(
            "product_id", "name", "category", "subcategory", "price"
        ).withColumnRenamed("name", "product_name") \
         .dropDuplicates(["product_id"])

        df_products.write.mode("overwrite").parquet(f"{gold_path}/dim_products")
        print(f"  Gold: dim_products -> {df_products.count()} rows")

    # ═══════════════════════════════════════════
    # BONUS: Top products by revenue
    # ═══════════════════════════════════════════
    df_top_products = df_silver \
        .filter(F.col("event_type") == "purchase") \
        .groupBy("product_id", "product_name", "category") \
        .agg(
            F.sum("revenue").alias("total_revenue"),
            F.sum("quantity").alias("total_quantity"),
            F.count("*").alias("purchase_count")
        ) \
        .orderBy(F.desc("total_revenue"))

    df_top_products.write.mode("overwrite").parquet(f"{gold_path}/top_products")
    print(f"  Gold: top_products -> {df_top_products.count()} rows")

    # ═══════════════════════════════════════════
    # BONUS: User engagement funnel
    # ═══════════════════════════════════════════
    df_funnel = df_silver.groupBy("user_id", "user_tier").agg(
        F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
        F.sum(F.when(F.col("event_type") == "product_view", 1).otherwise(0)).alias("product_views"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_carts"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
        F.sum("revenue").alias("total_revenue"),
    )

    df_funnel.write.mode("overwrite").parquet(f"{gold_path}/user_funnel")
    print(f"  Gold: user_funnel -> {df_funnel.count()} rows")

    # ─── Summary ───
    print(f"\n═══ Silver → Gold complete ═══")
    print(f"  Process date:    {process_date}")
    print(f"  Events processed: {event_count}")

    if df_daily.count() > 0:
        row = df_daily.collect()[0]
        print(f"  Unique users:    {row['unique_users']}")
        print(f"  Total revenue:   ${row['total_revenue']:.2f}")
        print(f"  Purchases:       {row['purchases']}")
        print(f"  Conversion rate: {row['conversion_rate']:.2%}")

    spark.stop()


if __name__ == "__main__":
    date_arg = sys.argv[1] if len(sys.argv) > 1 else None
    main(date_arg)
