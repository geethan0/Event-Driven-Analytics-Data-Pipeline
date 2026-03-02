"""
Spark Job: Bronze → Silver Transformation
- Reads raw JSON lines from Bronze layer
- Validates schema, deduplicates, cleans dirty data
- Writes validated Parquet files to Silver layer
"""

import sys
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType
)


# ─── Expected schema for raw events ───
RAW_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("user_name", StringType(), True),
    StructField("user_email", StringType(), True),
    StructField("user_tier", StringType(), True),
    StructField("country", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("browser", StringType(), True),
    StructField("ip_address", StringType(), True),
    StructField("user_agent", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("subcategory", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("revenue", DoubleType(), True),
    StructField("search_query", StringType(), True),
    StructField("_ingested_at", StringType(), True),
    StructField("_source_topic", StringType(), True),
    StructField("_batch_id", IntegerType(), True),
])


def main(process_date: str = None):
    spark = SparkSession.builder \
        .appName("Bronze_to_Silver") \
        .master("local[*]") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    if not process_date:
        process_date = datetime.now().strftime("%Y-%m-%d")

    data_root = os.getenv("DATA_ROOT", "/opt/data")
    bronze_path = os.path.join(data_root, "bronze", f"date={process_date}")
    silver_path = os.path.join(data_root, "silver")

    print(f"═══ Bronze → Silver | Processing date: {process_date} ═══")

    # ─── Read Bronze ───
    try:
        df_raw = spark.read.schema(RAW_SCHEMA).json(f"{bronze_path}/*.jsonl")
    except Exception as e:
        print(f"No data found for {process_date}: {e}")
        spark.stop()
        return

    raw_count = df_raw.count()
    print(f"  Read {raw_count} raw events from Bronze")

    # ─── Step 1: Deduplicate on event_id ───
    df_deduped = df_raw.dropDuplicates(["event_id"])
    dedup_count = df_deduped.count()
    print(f"  After dedup: {dedup_count} events ({raw_count - dedup_count} duplicates removed)")

    # ─── Step 2: Validate & clean ───
    max_allowed_year = datetime.now().year + 1
    df_cleaned = df_deduped \
        .filter(F.col("event_id").isNotNull()) \
        .filter(F.col("event_type").isNotNull() & (F.col("event_type") != "")) \
        .filter(F.col("user_id").isNotNull()) \
        .withColumn(
            "event_timestamp",
            F.to_timestamp(F.col("event_timestamp"))
        ) \
        .filter(F.col("event_timestamp").isNotNull()) \
        .filter(F.year("event_timestamp") <= max_allowed_year) \
        .withColumn(
            "revenue",
            F.when(F.col("revenue") < 0, F.lit(0.0)).otherwise(F.col("revenue"))
        ) \
        .withColumn(
            "quantity",
            F.when(F.col("quantity") < 0, F.lit(0)).otherwise(F.col("quantity"))
        )

    clean_count = df_cleaned.count()
    quarantined = dedup_count - clean_count
    print(f"  After validation: {clean_count} clean events ({quarantined} quarantined)")

    # ─── Step 3: Enrich with derived columns ───
    df_enriched = df_cleaned \
        .withColumn("event_date", F.to_date("event_timestamp")) \
        .withColumn("event_hour", F.hour("event_timestamp")) \
        .withColumn("date_key", F.date_format("event_date", "yyyyMMdd").cast("integer")) \
        .withColumn("is_purchase", (F.col("event_type") == "purchase").cast("integer")) \
        .withColumn("processed_at", F.current_timestamp()) \
        .drop("_ingested_at", "_source_topic", "_batch_id", "ip_address", "user_agent")

    # ─── Step 4: Write Silver (Parquet, partitioned by date) ───
    df_enriched.write \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .parquet(f"{silver_path}/events")

    print(f"  Silver: wrote {clean_count} events to {silver_path}/events")
    print(f"═══ Bronze → Silver complete ═══\n")

    # Print quality summary
    print("  Data Quality Report:")
    print(f"    Raw events:        {raw_count}")
    print(f"    Duplicates:        {raw_count - dedup_count}")
    print(f"    Quarantined:       {quarantined}")
    print(f"    Clean events:      {clean_count}")
    print(f"    Pass rate:         {clean_count/raw_count*100:.1f}%")

    spark.stop()


if __name__ == "__main__":
    date_arg = sys.argv[1] if len(sys.argv) > 1 else None
    main(date_arg)
