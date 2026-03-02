"""
Kafka Consumer - Reads raw events from Kafka and writes to Bronze layer.
Bronze = raw, unmodified data, partitioned by ingestion date.
"""

import json
import os
import argparse
from datetime import datetime, timezone
from kafka import KafkaConsumer


KAFKA_TOPIC = "raw_events"
DATA_ROOT = os.getenv("DATA_ROOT", "/opt/data")
BRONZE_PATH = os.path.join(DATA_ROOT, "bronze")
BATCH_SIZE = 100  # Write a file every N messages


def ensure_dir(path: str):
    os.makedirs(path, exist_ok=True)


def write_batch(events: list[dict], partition_date: str, batch_num: int):
    """Write a batch of events to Bronze layer as a JSON lines file."""
    dir_path = os.path.join(BRONZE_PATH, f"date={partition_date}")
    ensure_dir(dir_path)

    filename = f"events_{partition_date}_{batch_num:06d}.jsonl"
    filepath = os.path.join(dir_path, filename)

    with open(filepath, "w") as f:
        for event in events:
            # Add ingestion metadata
            event["_ingested_at"] = datetime.now(timezone.utc).isoformat()
            event["_source_topic"] = KAFKA_TOPIC
            event["_batch_id"] = batch_num
            f.write(json.dumps(event) + "\n")

    print(f"  Bronze: wrote {len(events)} events -> {filepath}")


def main():
    parser = argparse.ArgumentParser(description="Consume Kafka events to Bronze layer")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--group-id", default="bronze-consumer-group")
    parser.add_argument("--max-events", type=int, default=0, help="Max events to consume (0=infinite)")
    args = parser.parse_args()

    print(f"Connecting to Kafka at {args.bootstrap_servers}...")
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=30000,  # 30s timeout for batch mode
    )

    batch = []
    batch_num = 0
    batches_written = 0
    total = 0
    current_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    print(f"Consuming from topic '{KAFKA_TOPIC}'...")
    try:
        for message in consumer:
            event = message.value
            batch.append(event)
            total += 1

            if len(batch) >= BATCH_SIZE:
                write_batch(batch, current_date, batch_num)
                batch_num += 1
                batches_written += 1
                batch = []

            if 0 < args.max_events <= total:
                break

    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        if batch:
            write_batch(batch, current_date, batch_num)
            batches_written += 1

        consumer.close()
        print(f"Done. Consumed {total} events in {batches_written} batches.")


if __name__ == "__main__":
    main()
