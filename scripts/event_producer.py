"""
Event Producer - Streams synthetic e-commerce events to Kafka.
Generates 10,000+ events/day across multiple event types.
"""

import json
import time
import uuid
import random
import argparse
import os
from datetime import datetime, timezone
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

# ─── Configuration ───

KAFKA_TOPIC = "raw_events"
DATA_ROOT = os.getenv("DATA_ROOT", "/opt/data")

PRODUCTS = [
    {"product_id": "PROD-001", "name": "Wireless Headphones",   "category": "Electronics", "subcategory": "Audio",     "price": 79.99},
    {"product_id": "PROD-002", "name": "Running Shoes",         "category": "Apparel",     "subcategory": "Footwear",  "price": 129.99},
    {"product_id": "PROD-003", "name": "Coffee Maker",          "category": "Home",        "subcategory": "Kitchen",   "price": 49.99},
    {"product_id": "PROD-004", "name": "Yoga Mat",              "category": "Sports",      "subcategory": "Fitness",   "price": 34.99},
    {"product_id": "PROD-005", "name": "Laptop Stand",          "category": "Electronics", "subcategory": "Accessories","price": 45.99},
    {"product_id": "PROD-006", "name": "Backpack",              "category": "Apparel",     "subcategory": "Bags",      "price": 89.99},
    {"product_id": "PROD-007", "name": "Desk Lamp",             "category": "Home",        "subcategory": "Lighting",  "price": 39.99},
    {"product_id": "PROD-008", "name": "Water Bottle",          "category": "Sports",      "subcategory": "Hydration", "price": 24.99},
    {"product_id": "PROD-009", "name": "Mechanical Keyboard",   "category": "Electronics", "subcategory": "Input",     "price": 149.99},
    {"product_id": "PROD-010", "name": "Protein Powder",        "category": "Sports",      "subcategory": "Nutrition", "price": 54.99},
]

EVENT_TYPES = ["page_view", "product_view", "add_to_cart", "remove_from_cart", "purchase", "search", "signup", "login"]
EVENT_WEIGHTS = [35, 25, 15, 5, 8, 7, 2, 3]  # Realistic distribution

DEVICES = ["desktop", "mobile", "tablet"]
DEVICE_WEIGHTS = [45, 40, 15]

BROWSERS = ["Chrome", "Safari", "Firefox", "Edge"]
BROWSER_WEIGHTS = [55, 25, 12, 8]

COUNTRIES = ["US", "UK", "DE", "CA", "AU", "FR", "JP", "BR", "IN", "MX"]
USER_TIERS = ["free", "premium", "enterprise"]
TIER_WEIGHTS = [60, 30, 10]


def generate_users(n: int = 500) -> list[dict]:
    """Pre-generate a pool of users for realistic session behavior."""
    users = []
    for i in range(n):
        users.append({
            "user_id": f"USER-{i+1:04d}",
            "user_name": fake.name(),
            "user_email": fake.email(),
            "user_tier": random.choices(USER_TIERS, weights=TIER_WEIGHTS, k=1)[0],
            "signup_date": fake.date_between(start_date="-2y", end_date="today").isoformat(),
            "country": random.choice(COUNTRIES),
        })
    return users


def generate_event(users: list[dict]) -> dict:
    """Generate a single realistic e-commerce event."""
    user = random.choice(users)
    event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]
    product = random.choice(PRODUCTS)
    device = random.choices(DEVICES, weights=DEVICE_WEIGHTS, k=1)[0]
    browser = random.choices(BROWSERS, weights=BROWSER_WEIGHTS, k=1)[0]

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "user_id": user["user_id"],
        "user_name": user["user_name"],
        "user_email": user["user_email"],
        "user_tier": user["user_tier"],
        "country": user["country"],
        "session_id": f"SES-{uuid.uuid4().hex[:12]}",
        "device_type": device,
        "browser": browser,
        "ip_address": fake.ipv4(),
        "user_agent": fake.user_agent(),
    }

    # Add product context for product-related events
    if event_type in ("product_view", "add_to_cart", "remove_from_cart", "purchase"):
        event["product_id"] = product["product_id"]
        event["product_name"] = product["name"]
        event["category"] = product["category"]
        event["subcategory"] = product["subcategory"]
        event["price"] = product["price"]

    # Add revenue/quantity for purchases
    if event_type == "purchase":
        qty = random.randint(1, 5)
        event["quantity"] = qty
        event["revenue"] = round(product["price"] * qty, 2)
    else:
        event["quantity"] = 0
        event["revenue"] = 0.0

    # Add search query for search events
    if event_type == "search":
        event["search_query"] = random.choice([
            "wireless headphones", "running shoes", "coffee maker",
            "laptop accessories", "fitness gear", "kitchen gadgets",
            "best backpack", "desk setup", "protein powder",
        ])

    # Inject some dirty data (~5% of events) for realistic pipeline testing
    if random.random() < 0.05:
        dirty_type = random.choice(["null_user", "future_date", "negative_revenue", "duplicate_type"])
        if dirty_type == "null_user":
            event["user_id"] = None
        elif dirty_type == "future_date":
            event["event_timestamp"] = "2099-01-01T00:00:00+00:00"
        elif dirty_type == "negative_revenue":
            event["revenue"] = -abs(event["revenue"])
        elif dirty_type == "duplicate_type":
            event["event_type"] = ""

    return event


def main():
    parser = argparse.ArgumentParser(description="Stream events to Kafka")
    parser.add_argument("--bootstrap-servers", default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--events-per-second", type=float, default=2.0, help="Events per second rate")
    parser.add_argument("--total-events", type=int, default=10000, help="Total events to produce (0=infinite)")
    parser.add_argument("--num-users", type=int, default=500, help="Number of simulated users")
    args = parser.parse_args()

    print(f"Generating {args.num_users} synthetic users...")
    users = generate_users(args.num_users)

    print(f"Connecting to Kafka at {args.bootstrap_servers}...")
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
    )

    delay = 1.0 / args.events_per_second
    count = 0

    print(f"Producing events to topic '{KAFKA_TOPIC}' at {args.events_per_second} events/sec...")
    try:
        while True:
            event = generate_event(users)
            producer.send(
                KAFKA_TOPIC,
                key=event.get("user_id") or "unknown",
                value=event,
            )
            count += 1

            if count % 500 == 0:
                producer.flush()
                print(f"  Produced {count} events...")

            if 0 < args.total_events <= count:
                break

            time.sleep(delay)

    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush()
        producer.close()
        print(f"Done. Produced {count} total events.")

    os.makedirs(DATA_ROOT, exist_ok=True)

    # Also dump users to JSON for dimension loading
    users_path = os.path.join(DATA_ROOT, "users.json")
    with open(users_path, "w") as f:
        json.dump(users, f, indent=2)
    print(f"User dimension data saved ({len(users)} users).")

    # Dump products too
    products_path = os.path.join(DATA_ROOT, "products.json")
    with open(products_path, "w") as f:
        json.dump(PRODUCTS, f, indent=2)
    print(f"Product dimension data saved ({len(PRODUCTS)} products).")


if __name__ == "__main__":
    main()
