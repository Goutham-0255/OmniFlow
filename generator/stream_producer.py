"""
OmniFlow Real-Time Clickstream Producer (Kafka KRaft)

Reads valid customer_id and product_id keys from MySQL and emits realistic
user clickstream sessions to the `user_clickstream` Kafka topic.
Intentionally injects configurable duplicate retry events and orphan FK events
to validate downstream deduplication and reconciliation.
"""

import json
import os
import random
import signal
import sys
import time
import uuid
from collections import deque
from datetime import datetime, timezone

import mysql.connector
from confluent_kafka import Producer

RUNNING = True


def handle_signal(signum, frame):
    global RUNNING
    RUNNING = False


signal.signal(signal.SIGTERM, handle_signal)
signal.signal(signal.SIGINT, handle_signal)


def load_valid_keys(limit: int = 5000) -> tuple[list[str], list[str]]:
    """Fetch valid customer_id and product_id keys from MySQL."""
    for attempt in range(1, 16):
        try:
            conn = mysql.connector.connect(
                host=os.getenv("MYSQL_HOST", "mysql"),
                port=int(os.getenv("MYSQL_PORT", "3306")),
                database=os.getenv("MYSQL_DATABASE", "omniflow_oltp"),
                user=os.getenv("MYSQL_USER", "omniflow"),
                password=os.getenv("MYSQL_PASSWORD", "omniflow_pass"),
            )
            cur = conn.cursor()
            cur.execute(f"SELECT customer_id FROM customers LIMIT {limit}")
            customers = [r[0] for r in cur.fetchall()]
            cur.execute(f"SELECT product_id FROM products LIMIT {limit}")
            products = [r[0] for r in cur.fetchall()]
            cur.close()
            conn.close()
            if customers and products:
                return customers, products
            print(f"[stream_producer] Waiting for MySQL seed data ({attempt}/15)...")
        except mysql.connector.Error as err:
            print(f"[stream_producer] Waiting for MySQL ({attempt}/15): {err}")
        time.sleep(3)
    raise RuntimeError("No customer/product keys available in MySQL.")


def build_session_events(customer_id: str, product_id: str) -> list[dict]:
    """Generate a realistic funnel sequence for a single user session."""
    session_id = str(uuid.uuid4())
    device = random.choices(["mobile", "web"], weights=[0.62, 0.38], k=1)[0]
    base_ts = datetime.now(timezone.utc)

    # Funnel progression probabilities
    stages = ["page_view"]
    if random.random() < 0.45:
        stages.append("add_to_cart")
        if random.random() < 0.55:
            stages.append("checkout_started")
            if random.random() < 0.72:
                stages.append("order_completed")

    if random.random() < 0.04:
        stages.append("subscription_upgraded")

    events = []
    for idx, stage in enumerate(stages):
        ts = base_ts.timestamp() + idx * random.randint(2, 20)
        events.append(
            {
                "event_id": str(uuid.uuid4()),
                "session_id": session_id,
                "customer_id": customer_id,
                "product_id": product_id,
                "event_type": stage,
                "event_ts": datetime.fromtimestamp(ts, tz=timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "device": device,
            }
        )
    return events


def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC_CLICKSTREAM", "user_clickstream")
    events_per_sec = float(os.getenv("STREAM_EVENTS_PER_SEC", "5"))
    dup_rate = float(os.getenv("STREAM_DUPLICATE_RATE", "0.05"))
    orphan_rate = float(os.getenv("STREAM_ORPHAN_RATE", "0.01"))

    customers, products = load_valid_keys()
    print(f"[stream_producer] Loaded {len(customers)} customers, {len(products)} products.")

    producer = Producer({"bootstrap.servers": bootstrap, "client.id": "omniflow-clickstream"})
    recent_events: deque[dict] = deque(maxlen=200)
    sent_count = 0

    print(f"[stream_producer] Producing to '{topic}' at ~{events_per_sec} events/sec...")
    while RUNNING:
        # Occasionally emit a duplicate retry event
        if recent_events and random.random() < dup_rate:
            dup_event = dict(random.choice(recent_events))
            producer.produce(
                topic,
                key=dup_event["customer_id"],
                value=json.dumps(dup_event).encode("utf-8"),
            )
            sent_count += 1
            producer.poll(0)
            time.sleep(1.0 / max(events_per_sec, 0.5))
            continue

        cid = (
            f"orphan_cust_{random.randint(1, 999):04d}"
            if random.random() < orphan_rate
            else random.choice(customers)
        )
        pid = (
            f"orphan_prod_{random.randint(1, 99):03d}"
            if random.random() < orphan_rate
            else random.choice(products)
        )

        for ev in build_session_events(cid, pid):
            if not RUNNING:
                break
            producer.produce(
                topic,
                key=ev["customer_id"],
                value=json.dumps(ev).encode("utf-8"),
            )
            recent_events.append(ev)
            sent_count += 1
            producer.poll(0)
            time.sleep(1.0 / max(events_per_sec, 0.5))

        if sent_count % 100 == 0:
            producer.flush()
            print(f"[stream_producer] Emitted {sent_count} events...")

    producer.flush(timeout=5)
    print("[stream_producer] Shutdown complete.")
    sys.exit(0)


if __name__ == "__main__":
    main()
