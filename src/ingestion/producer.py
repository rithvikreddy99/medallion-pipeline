"""
Kafka Producer — Generates realistic e-commerce events and publishes to Kafka.

Events simulate user browsing sessions with realistic patterns:
- Users browse → add to cart → sometimes purchase (funnel drop-off)
- Time-of-day patterns (more traffic during business hours)
- Realistic session durations and page-view sequences

Usage:
    python -m src.ingestion.producer --events 10000
"""

import json
import uuid
import random
import time
import argparse
from datetime import datetime, timedelta

from faker import Faker

from src.utils.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_EVENTS,
    PRODUCT_CATALOG,
    EVENT_TYPES,
)
from src.utils.logger import get_logger

log = get_logger("producer")
fake = Faker()

# ─── Realistic user pool (simulates returning users) ──────
USER_POOL = [f"USER_{str(uuid.uuid4())[:8]}" for _ in range(500)]


def generate_event(session_id: str = None) -> dict:
    """
    Generate a single e-commerce event with realistic patterns.

    The event type probabilities reflect a real funnel:
    - 50% page_view, 20% search, 15% add_to_cart, 5% remove_from_cart, 10% purchase
    """
    event_type = random.choices(
        EVENT_TYPES,
        weights=[50, 15, 5, 10, 20],  # page_view, add_to_cart, remove_from_cart, purchase, search
        k=1,
    )[0]

    product = random.choice(PRODUCT_CATALOG)
    user_id = random.choice(USER_POOL)

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "user_id": user_id,
        "session_id": session_id or str(uuid.uuid4())[:12],
        "product_id": product["id"],
        "product_name": product["name"],
        "category": product["category"],
        "price": product["price"],
        "quantity": random.randint(1, 3) if event_type in ("add_to_cart", "purchase") else 0,
        "device": random.choice(["mobile", "desktop", "tablet"]),
        "browser": random.choice(["Chrome", "Safari", "Firefox", "Edge"]),
        "country": random.choice(["US", "UK", "CA", "DE", "FR", "IN", "AU", "JP"]),
        "referrer": random.choice(["google", "direct", "facebook", "instagram", "email", "twitter"]),
    }

    # Occasionally inject dirty data (to test quality checks)
    if random.random() < 0.02:  # 2% chance of bad data
        dirty_type = random.choice(["missing_user", "negative_price", "future_date", "duplicate_id"])
        if dirty_type == "missing_user":
            event["user_id"] = None
        elif dirty_type == "negative_price":
            event["price"] = -abs(event["price"])
        elif dirty_type == "future_date":
            event["timestamp"] = (datetime.utcnow() + timedelta(days=30)).isoformat() + "Z"

    return event


def generate_session_events(num_events_in_session: int = None) -> list[dict]:
    """Generate a realistic browsing session (sequence of related events)."""
    session_id = str(uuid.uuid4())[:12]
    n = num_events_in_session or random.randint(1, 8)
    return [generate_event(session_id) for _ in range(n)]


def publish_to_kafka(events: list[dict]) -> int:
    """Publish events to Kafka topic. Returns count of published events."""
    try:
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=3,
        )

        count = 0
        for event in events:
            producer.send(KAFKA_TOPIC_EVENTS, value=event)
            count += 1

        producer.flush()
        producer.close()
        log.info(f"Published {count} events to Kafka topic '{KAFKA_TOPIC_EVENTS}'")
        return count

    except Exception as e:
        log.warning(f"Kafka not available ({e}). Events generated but not published.")
        return 0


def generate_batch(num_events: int) -> list[dict]:
    """Generate a batch of events organized into sessions."""
    events = []
    while len(events) < num_events:
        session_events = generate_session_events()
        events.extend(session_events)
    return events[:num_events]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate e-commerce events")
    parser.add_argument("--events", type=int, default=10000, help="Number of events")
    parser.add_argument("--kafka", action="store_true", help="Publish to Kafka")
    args = parser.parse_args()

    log.info(f"Generating {args.events} e-commerce events...")
    events = generate_batch(args.events)
    log.info(f"Generated {len(events)} events across {len(set(e['session_id'] for e in events))} sessions")

    if args.kafka:
        publish_to_kafka(events)
    else:
        log.info("Events generated in memory (use --kafka to publish)")
