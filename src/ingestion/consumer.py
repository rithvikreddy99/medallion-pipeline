"""
Kafka Consumer — Reads events from Kafka and writes to Bronze layer as Parquet.

Consumes messages in micro-batches, writes them to timestamped Parquet files.
Supports graceful shutdown and offset management.

Usage:
    python -m src.ingestion.consumer --duration 30
"""

import json
import argparse
import time
from datetime import datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.utils.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_EVENTS,
    KAFKA_CONSUMER_GROUP,
    BRONZE_PATH,
    BATCH_SIZE,
    ensure_directories,
)
from src.utils.logger import get_logger

log = get_logger("consumer")


def write_bronze_parquet(events: list[dict], batch_num: int) -> str:
    """Write a batch of raw events to Bronze layer as Parquet."""
    # Add ingestion metadata
    for event in events:
        event["_ingested_at"] = datetime.utcnow().isoformat()
        event["_source"] = "kafka"
        event["_batch_id"] = batch_num

    df = pd.DataFrame(events)
    timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    filename = f"events_{timestamp}_batch{batch_num:04d}.parquet"
    filepath = BRONZE_PATH / filename

    table = pa.Table.from_pandas(df)
    pq.write_table(table, filepath, compression="snappy")

    log.info(f"Bronze: Wrote {len(events)} events → {filename}")
    return str(filepath)


def consume_from_kafka(duration_seconds: int = 30):
    """Consume events from Kafka and write to Bronze."""
    try:
        from kafka import KafkaConsumer

        consumer = KafkaConsumer(
            KAFKA_TOPIC_EVENTS,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=KAFKA_CONSUMER_GROUP,
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=5000,
        )

        ensure_directories()
        batch = []
        batch_num = 0
        start_time = time.time()

        log.info(f"Consuming from Kafka for {duration_seconds}s...")

        for message in consumer:
            batch.append(message.value)

            if len(batch) >= BATCH_SIZE:
                write_bronze_parquet(batch, batch_num)
                batch_num += 1
                batch = []

            if time.time() - start_time > duration_seconds:
                break

        # Write remaining events
        if batch:
            write_bronze_parquet(batch, batch_num)

        consumer.close()
        log.info(f"Consumer finished. Wrote {batch_num + 1} batches to Bronze.")

    except Exception as e:
        log.error(f"Kafka consumer failed: {e}")
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Consume Kafka events to Bronze")
    parser.add_argument("--duration", type=int, default=30, help="Seconds to consume")
    args = parser.parse_args()
    consume_from_kafka(args.duration)
