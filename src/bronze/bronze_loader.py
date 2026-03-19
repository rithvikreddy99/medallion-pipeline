"""
Bronze Loader — Generates e-commerce events and writes directly to Bronze layer.

Local mode that doesn't require Kafka. Generates realistic events and writes
them as timestamped Parquet files in the Bronze directory.

Usage:
    python -m src.bronze.bronze_loader --events 10000
"""

import argparse
from datetime import datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.producer import generate_batch
from src.utils.config import BRONZE_PATH, BATCH_SIZE, ensure_directories
from src.utils.logger import get_logger

log = get_logger("bronze")


def load_events_to_bronze(num_events: int) -> dict:
    """
    Generate events and write to Bronze layer as Parquet files.

    Returns dict with stats: total_events, num_batches, files_written, etc.
    """
    ensure_directories()

    log.info(f"Generating {num_events} e-commerce events...")
    all_events = generate_batch(num_events)

    files_written = []
    batch_num = 0

    for i in range(0, len(all_events), BATCH_SIZE):
        batch = all_events[i : i + BATCH_SIZE]

        # Add ingestion metadata
        for event in batch:
            event["_ingested_at"] = datetime.utcnow().isoformat()
            event["_source"] = "direct_load"
            event["_batch_id"] = batch_num

        df = pd.DataFrame(batch)
        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        filename = f"events_{timestamp}_batch{batch_num:04d}.parquet"
        filepath = BRONZE_PATH / filename

        table = pa.Table.from_pandas(df)
        pq.write_table(table, filepath, compression="snappy")

        files_written.append(str(filepath))
        batch_num += 1

    stats = {
        "total_events": len(all_events),
        "num_batches": batch_num,
        "files_written": files_written,
        "unique_users": len(set(e["user_id"] for e in all_events if e.get("user_id"))),
        "unique_sessions": len(set(e["session_id"] for e in all_events)),
    }

    log.info(
        f"Bronze complete: {stats['total_events']} events → "
        f"{stats['num_batches']} files | "
        f"{stats['unique_users']} users, {stats['unique_sessions']} sessions"
    )
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load events to Bronze layer")
    parser.add_argument("--events", type=int, default=10000)
    args = parser.parse_args()

    stats = load_events_to_bronze(args.events)
    print(f"\n✅ Bronze Layer Complete:")
    print(f"   Events:   {stats['total_events']:,}")
    print(f"   Batches:  {stats['num_batches']}")
    print(f"   Users:    {stats['unique_users']}")
    print(f"   Sessions: {stats['unique_sessions']}")
