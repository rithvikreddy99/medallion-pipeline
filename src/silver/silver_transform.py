"""
Silver Transform — Cleans, validates, and deduplicates Bronze data into Silver layer.

Transformations applied:
1. Read all Bronze Parquet files
2. Cast columns to correct types (timestamps, decimals, enums)
3. Remove duplicates by event_id
4. Handle nulls (fill defaults, quarantine bad records)
5. Validate value ranges (price > 0, valid event types, etc.)
6. Write clean data to DuckDB Silver tables

Usage:
    python -m src.silver.silver_transform
"""

import argparse
from datetime import datetime
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow.parquet as pq

from src.utils.config import (
    BRONZE_PATH, SILVER_PATH, DUCKDB_PATH,
    EVENT_TYPES, ensure_directories,
)
from src.utils.logger import get_logger

log = get_logger("silver")


def read_bronze_data() -> pd.DataFrame:
    """Read all Parquet files from Bronze layer into a single DataFrame."""
    parquet_files = sorted(BRONZE_PATH.glob("*.parquet"))

    if not parquet_files:
        log.warning("No Parquet files found in Bronze layer")
        return pd.DataFrame()

    log.info(f"Reading {len(parquet_files)} Bronze files...")
    dfs = [pq.read_table(f).to_pandas() for f in parquet_files]
    df = pd.concat(dfs, ignore_index=True)
    log.info(f"Bronze raw: {len(df):,} rows from {len(parquet_files)} files")
    return df


def clean_and_validate(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Clean and validate Bronze data. Returns (clean_df, quarantine_df).

    Quarantined records are those that fail validation rules.
    """
    initial_count = len(df)
    quarantine_reasons = []

    # ── 1. Deduplicate by event_id ──────────────────────────
    before_dedup = len(df)
    df = df.drop_duplicates(subset=["event_id"], keep="first")
    dupes_removed = before_dedup - len(df)
    log.info(f"Deduplication: removed {dupes_removed:,} duplicates")

    # ── 2. Type casting ─────────────────────────────────────
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)
    df["price"] = pd.to_numeric(df["price"], errors="coerce")
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce").fillna(0).astype(int)

    # ── 3. Identify bad records ─────────────────────────────
    # Null user_id
    mask_null_user = df["user_id"].isna()
    if mask_null_user.any():
        quarantine_reasons.append(("null_user_id", df[mask_null_user].copy()))

    # Negative prices
    mask_neg_price = df["price"] < 0
    if mask_neg_price.any():
        quarantine_reasons.append(("negative_price", df[mask_neg_price].copy()))

    # Future timestamps (more than 1 hour ahead)
    now = pd.Timestamp.now(tz="UTC")
    mask_future = df["timestamp"] > now + pd.Timedelta(hours=1)
    if mask_future.any():
        quarantine_reasons.append(("future_timestamp", df[mask_future].copy()))

    # Invalid event types
    mask_bad_event = ~df["event_type"].isin(EVENT_TYPES)
    if mask_bad_event.any():
        quarantine_reasons.append(("invalid_event_type", df[mask_bad_event].copy()))

    # Null timestamps (failed parsing)
    mask_null_ts = df["timestamp"].isna()
    if mask_null_ts.any():
        quarantine_reasons.append(("null_timestamp", df[mask_null_ts].copy()))

    # ── 4. Build quarantine DataFrame ───────────────────────
    quarantine_dfs = []
    for reason, bad_df in quarantine_reasons:
        bad_df = bad_df.copy()
        bad_df["_quarantine_reason"] = reason
        bad_df["_quarantined_at"] = datetime.utcnow().isoformat()
        quarantine_dfs.append(bad_df)

    quarantine_df = pd.concat(quarantine_dfs, ignore_index=True) if quarantine_dfs else pd.DataFrame()

    # ── 5. Remove quarantined records from clean set ────────
    bad_ids = set()
    for _, bad_df in quarantine_reasons:
        bad_ids.update(bad_df["event_id"].tolist())

    clean_df = df[~df["event_id"].isin(bad_ids)].copy()

    # ── 6. Fill defaults for optional fields ────────────────
    clean_df["quantity"] = clean_df["quantity"].fillna(0)
    clean_df["referrer"] = clean_df["referrer"].fillna("unknown")
    clean_df["device"] = clean_df["device"].fillna("unknown")
    clean_df["browser"] = clean_df["browser"].fillna("unknown")
    clean_df["country"] = clean_df["country"].fillna("unknown")

    # ── 7. Add Silver metadata ──────────────────────────────
    clean_df["_processed_at"] = datetime.utcnow().isoformat()
    clean_df["_layer"] = "silver"

    log.info(
        f"Validation: {initial_count:,} raw → "
        f"{len(clean_df):,} clean + {len(quarantine_df):,} quarantined"
    )

    return clean_df, quarantine_df


def write_to_duckdb(clean_df: pd.DataFrame, quarantine_df: pd.DataFrame) -> dict:
    """Write clean and quarantine data to DuckDB Silver tables."""
    ensure_directories()

    conn = duckdb.connect(str(DUCKDB_PATH))

    # Write clean Silver table
    conn.execute("DROP TABLE IF EXISTS silver_events")
    conn.execute("CREATE TABLE silver_events AS SELECT * FROM clean_df")

    silver_count = conn.execute("SELECT COUNT(*) FROM silver_events").fetchone()[0]
    log.info(f"Silver table: {silver_count:,} rows written to DuckDB")

    # Write quarantine table
    if not quarantine_df.empty:
        conn.execute("DROP TABLE IF EXISTS quarantine_events")
        conn.execute("CREATE TABLE quarantine_events AS SELECT * FROM quarantine_df")
        quarantine_count = conn.execute("SELECT COUNT(*) FROM quarantine_events").fetchone()[0]
        log.info(f"Quarantine table: {quarantine_count:,} rows")
    else:
        quarantine_count = 0
        log.info("No quarantined records")

    # Also write as Parquet for downstream tools
    clean_df.to_parquet(SILVER_PATH / "silver_events.parquet", index=False)

    conn.close()

    return {
        "silver_rows": silver_count,
        "quarantine_rows": quarantine_count,
        "output_path": str(DUCKDB_PATH),
    }


def run_silver_transform() -> dict:
    """Execute full Silver transformation pipeline."""
    log.info("=" * 60)
    log.info("SILVER TRANSFORM: Starting Bronze → Silver")
    log.info("=" * 60)

    # Read Bronze
    bronze_df = read_bronze_data()
    if bronze_df.empty:
        log.warning("No Bronze data found. Run bronze_loader first.")
        return {"silver_rows": 0, "quarantine_rows": 0}

    # Clean & validate
    clean_df, quarantine_df = clean_and_validate(bronze_df)

    # Write to DuckDB
    stats = write_to_duckdb(clean_df, quarantine_df)

    log.info("=" * 60)
    log.info(f"SILVER COMPLETE: {stats['silver_rows']:,} clean rows")
    log.info("=" * 60)

    return stats


if __name__ == "__main__":
    stats = run_silver_transform()
    print(f"\n✅ Silver Layer Complete:")
    print(f"   Clean rows:      {stats['silver_rows']:,}")
    print(f"   Quarantined:     {stats['quarantine_rows']:,}")
    print(f"   Database:        {stats.get('output_path', 'N/A')}")
