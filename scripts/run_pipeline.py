"""
Pipeline Runner — Executes the full Medallion pipeline end-to-end.

Usage:
    python scripts/run_pipeline.py
    python scripts/run_pipeline.py --events 50000
"""

import sys
import time
import argparse
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.logger import get_logger
from src.utils.config import ensure_directories

log = get_logger("pipeline")


def run_full_pipeline(num_events: int = 10000) -> dict:
    """Execute the complete Medallion pipeline."""
    start_time = time.time()
    results = {}

    print("\n" + "=" * 70)
    print("  MEDALLION PIPELINE — Full Execution")
    print("=" * 70)

    ensure_directories()

    # Step 1: Bronze
    print("\n STEP 1/4: Bronze Layer (Generating Events -> Parquet)")
    print("-" * 50)
    from src.bronze.bronze_loader import load_events_to_bronze
    bronze_stats = load_events_to_bronze(num_events)
    results["bronze"] = bronze_stats
    print(f"   Done: {bronze_stats['total_events']:,} events -> {bronze_stats['num_batches']} files")

    # Step 2: Silver
    print("\n STEP 2/4: Silver Layer (Clean -> Validate -> Dedupe)")
    print("-" * 50)
    from src.silver.silver_transform import run_silver_transform
    silver_stats = run_silver_transform()
    results["silver"] = silver_stats
    print(f"   Done: {silver_stats['silver_rows']:,} clean rows, {silver_stats['quarantine_rows']:,} quarantined")

    # Step 3: Gold
    print("\n STEP 3/4: Gold Layer (Business Aggregations)")
    print("-" * 50)
    from src.gold.gold_aggregate import run_gold_aggregations
    gold_stats = run_gold_aggregations()
    results["gold"] = gold_stats
    print(f"   Done: {gold_stats['tables_created']} Gold tables created")

    # Step 4: Quality
    print("\n STEP 4/4: Data Quality Checks")
    print("-" * 50)
    from src.quality.data_quality import run_quality_checks
    quality_stats = run_quality_checks()
    results["quality"] = quality_stats
    print(f"   Done: {quality_stats['passed']}/{quality_stats['total_checks']} checks passed")

    elapsed = time.time() - start_time

    print("\n" + "=" * 70)
    print("  PIPELINE COMPLETE")
    print("=" * 70)
    print(f"""
   Bronze:    {bronze_stats['total_events']:>8,} events ingested
   Silver:    {silver_stats['silver_rows']:>8,} clean rows
   Gold:      {gold_stats['tables_created']:>8} tables created
   Quality:   {quality_stats['passed']:>8}/{quality_stats['total_checks']} checks passed
   Duration:  {elapsed:>8.1f}s

   Launch dashboard:  streamlit run dashboard/app.py
   Database:          data/warehouse.duckdb
    """)

    results["elapsed_seconds"] = round(elapsed, 1)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run full Medallion pipeline")
    parser.add_argument("--events", type=int, default=10000, help="Number of events")
    args = parser.parse_args()
    run_full_pipeline(args.events)
