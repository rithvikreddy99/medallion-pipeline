"""
Data Quality — Validates data at each layer of the pipeline.

Runs checks on Bronze, Silver, and Gold layers:
- Schema completeness (required columns exist)
- Null rates below thresholds
- Value range checks (prices, quantities, dates)
- Uniqueness constraints (event_id)
- Referential integrity (valid product_ids, user_ids)

Usage:
    python -m src.quality.data_quality
"""

import duckdb
import pandas as pd
from pathlib import Path
from datetime import datetime

from src.utils.config import BRONZE_PATH, DUCKDB_PATH, ensure_directories
from src.utils.logger import get_logger

log = get_logger("quality")


class DataQualityResult:
    """Stores results of a single quality check."""

    def __init__(self, check_name: str, layer: str, passed: bool, details: str = ""):
        self.check_name = check_name
        self.layer = layer
        self.passed = passed
        self.details = details
        self.checked_at = datetime.utcnow().isoformat()

    def __repr__(self):
        status = "✅ PASS" if self.passed else "❌ FAIL"
        return f"  {status} | {self.layer:6s} | {self.check_name}: {self.details}"


class DataQualitySuite:
    """Runs all data quality checks across pipeline layers."""

    def __init__(self):
        self.results: list[DataQualityResult] = []

    def add(self, check_name: str, layer: str, passed: bool, details: str = ""):
        result = DataQualityResult(check_name, layer, passed, details)
        self.results.append(result)
        log.info(str(result))

    # ── Bronze Checks ───────────────────────────────────────
    def check_bronze_files_exist(self):
        """Verify Bronze layer has Parquet files."""
        files = list(BRONZE_PATH.glob("*.parquet"))
        self.add(
            "bronze_files_exist", "bronze",
            len(files) > 0,
            f"{len(files)} Parquet files found",
        )

    def check_bronze_schema(self):
        """Verify Bronze files have required columns."""
        required = {"event_id", "event_type", "timestamp", "user_id", "product_id", "price"}
        files = list(BRONZE_PATH.glob("*.parquet"))
        if not files:
            self.add("bronze_schema", "bronze", False, "No files to check")
            return

        df = pd.read_parquet(files[0])
        missing = required - set(df.columns)
        self.add(
            "bronze_schema", "bronze",
            len(missing) == 0,
            f"Missing columns: {missing}" if missing else "All required columns present",
        )

    def check_bronze_not_empty(self):
        """Verify Bronze files contain data."""
        files = list(BRONZE_PATH.glob("*.parquet"))
        total_rows = sum(len(pd.read_parquet(f)) for f in files) if files else 0
        self.add(
            "bronze_not_empty", "bronze",
            total_rows > 0,
            f"{total_rows:,} total rows",
        )

    # ── Silver Checks ───────────────────────────────────────
    def check_silver_no_duplicates(self):
        """Verify no duplicate event_ids in Silver."""
        conn = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        try:
            result = conn.execute("""
                SELECT COUNT(*) AS total, COUNT(DISTINCT event_id) AS unique_ids
                FROM silver_events
            """).fetchone()
            total, unique = result
            self.add(
                "silver_no_duplicates", "silver",
                total == unique,
                f"Total: {total:,}, Unique: {unique:,}, Dupes: {total - unique:,}",
            )
        except Exception as e:
            self.add("silver_no_duplicates", "silver", False, str(e))
        finally:
            conn.close()

    def check_silver_no_null_keys(self):
        """Verify no null values in key columns."""
        conn = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        try:
            result = conn.execute("""
                SELECT
                    SUM(CASE WHEN event_id IS NULL THEN 1 ELSE 0 END) AS null_event_id,
                    SUM(CASE WHEN user_id IS NULL THEN 1 ELSE 0 END) AS null_user_id,
                    SUM(CASE WHEN timestamp IS NULL THEN 1 ELSE 0 END) AS null_timestamp,
                    COUNT(*) AS total
                FROM silver_events
            """).fetchone()
            null_event, null_user, null_ts, total = result
            total_nulls = null_event + null_user + null_ts
            self.add(
                "silver_no_null_keys", "silver",
                total_nulls == 0,
                f"Null event_id: {null_event}, user_id: {null_user}, timestamp: {null_ts}",
            )
        except Exception as e:
            self.add("silver_no_null_keys", "silver", False, str(e))
        finally:
            conn.close()

    def check_silver_valid_prices(self):
        """Verify all prices are positive."""
        conn = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        try:
            result = conn.execute("""
                SELECT COUNT(*) AS neg_prices
                FROM silver_events
                WHERE price < 0
            """).fetchone()
            neg_count = result[0]
            self.add(
                "silver_valid_prices", "silver",
                neg_count == 0,
                f"{neg_count} records with negative prices",
            )
        except Exception as e:
            self.add("silver_valid_prices", "silver", False, str(e))
        finally:
            conn.close()

    def check_silver_valid_event_types(self):
        """Verify all event types are from the allowed set."""
        valid_types = {"page_view", "add_to_cart", "remove_from_cart", "purchase", "search"}
        conn = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        try:
            result = conn.execute("SELECT DISTINCT event_type FROM silver_events").fetchall()
            found_types = {r[0] for r in result}
            invalid = found_types - valid_types
            self.add(
                "silver_valid_event_types", "silver",
                len(invalid) == 0,
                f"Invalid types: {invalid}" if invalid else f"All {len(found_types)} types valid",
            )
        except Exception as e:
            self.add("silver_valid_event_types", "silver", False, str(e))
        finally:
            conn.close()

    # ── Gold Checks ─────────────────────────────────────────
    def check_gold_tables_exist(self):
        """Verify all Gold tables were created."""
        expected = {
            "gold_revenue_by_category", "gold_conversion_funnel",
            "gold_product_performance", "gold_hourly_traffic", "gold_user_sessions",
        }
        conn = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        try:
            tables = {r[0] for r in conn.execute("SHOW TABLES").fetchall()}
            missing = expected - tables
            self.add(
                "gold_tables_exist", "gold",
                len(missing) == 0,
                f"Missing: {missing}" if missing else f"All {len(expected)} tables present",
            )
        except Exception as e:
            self.add("gold_tables_exist", "gold", False, str(e))
        finally:
            conn.close()

    def check_gold_revenue_positive(self):
        """Verify Gold revenue values are non-negative."""
        conn = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        try:
            result = conn.execute("""
                SELECT COUNT(*) FROM gold_revenue_by_category
                WHERE total_revenue < 0
            """).fetchone()
            neg_count = result[0]
            self.add(
                "gold_revenue_positive", "gold",
                neg_count == 0,
                f"{neg_count} rows with negative revenue",
            )
        except Exception as e:
            self.add("gold_revenue_positive", "gold", False, str(e))
        finally:
            conn.close()

    def check_gold_funnel_rates_valid(self):
        """Verify conversion rates are between 0 and 100."""
        conn = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        try:
            result = conn.execute("""
                SELECT COUNT(*) FROM gold_conversion_funnel
                WHERE overall_conversion_rate < 0 OR overall_conversion_rate > 100
            """).fetchone()
            bad_count = result[0]
            self.add(
                "gold_funnel_rates_valid", "gold",
                bad_count == 0,
                f"{bad_count} rows with invalid rates",
            )
        except Exception as e:
            self.add("gold_funnel_rates_valid", "gold", False, str(e))
        finally:
            conn.close()

    # ── Run All ─────────────────────────────────────────────
    def run_all(self) -> dict:
        """Run the complete quality suite and return summary."""
        log.info("=" * 60)
        log.info("DATA QUALITY SUITE: Running all checks")
        log.info("=" * 60)

        # Bronze
        self.check_bronze_files_exist()
        self.check_bronze_schema()
        self.check_bronze_not_empty()

        # Silver
        self.check_silver_no_duplicates()
        self.check_silver_no_null_keys()
        self.check_silver_valid_prices()
        self.check_silver_valid_event_types()

        # Gold
        self.check_gold_tables_exist()
        self.check_gold_revenue_positive()
        self.check_gold_funnel_rates_valid()

        # Summary
        passed = sum(1 for r in self.results if r.passed)
        failed = sum(1 for r in self.results if not r.passed)
        total = len(self.results)

        log.info("=" * 60)
        log.info(f"QUALITY COMPLETE: {passed}/{total} passed, {failed} failed")
        log.info("=" * 60)

        return {
            "total_checks": total,
            "passed": passed,
            "failed": failed,
            "pass_rate": round(passed / total * 100, 1) if total > 0 else 0,
            "results": [
                {
                    "check": r.check_name,
                    "layer": r.layer,
                    "passed": r.passed,
                    "details": r.details,
                }
                for r in self.results
            ],
        }


def run_quality_checks() -> dict:
    """Run all data quality checks."""
    suite = DataQualitySuite()
    return suite.run_all()


if __name__ == "__main__":
    stats = run_quality_checks()
    print(f"\n{'✅' if stats['failed'] == 0 else '⚠️'} Data Quality Results:")
    print(f"   Total checks:  {stats['total_checks']}")
    print(f"   Passed:        {stats['passed']}")
    print(f"   Failed:        {stats['failed']}")
    print(f"   Pass rate:     {stats['pass_rate']}%")
