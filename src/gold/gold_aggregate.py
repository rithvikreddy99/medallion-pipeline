from datetime import datetime

import duckdb
import pandas as pd

from src.utils.config import DUCKDB_PATH, GOLD_PATH, ensure_directories
from src.utils.logger import get_logger

log = get_logger("gold")


def run_gold_aggregations() -> dict:
    """Execute all Gold-layer aggregations using DuckDB SQL."""
    ensure_directories()

    conn = duckdb.connect(str(DUCKDB_PATH))

    # Verify Silver data exists
    tables = [r[0] for r in conn.execute("SHOW TABLES").fetchall()]
    if "silver_events" not in tables:
        log.warning("silver_events table not found. Run silver_transform first.")
        conn.close()
        return {"tables_created": 0}

    silver_count = conn.execute("SELECT COUNT(*) FROM silver_events").fetchone()[0]
    log.info(f"Gold transform starting from {silver_count:,} Silver rows")

    # ── 1. Revenue by Category (Daily) ──────────────────────
    conn.execute("""
        CREATE OR REPLACE TABLE gold_revenue_by_category AS
        SELECT
            CAST(timestamp AS DATE) AS order_date,
            category,
            COUNT(*) AS num_purchases,
            SUM(price * quantity) AS total_revenue,
            AVG(price * quantity) AS avg_order_value,
            COUNT(DISTINCT user_id) AS unique_buyers
        FROM silver_events
        WHERE event_type = 'purchase' AND quantity > 0
        GROUP BY CAST(timestamp AS DATE), category
    """)
    rev_rows = conn.execute("SELECT COUNT(*) FROM gold_revenue_by_category").fetchone()[0]

    # ── 2. Conversion Funnel ────────────────────────────────
    conn.execute("""
        CREATE OR REPLACE TABLE gold_conversion_funnel AS
        WITH funnel AS (
            SELECT
                CAST(timestamp AS DATE) AS event_date,
                COUNT(CASE WHEN event_type = 'page_view' THEN 1 END) AS page_views,
                COUNT(CASE WHEN event_type = 'search' THEN 1 END) AS searches,
                COUNT(CASE WHEN event_type = 'add_to_cart' THEN 1 END) AS add_to_carts,
                COUNT(CASE WHEN event_type = 'remove_from_cart' THEN 1 END) AS remove_from_carts,
                COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) AS purchases,
                COUNT(DISTINCT user_id) AS unique_users,
                COUNT(DISTINCT session_id) AS unique_sessions
            FROM silver_events
            GROUP BY CAST(timestamp AS DATE)
        )
        SELECT
            *,
            ROUND(add_to_carts * 100.0 / NULLIF(page_views, 0), 2) AS view_to_cart_rate,
            ROUND(purchases * 100.0 / NULLIF(add_to_carts, 0), 2) AS cart_to_purchase_rate,
            ROUND(purchases * 100.0 / NULLIF(page_views, 0), 2) AS overall_conversion_rate
        FROM funnel
    """)
    funnel_rows = conn.execute("SELECT COUNT(*) FROM gold_conversion_funnel").fetchone()[0]

    # ── 3. Product Performance ──────────────────────────────
    conn.execute("""
        CREATE OR REPLACE TABLE gold_product_performance AS
        SELECT
            product_id,
            product_name,
            category,
            COUNT(CASE WHEN event_type = 'page_view' THEN 1 END) AS views,
            COUNT(CASE WHEN event_type = 'add_to_cart' THEN 1 END) AS cart_adds,
            COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) AS purchases,
            SUM(CASE WHEN event_type = 'purchase' THEN price * quantity ELSE 0 END) AS total_revenue,
            ROUND(
                COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) * 100.0 /
                NULLIF(COUNT(CASE WHEN event_type = 'page_view' THEN 1 END), 0), 2
            ) AS conversion_rate
        FROM silver_events
        GROUP BY product_id, product_name, category
    """)
    prod_rows = conn.execute("SELECT COUNT(*) FROM gold_product_performance").fetchone()[0]

    # ── 4. Hourly Traffic Patterns ──────────────────────────
    conn.execute("""
        CREATE OR REPLACE TABLE gold_hourly_traffic AS
        SELECT
            EXTRACT(HOUR FROM timestamp) AS hour_of_day,
            COUNT(*) AS total_events,
            COUNT(DISTINCT user_id) AS unique_users,
            COUNT(DISTINCT session_id) AS unique_sessions,
            COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) AS purchases,
            SUM(CASE WHEN event_type = 'purchase' THEN price * quantity ELSE 0 END) AS hourly_revenue
        FROM silver_events
        GROUP BY EXTRACT(HOUR FROM timestamp)
    """)
    hourly_rows = conn.execute("SELECT COUNT(*) FROM gold_hourly_traffic").fetchone()[0]

    # ── 5. User Session Summary ─────────────────────────────
    conn.execute("""
        CREATE OR REPLACE TABLE gold_user_sessions AS
        SELECT
            user_id,
            COUNT(DISTINCT session_id) AS total_sessions,
            COUNT(*) AS total_events,
            COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) AS total_purchases,
            SUM(CASE WHEN event_type = 'purchase' THEN price * quantity ELSE 0 END) AS lifetime_revenue,
            MIN(timestamp) AS first_seen,
            MAX(timestamp) AS last_seen,
            device,
            country
        FROM silver_events
        GROUP BY user_id, device, country
    """)
    user_rows = conn.execute("SELECT COUNT(*) FROM gold_user_sessions").fetchone()[0]

    # ── 6. Pipeline metadata (FIXED) ────────────────────────
    conn.execute("""
        CREATE OR REPLACE TABLE gold_pipeline_metadata AS
        SELECT
            'gold' AS layer,
            CURRENT_TIMESTAMP AS processed_at,
            (SELECT COUNT(*) FROM silver_events) AS silver_input_rows,
            (SELECT COUNT(*) FROM gold_revenue_by_category) AS revenue_rows,
            (SELECT COUNT(*) FROM gold_conversion_funnel) AS funnel_rows,
            (SELECT COUNT(*) FROM gold_product_performance) AS product_rows,
            (SELECT COUNT(*) FROM gold_hourly_traffic) AS traffic_rows,
            (SELECT COUNT(*) FROM gold_user_sessions) AS user_rows
        FROM (SELECT 1)
    """)

    # Export Gold tables
    for table in [
        "gold_revenue_by_category",
        "gold_conversion_funnel",
        "gold_product_performance",
        "gold_hourly_traffic",
        "gold_user_sessions",
    ]:
        df = conn.execute(f"SELECT * FROM {table}").fetchdf()
        df.to_parquet(GOLD_PATH / f"{table}.parquet", index=False)

    conn.close()

    stats = {
        "tables_created": 5,
        "revenue_rows": rev_rows,
        "funnel_rows": funnel_rows,
        "product_rows": prod_rows,
        "hourly_rows": hourly_rows,
        "user_rows": user_rows,
    }

    log.info("=" * 60)
    log.info(f"GOLD COMPLETE: {stats['tables_created']} tables created")
    log.info("=" * 60)

    return stats


if __name__ == "__main__":
    stats = run_gold_aggregations()
    print(f"\n✅ Gold Layer Complete:")
    print(f"   Tables created:    {stats['tables_created']}")