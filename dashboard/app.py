"""
Streamlit Dashboard — Real-time pipeline health & business metrics.

Displays:
- Pipeline health (row counts, freshness, quality scores)
- Revenue by category
- Conversion funnel
- Product performance
- Hourly traffic patterns

Usage:
    streamlit run dashboard/app.py
"""

import sys
from pathlib import Path

import streamlit as st
import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

sys.path.insert(0, str(Path(__file__).parent.parent))
from src.utils.config import DUCKDB_PATH, BRONZE_PATH

# ─── Page Config ────────────────────────────────────────────
st.set_page_config(
    page_title="Medallion Pipeline Dashboard",
    page_icon="🏗️",
    layout="wide",
)

st.title("🏗️ Medallion Pipeline Dashboard")
st.markdown("Real-time monitoring for the Bronze → Silver → Gold data pipeline")
st.divider()


def get_connection():
    """Get a read-only DuckDB connection."""
    try:
        return duckdb.connect(str(DUCKDB_PATH), read_only=True)
    except Exception as e:
        st.error(f"Cannot connect to database: {e}")
        st.info("Run the pipeline first: `python scripts/run_pipeline.py`")
        st.stop()


def safe_query(conn, query: str) -> pd.DataFrame:
    """Execute query and return DataFrame, handling errors gracefully."""
    try:
        return conn.execute(query).fetchdf()
    except Exception as e:
        st.warning(f"Query failed: {e}")
        return pd.DataFrame()


# ─── Pipeline Health ────────────────────────────────────────
st.header("📊 Pipeline Health")

conn = get_connection()

col1, col2, col3, col4 = st.columns(4)

# Bronze count
bronze_files = list(BRONZE_PATH.glob("*.parquet"))
bronze_count = sum(len(pd.read_parquet(f)) for f in bronze_files) if bronze_files else 0
col1.metric("Bronze Events", f"{bronze_count:,}", help="Raw events in Parquet files")

# Silver count
silver_df = safe_query(conn, "SELECT COUNT(*) AS cnt FROM silver_events")
silver_count = int(silver_df["cnt"].iloc[0]) if not silver_df.empty else 0
col2.metric("Silver Rows", f"{silver_count:,}", help="Cleaned & validated records")

# Quarantine
quarantine_df = safe_query(conn, "SELECT COUNT(*) AS cnt FROM quarantine_events")
quarantine_count = int(quarantine_df["cnt"].iloc[0]) if not quarantine_df.empty else 0
col3.metric("Quarantined", f"{quarantine_count:,}", help="Records that failed validation")

# Quality score
quality_rate = round((silver_count / bronze_count * 100), 1) if bronze_count > 0 else 0
col4.metric("Quality Rate", f"{quality_rate}%", help="Silver / Bronze pass-through rate")

st.divider()

# ─── Revenue by Category ───────────────────────────────────
st.header("💰 Revenue by Category")

revenue_df = safe_query(conn, """
    SELECT category, SUM(total_revenue) AS revenue, SUM(num_purchases) AS purchases
    FROM gold_revenue_by_category
    GROUP BY category
    ORDER BY revenue DESC
""")

if not revenue_df.empty:
    col_a, col_b = st.columns(2)

    with col_a:
        fig = px.bar(
            revenue_df, x="category", y="revenue",
            color="revenue", color_continuous_scale="Blues",
            title="Total Revenue by Category",
            labels={"revenue": "Revenue ($)", "category": "Category"},
        )
        fig.update_layout(showlegend=False, coloraxis_showscale=False)
        st.plotly_chart(fig, use_container_width=True)

    with col_b:
        fig = px.pie(
            revenue_df, names="category", values="revenue",
            title="Revenue Distribution",
            hole=0.4,
        )
        st.plotly_chart(fig, use_container_width=True)
else:
    st.info("No revenue data available yet.")

st.divider()

# ─── Conversion Funnel ─────────────────────────────────────
st.header("🔄 Conversion Funnel")

funnel_df = safe_query(conn, """
    SELECT
        SUM(page_views) AS page_views,
        SUM(searches) AS searches,
        SUM(add_to_carts) AS add_to_carts,
        SUM(purchases) AS purchases
    FROM gold_conversion_funnel
""")

if not funnel_df.empty:
    funnel_data = pd.DataFrame({
        "Stage": ["Page Views", "Searches", "Add to Cart", "Purchases"],
        "Count": [
            int(funnel_df["page_views"].iloc[0]),
            int(funnel_df["searches"].iloc[0]),
            int(funnel_df["add_to_carts"].iloc[0]),
            int(funnel_df["purchases"].iloc[0]),
        ],
    })

    col_c, col_d = st.columns(2)

    with col_c:
        fig = go.Figure(go.Funnel(
            y=funnel_data["Stage"],
            x=funnel_data["Count"],
            textinfo="value+percent initial",
            marker=dict(color=["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728"]),
        ))
        fig.update_layout(title="E-Commerce Conversion Funnel")
        st.plotly_chart(fig, use_container_width=True)

    with col_d:
        rates_df = safe_query(conn, """
            SELECT
                ROUND(AVG(view_to_cart_rate), 2) AS view_to_cart,
                ROUND(AVG(cart_to_purchase_rate), 2) AS cart_to_purchase,
                ROUND(AVG(overall_conversion_rate), 2) AS overall
            FROM gold_conversion_funnel
        """)
        if not rates_df.empty:
            st.subheader("Conversion Rates")
            st.metric("View → Cart", f"{rates_df['view_to_cart'].iloc[0]}%")
            st.metric("Cart → Purchase", f"{rates_df['cart_to_purchase'].iloc[0]}%")
            st.metric("Overall Conversion", f"{rates_df['overall'].iloc[0]}%")

st.divider()

# ─── Product Performance ───────────────────────────────────
st.header("🏆 Product Performance")

product_df = safe_query(conn, """
    SELECT product_name, category, views, cart_adds, purchases,
           ROUND(total_revenue, 2) AS total_revenue, conversion_rate
    FROM gold_product_performance
    ORDER BY total_revenue DESC
    LIMIT 15
""")

if not product_df.empty:
    col_e, col_f = st.columns(2)

    with col_e:
        fig = px.bar(
            product_df.head(10), x="total_revenue", y="product_name",
            orientation="h", color="category",
            title="Top 10 Products by Revenue",
            labels={"total_revenue": "Revenue ($)", "product_name": "Product"},
        )
        fig.update_layout(yaxis=dict(autorange="reversed"))
        st.plotly_chart(fig, use_container_width=True)

    with col_f:
        st.subheader("Product Details")
        st.dataframe(
            product_df[["product_name", "views", "purchases", "total_revenue", "conversion_rate"]],
            use_container_width=True,
            hide_index=True,
        )

st.divider()

# ─── Hourly Traffic ─────────────────────────────────────────
st.header("⏰ Hourly Traffic Patterns")

hourly_df = safe_query(conn, "SELECT * FROM gold_hourly_traffic ORDER BY hour_of_day")

if not hourly_df.empty:
    fig = px.line(
        hourly_df, x="hour_of_day", y=["total_events", "unique_users", "purchases"],
        title="Events, Users & Purchases by Hour of Day",
        labels={"hour_of_day": "Hour (UTC)", "value": "Count", "variable": "Metric"},
        markers=True,
    )
    st.plotly_chart(fig, use_container_width=True)

st.divider()

# ─── Data Quality Summary ──────────────────────────────────
st.header("🔍 Data Quality Summary")

col_g, col_h = st.columns(2)

with col_g:
    st.subheader("Layer Row Counts")
    layer_data = pd.DataFrame({
        "Layer": ["Bronze (Raw)", "Silver (Clean)", "Gold (Aggregated)", "Quarantined"],
        "Rows": [bronze_count, silver_count, "-", quarantine_count],
    })
    st.dataframe(layer_data, use_container_width=True, hide_index=True)

with col_h:
    st.subheader("Event Type Distribution")
    type_df = safe_query(conn, """
        SELECT event_type, COUNT(*) AS count
        FROM silver_events
        GROUP BY event_type
        ORDER BY count DESC
    """)
    if not type_df.empty:
        fig = px.pie(type_df, names="event_type", values="count", hole=0.3)
        st.plotly_chart(fig, use_container_width=True)

conn.close()

# ─── Footer ─────────────────────────────────────────────────
st.divider()
st.caption("Medallion Pipeline Dashboard | Built with Streamlit + DuckDB + Plotly")
