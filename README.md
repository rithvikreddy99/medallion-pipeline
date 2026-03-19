# 🏗️ Real-Time E-Commerce Data Pipeline (Medallion Architecture)

A production-style data engineering pipeline that ingests streaming e-commerce events through Apache Kafka, processes them through Bronze → Silver → Gold layers using Python and dbt, validates data quality with Great Expectations, and visualizes results in a Streamlit dashboard.

![Python](https://img.shields.io/badge/Python-3.10+-blue?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?logo=apachekafka&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?logo=dbt&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-FFF000?logo=duckdb&logoColor=black)

---

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Setup & Installation](#setup--installation)
- [Running the Pipeline](#running-the-pipeline)
- [Data Quality](#data-quality)
- [Dashboard](#dashboard)
- [Key Design Decisions](#key-design-decisions)
- [Future Improvements](#future-improvements)

---

## Overview

### Problem
E-commerce platforms generate millions of raw events daily — page views, cart actions, purchases, and user sessions. This raw data is messy, inconsistent, and unusable for analytics without a structured processing pipeline.

### Solution
This project implements the **Medallion Architecture** (Bronze → Silver → Gold):

| Layer | Purpose | Format |
|-------|---------|--------|
| **Bronze** | Raw event ingestion, append-only | Parquet files |
| **Silver** | Cleaned, validated, deduplicated, typed | DuckDB tables |
| **Gold** | Business-ready aggregations and KPIs | DuckDB tables |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                             │
│  [Clickstream]  [Transactions]  [Products]  [User Events]       │
└──────┬──────────────┬──────────────┬──────────────┬─────────────┘
       │              │              │              │
       ▼              ▼              ▼              ▼
┌─────────────────────────────────────────────────────────────────┐
│                    APACHE KAFKA                                  │
│              (Topics: events, transactions)                       │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│  BRONZE LAYER — Raw Parquet, append-only, schema-on-read         │
└──────────────────────────┬──────────────────────────────────────┘
                           │  Python: validate, clean, dedupe
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│  SILVER LAYER — Typed columns, deduped, null-handled             │
└──────────────────────────┬──────────────────────────────────────┘
                           │  dbt: aggregate, model
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│  GOLD LAYER — Star schema, KPIs, business metrics                │
└─────────────────────────────────────────────────────────────────┘
         │                              │
         ▼                              ▼
   [Streamlit Dashboard]         [Airflow Orchestration]
```

---

## Tech Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Streaming | Apache Kafka + Zookeeper | Real-time event ingestion |
| Storage | DuckDB + Parquet | Lightweight analytical database |
| Transformation | Python + dbt-duckdb | Data cleaning & business modeling |
| Quality | Great Expectations | Automated data validation |
| Orchestration | Apache Airflow | Pipeline scheduling |
| Dashboard | Streamlit + Plotly | Metrics visualization |
| Containers | Docker Compose | One-command deployment |

---

## Project Structure

```
medallion-pipeline/
├── src/
│   ├── ingestion/
│   │   ├── producer.py          # Generates & publishes e-commerce events to Kafka
│   │   └── consumer.py          # Consumes Kafka events → Bronze Parquet files
│   ├── bronze/
│   │   └── bronze_loader.py     # Raw event → Parquet ingestion (no Kafka mode)
│   ├── silver/
│   │   └── silver_transform.py  # Clean, validate, dedupe → DuckDB Silver tables
│   ├── gold/
│   │   └── gold_aggregate.py    # Business aggregations → DuckDB Gold tables
│   ├── quality/
│   │   └── data_quality.py      # Great Expectations validation suite
│   └── utils/
│       ├── config.py            # Centralized configuration
│       └── logger.py            # Structured logging
├── dbt_transform/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/             # Silver-layer cleaning models
│       └── marts/               # Gold-layer business models
├── dashboard/
│   └── app.py                   # Streamlit dashboard
├── airflow/
│   └── dags/
│       └── medallion_dag.py     # Airflow DAG for pipeline orchestration
├── scripts/
│   ├── setup.sh                 # One-command setup
│   └── run_pipeline.py          # Run full pipeline end-to-end
├── tests/
│   └── test_pipeline.py         # Unit & integration tests
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

---

## Setup & Installation

### Prerequisites
- Python 3.10+
- Docker & Docker Compose
- Git

### Quick Start (Local — No Docker Required)

```bash
# 1. Clone the repository
git clone https://github.com/YOUR_USERNAME/medallion-pipeline.git
cd medallion-pipeline

# 2. Create virtual environment
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Copy environment file
cp .env.example .env

# 5. Run the full pipeline (generates sample data, no Kafka needed)
python scripts/run_pipeline.py

# 6. Launch dashboard
streamlit run dashboard/app.py
```

### Full Stack with Docker

```bash
docker-compose up -d
# Airflow UI: http://localhost:8080
# Streamlit:  http://localhost:8501
```

---

## Running the Pipeline

### Option 1: One Command (Recommended)
```bash
python scripts/run_pipeline.py --events 50000
```

### Option 2: Step by Step
```bash
# Generate events → Bronze
python -m src.bronze.bronze_loader --events 10000

# Bronze → Silver
python -m src.silver.silver_transform

# Silver → Gold (via dbt)
cd dbt_transform && dbt run && cd ..

# Or Silver → Gold (via Python)
python -m src.gold.gold_aggregate

# Data quality checks
python -m src.quality.data_quality

# Dashboard
streamlit run dashboard/app.py
```

### Option 3: With Kafka (Full Streaming)
```bash
docker-compose up -d kafka zookeeper
python -m src.ingestion.producer --events 10000
python -m src.ingestion.consumer --duration 30
python -m src.silver.silver_transform
python -m src.gold.gold_aggregate
```

---

## Data Quality

Automated checks at every layer:

| Check | Layer | Tool |
|-------|-------|------|
| Required fields present | Bronze | Custom Python |
| Column types & not-null | Silver | Great Expectations |
| Value ranges (price > 0) | Silver | Great Expectations |
| No duplicate event_ids | Silver | Great Expectations |
| Referential integrity | Gold | dbt tests |
| Aggregation accuracy | Gold | dbt tests |

Failed records are quarantined and logged.

---

## Dashboard

The Streamlit dashboard shows:
- **Pipeline Health** — Records per layer, error rates, data freshness
- **Revenue Metrics** — Hourly/daily revenue, by category
- **Funnel Analytics** — Page view → Cart → Purchase conversion
- **Product Performance** — Top sellers, category breakdown
- **Data Quality** — Pass/fail rates per check

---

## Key Design Decisions

1. **DuckDB over PostgreSQL** — Zero config, fast analytical queries, runs anywhere without cloud costs
2. **Parquet for Bronze** — Columnar, compressed, schema-on-read for flexible ingestion
3. **dbt for Gold** — Industry standard for analytics engineering, shows modern data stack skills
4. **Local-first design** — Entire pipeline runs on a laptop. Docker optional, not required
5. **Realistic data** — Faker-generated events with real e-commerce patterns (sessions, cart abandonment, time-of-day)

---

## Future Improvements

- [ ] Add Apache Spark for distributed processing
- [ ] Implement Delta Lake for ACID transactions
- [ ] Add Grafana + Prometheus monitoring
- [ ] CDC from source databases with Debezium
- [ ] Data lineage with OpenLineage
- [ ] Deploy to AWS (S3 + Glue + Redshift) with Terraform

---

## License

MIT
