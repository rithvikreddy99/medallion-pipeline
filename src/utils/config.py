"""
Centralized configuration for the Medallion Pipeline.
Loads settings from .env file with sensible defaults.
"""

import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

# ─── Project Paths ─────────────────────────────────────────
PROJECT_ROOT = Path(__file__).parent.parent.parent
DATA_DIR = Path(os.getenv("DATA_DIR", PROJECT_ROOT / "data"))
BRONZE_PATH = Path(os.getenv("BRONZE_PATH", DATA_DIR / "bronze"))
SILVER_PATH = Path(os.getenv("SILVER_PATH", DATA_DIR / "silver"))
GOLD_PATH = Path(os.getenv("GOLD_PATH", DATA_DIR / "gold"))
DUCKDB_PATH = Path(os.getenv("DUCKDB_PATH", DATA_DIR / "warehouse.duckdb"))

# ─── Kafka ─────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_EVENTS = os.getenv("KAFKA_TOPIC_EVENTS", "ecommerce_events")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "medallion_pipeline")

# ─── Pipeline ──────────────────────────────────────────────
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "1000"))
EVENTS_TO_GENERATE = int(os.getenv("EVENTS_TO_GENERATE", "10000"))

# ─── E-Commerce Constants ──────────────────────────────────
EVENT_TYPES = ["page_view", "add_to_cart", "remove_from_cart", "purchase", "search"]

PRODUCT_CATEGORIES = [
    "Electronics", "Clothing", "Home & Garden", "Sports",
    "Books", "Beauty", "Toys", "Automotive", "Food", "Health",
]

PRODUCT_CATALOG = [
    {"id": "PROD001", "name": "Wireless Headphones",   "category": "Electronics",   "price": 79.99},
    {"id": "PROD002", "name": "Running Shoes",          "category": "Sports",        "price": 129.99},
    {"id": "PROD003", "name": "Python Cookbook",         "category": "Books",         "price": 45.99},
    {"id": "PROD004", "name": "Cotton T-Shirt",         "category": "Clothing",      "price": 24.99},
    {"id": "PROD005", "name": "Yoga Mat",               "category": "Sports",        "price": 34.99},
    {"id": "PROD006", "name": "Bluetooth Speaker",      "category": "Electronics",   "price": 49.99},
    {"id": "PROD007", "name": "Face Moisturizer",       "category": "Beauty",        "price": 18.99},
    {"id": "PROD008", "name": "Garden Tool Set",        "category": "Home & Garden", "price": 67.99},
    {"id": "PROD009", "name": "Board Game Collection",  "category": "Toys",          "price": 39.99},
    {"id": "PROD010", "name": "Protein Powder",         "category": "Health",        "price": 54.99},
    {"id": "PROD011", "name": "Laptop Stand",           "category": "Electronics",   "price": 42.99},
    {"id": "PROD012", "name": "Winter Jacket",          "category": "Clothing",      "price": 149.99},
    {"id": "PROD013", "name": "Resistance Bands",       "category": "Sports",        "price": 19.99},
    {"id": "PROD014", "name": "Scented Candle Set",     "category": "Home & Garden", "price": 28.99},
    {"id": "PROD015", "name": "Vitamin D Supplements",  "category": "Health",        "price": 15.99},
    {"id": "PROD016", "name": "USB-C Hub",              "category": "Electronics",   "price": 35.99},
    {"id": "PROD017", "name": "Denim Jeans",            "category": "Clothing",      "price": 59.99},
    {"id": "PROD018", "name": "Sunscreen SPF 50",       "category": "Beauty",        "price": 12.99},
    {"id": "PROD019", "name": "Car Phone Mount",        "category": "Automotive",    "price": 22.99},
    {"id": "PROD020", "name": "Organic Snack Box",      "category": "Food",          "price": 32.99},
]


def ensure_directories():
    """Create all required data directories."""
    for path in [DATA_DIR, BRONZE_PATH, SILVER_PATH, GOLD_PATH]:
        path.mkdir(parents=True, exist_ok=True)
