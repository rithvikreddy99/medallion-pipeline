"""
Tests for the Medallion Pipeline.

Covers event generation, Bronze ingestion, Silver cleaning, Gold aggregation,
and a full end-to-end integration test.

Run: pytest tests/ -v
"""

import sys
from pathlib import Path

import pytest
import pandas as pd

sys.path.insert(0, str(Path(__file__).parent.parent))


class TestEventGeneration:
    """Test the e-commerce event generator."""

    def test_generate_single_event(self):
        from src.ingestion.producer import generate_event
        event = generate_event()
        assert "event_id" in event
        assert "event_type" in event
        assert "timestamp" in event
        assert "user_id" in event
        assert "product_id" in event
        assert isinstance(event["price"], (int, float))

    def test_generate_batch(self):
        from src.ingestion.producer import generate_batch
        events = generate_batch(100)
        assert len(events) == 100
        assert len(set(e["event_id"] for e in events)) == 100

    def test_event_types_valid(self):
        from src.ingestion.producer import generate_batch
        from src.utils.config import EVENT_TYPES
        events = generate_batch(500)
        valid = sum(1 for e in events if e["event_type"] in EVENT_TYPES)
        assert valid / len(events) > 0.95

    def test_session_events_share_session_id(self):
        from src.ingestion.producer import generate_session_events
        session = generate_session_events(5)
        assert len(session) == 5
        assert len(set(e["session_id"] for e in session)) == 1


class TestBronzeLoader:
    """Test Bronze layer ingestion."""

    def test_creates_parquet_files(self, tmp_path, monkeypatch):
        import src.utils.config as config
        monkeypatch.setattr(config, "BRONZE_PATH", tmp_path)
        monkeypatch.setattr(config, "DATA_DIR", tmp_path)
        monkeypatch.setattr(config, "BATCH_SIZE", 100)

        from src.bronze.bronze_loader import load_events_to_bronze
        stats = load_events_to_bronze(250)

        assert len(list(tmp_path.glob("*.parquet"))) >= 2
        assert stats["total_events"] == 250

    def test_parquet_has_metadata(self, tmp_path, monkeypatch):
        import src.utils.config as config
        monkeypatch.setattr(config, "BRONZE_PATH", tmp_path)
        monkeypatch.setattr(config, "DATA_DIR", tmp_path)
        monkeypatch.setattr(config, "BATCH_SIZE", 500)

        from src.bronze.bronze_loader import load_events_to_bronze
        load_events_to_bronze(100)

        df = pd.read_parquet(list(tmp_path.glob("*.parquet"))[0])
        assert "_ingested_at" in df.columns
        assert "_source" in df.columns
        assert "_batch_id" in df.columns


class TestSilverTransform:
    """Test Silver layer cleaning and validation."""

    def _make_bronze_df(self) -> pd.DataFrame:
        from src.ingestion.producer import generate_batch
        from datetime import datetime
        events = generate_batch(200)
        for e in events:
            e["_ingested_at"] = datetime.utcnow().isoformat()
            e["_source"] = "test"
            e["_batch_id"] = 0
        return pd.DataFrame(events)

    def test_removes_null_users(self):
        from src.silver.silver_transform import validate_and_clean
        df = self._make_bronze_df()
        df.loc[0, "user_id"] = None
        df.loc[1, "user_id"] = None
        clean, quarantined = validate_and_clean(df)
        assert len(quarantined) >= 2
        assert clean["user_id"].isna().sum() == 0

    def test_removes_negative_prices(self):
        from src.silver.silver_transform import validate_and_clean
        df = self._make_bronze_df()
        df.loc[0, "price"] = -50.0
        clean, _ = validate_and_clean(df)
        assert (clean["price"] > 0).all()

    def test_deduplicates(self):
        from src.silver.silver_transform import validate_and_clean
        df = self._make_bronze_df()
        df = pd.concat([df, df.iloc[0:1]], ignore_index=True)
        clean, _ = validate_and_clean(df)
        assert clean["event_id"].duplicated().sum() == 0

    def test_enrich_adds_columns(self):
        from src.silver.silver_transform import validate_and_clean, enrich_data
        df = self._make_bronze_df()
        clean, _ = validate_and_clean(df)
        enriched = enrich_data(clean)
        for col in ["event_date", "event_hour", "day_of_week", "is_weekend", "revenue"]:
            assert col in enriched.columns


class TestEndToEnd:
    """Integration test: full pipeline on small dataset."""

    def test_full_pipeline(self, tmp_path, monkeypatch):
        import src.utils.config as config
        monkeypatch.setattr(config, "DATA_DIR", tmp_path)
        monkeypatch.setattr(config, "BRONZE_PATH", tmp_path / "bronze")
        monkeypatch.setattr(config, "SILVER_PATH", tmp_path / "silver")
        monkeypatch.setattr(config, "GOLD_PATH", tmp_path / "gold")
        monkeypatch.setattr(config, "DUCKDB_PATH", tmp_path / "test.duckdb")
        monkeypatch.setattr(config, "BATCH_SIZE", 500)
        config.ensure_directories()

        # Bronze
        from src.bronze.bronze_loader import load_events_to_bronze
        bronze = load_events_to_bronze(500)
        assert bronze["total_events"] == 500

        # Silver
        from src.silver.silver_transform import run_silver_transform
        silver = run_silver_transform()
        assert silver["status"] == "success"
        assert silver["silver_records"] > 0

        # Gold
        from src.gold.gold_aggregate import run_gold_aggregate
        gold = run_gold_aggregate()
        assert gold["status"] == "success"
        assert len(gold["tables_created"]) == 5

        # Quality
        from src.quality.data_quality import run_all_quality_checks
        report = run_all_quality_checks()
        assert report.total_checks > 0
        assert report.pass_rate > 80


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
