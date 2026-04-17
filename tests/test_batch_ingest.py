"""
tests/test_batch_ingest.py
===========================
Unit tests for the batch ingestion pipeline.
Tests the clean/normalize stages without touching a real database.

Run:
  pytest tests/ -v --tb=short
"""

import sys
import os
import pytest
import pandas as pd

# Allow imports from project root
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ingestion.batch_ingest import BatchIngestor, VALID_EVENT_TYPES


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------
@pytest.fixture
def ingestor():
    """Return a BatchIngestor with a dummy DB URL (DB not called in unit tests)."""
    return BatchIngestor(db_url="sqlite:///:memory:")


@pytest.fixture
def raw_df():
    """Minimal well-formed DataFrame for testing clean/normalize stages."""
    return pd.DataFrame({
        "match_id":     ["M-001", "M-001", "M-002"],
        "season":       ["2023-24", "2023-24", "2023-24"],
        "competition":  ["Premier League", "Premier League", None],
        "matchday":     ["28", "28", "29"],
        "match_date":   ["2024-03-15", "2024-03-15", "2024-03-22"],
        "home_team":    ["man city", "man city", "Arsenal"],
        "away_team":    ["Arsenal", "Arsenal", "spurs"],
        "home_score":   ["2", "2", "2"],
        "away_score":   ["1", "1", "2"],
        "attendance":   ["53274", "53274", ""],
        "referee":      ["M. Oliver", "M. Oliver", "P. Tierney"],
        "player_id":    ["P-001", "P-002", "P-008"],
        "player_name":  ["Erling Haaland", "Kevin De Bruyne", "Kai Havertz"],
        "team":         ["man city", "man city", "Arsenal"],
        "event_type":   ["GOAL", "YELLOW_CARD", "GOAL"],
        "event_minute": ["34", "57", "8"],
        "is_home_team": ["True", "True", "True"],
    })


# ---------------------------------------------------------------------------
# Test: _clean stage
# ---------------------------------------------------------------------------
class TestClean:

    def test_numeric_columns_cast_correctly(self, ingestor, raw_df):
        cleaned = ingestor._clean(raw_df.copy())
        assert cleaned["home_score"].dtype.name  == "Int64"
        assert cleaned["away_score"].dtype.name  == "Int64"
        assert cleaned["matchday"].dtype.name    == "Int64"
        assert cleaned["event_minute"].dtype.name== "Int64"

    def test_match_date_parsed(self, ingestor, raw_df):
        cleaned = ingestor._clean(raw_df.copy())
        assert pd.api.types.is_datetime64_any_dtype(cleaned["match_date"])
        assert cleaned["match_date"].notna().all()

    def test_null_attendance_accepted(self, ingestor, raw_df):
        cleaned = ingestor._clean(raw_df.copy())
        # Row 2 has empty attendance — should be NaN, not raise
        assert pd.isna(cleaned.loc[cleaned["match_id"] == "M-002", "attendance"].values[0])

    def test_competition_null_filled(self, ingestor, raw_df):
        cleaned = ingestor._clean(raw_df.copy())
        assert (cleaned["competition"] == "Unknown").sum() == 1

    def test_source_system_added(self, ingestor, raw_df):
        cleaned = ingestor._clean(raw_df.copy())
        assert (cleaned["source_system"] == "batch_csv").all()

    def test_duplicate_events_dropped(self, ingestor, raw_df):
        # Rows 0 and 1 have the same (match_id, player_id, event_type, event_minute)
        # after int cast — only one should survive
        cleaned = ingestor._clean(raw_df.copy())
        subset  = cleaned[(cleaned["match_id"] == "M-001") & (cleaned["player_id"] == "P-001")]
        assert len(subset) == 1

    def test_whitespace_stripped(self, ingestor):
        df = pd.DataFrame({
            "match_id":     ["  M-001  "],
            "season":       ["2023-24"],
            "competition":  ["Premier League"],
            "matchday":     ["28"],
            "match_date":   ["2024-03-15"],
            "home_team":    [" man city "],
            "away_team":    ["Arsenal"],
            "home_score":   ["2"],
            "away_score":   ["1"],
            "attendance":   ["53274"],
            "player_id":    ["P-001"],
            "event_type":   ["GOAL"],
            "event_minute": ["34"],
            "is_home_team": ["True"],
        })
        cleaned = ingestor._clean(df)
        assert cleaned["match_id"].iloc[0] == "M-001"
        assert cleaned["home_team"].iloc[0] == "man city"


# ---------------------------------------------------------------------------
# Test: _normalize stage
# ---------------------------------------------------------------------------
class TestNormalize:

    def test_team_name_normalization(self, ingestor, raw_df):
        cleaned   = ingestor._clean(raw_df.copy())
        normalized= ingestor._normalize(cleaned)
        assert "Manchester City FC" in normalized["home_team"].values
        assert "Tottenham Hotspur FC" in normalized["away_team"].values

    def test_unknown_team_title_cased(self, ingestor):
        df = pd.DataFrame({"home_team": ["fc unknown rovers"], "away_team": [None],
                           "team": ["fc unknown rovers"], "event_type": ["goal"]})
        result = ingestor._normalize(df)
        assert result["home_team"].iloc[0] == "Fc Unknown Rovers"

    def test_event_type_uppercased(self, ingestor, raw_df):
        raw_df_lower = raw_df.copy()
        raw_df_lower["event_type"] = raw_df_lower["event_type"].str.lower()
        cleaned   = ingestor._clean(raw_df_lower)
        normalized= ingestor._normalize(cleaned)
        assert (normalized["event_type"].dropna().str.isupper()).all()

    def test_null_team_unchanged(self, ingestor):
        df = pd.DataFrame({"home_team": [None], "away_team": ["Arsenal"],
                           "team": [None], "event_type": ["GOAL"]})
        result = ingestor._normalize(df)
        assert pd.isna(result["home_team"].iloc[0])


# ---------------------------------------------------------------------------
# Test: _validate stage
# ---------------------------------------------------------------------------
class TestValidate:

    def test_missing_required_column_raises(self, ingestor):
        bad_df = pd.DataFrame({"season": ["2023-24"]})  # no match_id
        with pytest.raises(ValueError, match="missing required columns"):
            ingestor._validate(bad_df)

    def test_null_match_id_quarantined(self, ingestor, raw_df):
        raw_df.loc[0, "match_id"] = None
        valid = ingestor._validate(raw_df.copy())
        assert len(ingestor._quarantine) == 1
        assert len(valid) == len(raw_df) - 1

    def test_invalid_event_type_quarantined(self, ingestor, raw_df):
        raw_df.loc[1, "event_type"] = "BANANA"
        valid = ingestor._validate(raw_df.copy())
        assert len(ingestor._quarantine) == 1

    def test_valid_data_passes_unmodified(self, ingestor, raw_df):
        valid = ingestor._validate(raw_df.copy())
        assert len(valid) == len(raw_df)
        assert len(ingestor._quarantine) == 0


# ---------------------------------------------------------------------------
# Test: CSV extraction
# ---------------------------------------------------------------------------
class TestExtract:

    def test_file_not_found_raises(self, ingestor):
        with pytest.raises(FileNotFoundError):
            ingestor._extract("/nonexistent/path/file.csv")

    def test_sample_csv_loads(self, ingestor):
        sample = "data/raw/sample_match_events.csv"
        if not __import__("os").path.exists(sample):
            pytest.skip("Sample CSV not found — run from project root")
        df = ingestor._extract(sample)
        assert len(df) > 0
        assert "match_id" in df.columns
