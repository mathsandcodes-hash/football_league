"""
ingestion/batch_ingest.py
=========================
Batch ingestion pipeline for historical match event data.

Pipeline stages:
  1. Extract  — read raw CSV file(s) from the data lake landing zone
  2. Validate — schema checks, required-field assertions
  3. Clean    — handle missing values, fix data types
  4. Normalize— standardize team names, event types
  5. Load     — upsert dimension rows, then insert fact rows via SQLAlchemy

Usage (standalone):
  python ingestion/batch_ingest.py --file data/raw/sample_match_events.csv

Usage (called by Airflow):
  Import BatchIngestor class and call .run(file_path) in the PythonOperator.

Dependencies:
  pip install pandas sqlalchemy psycopg2-binary python-dotenv
"""

import os
import sys
import logging
import argparse
from pathlib import Path
from datetime import datetime
from typing import Optional

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Logging — structured format so Airflow can parse level + message
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("batch_ingest")

# Load .env for local dev; in production secrets come from Airflow Connections
load_dotenv()


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
DB_URL = os.getenv(
    "FOOTBALL_DB_URL",
    "postgresql+psycopg2://football_user:password@127.0.0.1:5433/football_db"
)
DB_SCHEMA = "football_dw"

# Canonical team name mapping — normalizes common spelling variants from CSV
# Extend this dict as new source systems are onboarded.
TEAM_NAME_MAP: dict[str, str] = {
    "man city":              "Manchester City FC",
    "manchester city":       "Manchester City FC",
    "man utd":               "Manchester United FC",
    "manchester united":     "Manchester United FC",
    "arsenal":               "Arsenal FC",
    "liverpool":             "Liverpool FC",
    "chelsea":               "Chelsea FC",
    "tottenham":             "Tottenham Hotspur FC",
    "spurs":                 "Tottenham Hotspur FC",
    "tottenham hotspur":     "Tottenham Hotspur FC",
    "newcastle":             "Newcastle United FC",
    "newcastle united":      "Newcastle United FC",
}

# Valid event types — anything outside this set is quarantined
VALID_EVENT_TYPES = {
    "GOAL", "YELLOW_CARD", "RED_CARD", "SUBSTITUTION",
    "PENALTY", "OWN_GOAL", "VAR_REVIEW",
}

# Required columns in raw CSV — ingestion aborts if any are absent
REQUIRED_COLUMNS = [
    "match_id", "season", "competition", "matchday", "match_date",
    "home_team", "away_team", "home_score", "away_score",
]


# ===========================================================================
# BatchIngestor — orchestrates the full extract → load pipeline
# ===========================================================================
class BatchIngestor:
    """
    Stateful ingestor for a single CSV file.

    Usage:
        ingestor = BatchIngestor()
        report   = ingestor.run("data/raw/match_events_2024.csv")
        print(report)
    """

    def __init__(self, db_url: str = DB_URL):
        self.engine = create_engine(db_url, pool_pre_ping=True)
        self._quarantine: list[pd.DataFrame] = []   # rows that failed validation

    # ------------------------------------------------------------------
    # PUBLIC: main entry point
    # ------------------------------------------------------------------
    def run(self, file_path: str) -> dict:
        """End-to-end pipeline. Returns a summary report dict."""
        start = datetime.utcnow()
        logger.info("Starting batch ingest: %s", file_path)

        raw_df      = self._extract(file_path)
        validated   = self._validate(raw_df)
        cleaned     = self._clean(validated)
        normalized  = self._normalize(cleaned)
        counts      = self._load(normalized)

        elapsed = (datetime.utcnow() - start).total_seconds()
        report = {
            "file":         file_path,
            "raw_rows":     len(raw_df),
            "loaded_rows":  counts,
            "quarantined":  sum(len(q) for q in self._quarantine),
            "elapsed_sec":  round(elapsed, 2),
            "status":       "SUCCESS",
        }
        logger.info("Ingest complete: %s", report)
        return report

    # ------------------------------------------------------------------
    # STAGE 1: Extract — read CSV, enforce dtypes early
    # ------------------------------------------------------------------
    def _extract(self, file_path: str) -> pd.DataFrame:
        logger.info("Extracting: %s", file_path)
        path = Path(file_path)
        if not path.exists():
            raise FileNotFoundError(f"CSV not found: {file_path}")

        df = pd.read_csv(
            path,
            dtype=str,           # read everything as string; cast later
            na_values=["", "NA", "N/A", "null", "NULL", "None"],
            keep_default_na=True,
        )
        logger.info("Extracted %d rows × %d cols", *df.shape)
        return df

    # ------------------------------------------------------------------
    # STAGE 2: Validate — abort-fast on schema errors; quarantine bad rows
    # ------------------------------------------------------------------
    def _validate(self, df: pd.DataFrame) -> pd.DataFrame:
        logger.info("Validating schema and required fields")

        # --- Schema check: are all required columns present? ----------
        missing_cols = set(REQUIRED_COLUMNS) - set(df.columns)
        if missing_cols:
            raise ValueError(f"CSV is missing required columns: {missing_cols}")

        # --- Row-level validation: log & quarantine bad rows ----------
        bad_match_id = df["match_id"].isna()
        bad_event    = df["event_type"].notna() & ~df["event_type"].isin(VALID_EVENT_TYPES)

        bad_mask = bad_match_id | bad_event
        if bad_mask.any():
            quarantined = df[bad_mask].copy()
            quarantined["quarantine_reason"] = (
                bad_match_id[bad_mask].map({True: "null match_id"}).fillna("") +
                bad_event[bad_mask].map({True: "invalid event_type"}).fillna("")
            )
            self._quarantine.append(quarantined)
            logger.warning("Quarantined %d rows — see _quarantine buffer", bad_mask.sum())

        return df[~bad_mask].copy()

    # ------------------------------------------------------------------
    # STAGE 3: Clean — handle nulls, fix types, remove duplicates
    # ------------------------------------------------------------------
    def _clean(self, df: pd.DataFrame) -> pd.DataFrame:
        logger.info("Cleaning %d rows", len(df))

        # --- Numeric casts with safe coercion (bad values → NaN) ------
        df["home_score"]  = pd.to_numeric(df["home_score"],  errors="coerce").astype("Int64")
        df["away_score"]  = pd.to_numeric(df["away_score"],  errors="coerce").astype("Int64")
        df["matchday"]    = pd.to_numeric(df["matchday"],    errors="coerce").astype("Int64")
        df["attendance"]  = pd.to_numeric(df["attendance"],  errors="coerce").astype("Int64")
        df["event_minute"]= pd.to_numeric(df["event_minute"],errors="coerce").astype("Int64")

        # --- Date cast ------------------------------------------------
        df["match_date"]  = pd.to_datetime(df["match_date"], errors="coerce")
        null_dates = df["match_date"].isna().sum()
        if null_dates:
            logger.warning("%d rows have unparseable match_date — will be NULL in DB", null_dates)

        # --- Boolean normalization ------------------------------------
        if "is_home_team" in df.columns:
            df["is_home_team"] = df["is_home_team"].map(
                {"True": True, "False": False, "1": True, "0": False}
            )

        # --- Fill non-critical nulls with sensible defaults -----------
        df["competition"]  = df["competition"].fillna("Unknown")
        df["source_system"]= "batch_csv"

        # --- Deduplicate on natural key (match + player + event + minute)
        before = len(df)
        df.drop_duplicates(
            subset=["match_id", "player_id", "event_type", "event_minute"],
            keep="first", inplace=True,
        )
        after = len(df)
        if before != after:
            logger.info("Dropped %d duplicate rows", before - after)

        # --- Strip whitespace from all string columns -----------------
        str_cols = df.select_dtypes("object").columns
        df[str_cols] = df[str_cols].astype(str).apply(lambda c: c.str.strip())
        logger.info("Clean complete: %d rows remain", len(df))
        return df

    # ------------------------------------------------------------------
    # STAGE 4: Normalize — canonical team names, uppercase event types
    # ------------------------------------------------------------------
    def _normalize(self, df: pd.DataFrame) -> pd.DataFrame:
        logger.info("Normalizing team names and event types")

        def normalize_team(name: Optional[str]) -> Optional[str]:
            """Lookup canonical name; fall back to title-cased original."""
            if pd.isna(name):
                return None
            key = name.strip().lower()
            return TEAM_NAME_MAP.get(key, name.strip().title())

        df["home_team"] = df["home_team"].apply(normalize_team)
        df["away_team"] = df["away_team"].apply(normalize_team)
        if "team" in df.columns:
            df["team"] = df["team"].apply(normalize_team)

        # Uppercase event types for consistency
        if "event_type" in df.columns:
            df["event_type"] = df["event_type"].str.upper().str.strip()

        return df

    # ------------------------------------------------------------------
    # STAGE 5: Load — dimension upserts then fact inserts
    # ------------------------------------------------------------------
    def _load(self, df: pd.DataFrame) -> dict:
        """
        Two-pass load strategy:
          Pass 1 — upsert dimension rows (Dim_Team, Dim_Match)
          Pass 2 — insert fact rows (Fact_Match_Events)

        SQLAlchemy Core is used (not ORM) for bulk throughput.
        """
        logger.info("Loading to database (schema=%s)", DB_SCHEMA)
        counts = {"dim_team": 0, "dim_match": 0, "fact_events": 0}

        try:
            with self.engine.begin() as conn:
                # -- Upsert Dim_Team -----------------------------------
                teams = pd.concat([
                    df[["home_team"]].rename(columns={"home_team": "team_name"}),
                    df[["away_team"]].rename(columns={"away_team": "team_name"}),
                ]).dropna().drop_duplicates()

                for _, row in teams.iterrows():
                    conn.execute(text(f"""
                        INSERT INTO {DB_SCHEMA}.Dim_Team (team_name, team_id)
                        VALUES (:name, :tid)
                        ON CONFLICT (team_id) DO UPDATE
                            SET team_name = EXCLUDED.team_name,
                                updated_at = NOW()
                    """), {
                        "name": row["team_name"],
                        # Derive short business key: first letters of each word
                        "tid":  "".join(w[0] for w in row["team_name"].split() if w[0].isupper())[:10],
                    })
                    counts["dim_team"] += 1

                # -- Upsert Dim_Match ----------------------------------
                matches = df[[
                    "match_id", "season", "competition", "matchday",
                    "match_date", "home_team", "away_team",
                    "home_score", "away_score", "referee",
                ]].drop_duplicates("match_id")

                for _, row in matches.iterrows():
                    # Resolve team surrogate keys
                    home_key = conn.execute(text(
                        f"SELECT team_key FROM {DB_SCHEMA}.Dim_Team WHERE team_name = :n"
                    ), {"n": row["home_team"]}).scalar()
                    away_key = conn.execute(text(
                        f"SELECT team_key FROM {DB_SCHEMA}.Dim_Team WHERE team_name = :n"
                    ), {"n": row["away_team"]}).scalar()

                    if not home_key or not away_key:
                        logger.warning("Skipping match %s — team key not found", row["match_id"])
                        continue

                    # Resolve time surrogate key
                    time_key = conn.execute(text(
                        f"SELECT time_key FROM {DB_SCHEMA}.Dim_Time WHERE full_date = :d"
                    ), {"d": row["match_date"].date() if pd.notna(row["match_date"]) else None}).scalar()

                    conn.execute(text(f"""
                        INSERT INTO {DB_SCHEMA}.Dim_Match
                            (match_id, season, competition, matchday,
                             home_team_key, away_team_key, match_date_key,
                             home_score, away_score, referee_name, match_status)
                        VALUES
                            (:mid, :season, :comp, :md,
                             :htk, :atk, :dtk,
                             :hs, :as_, :ref, 'FT')
                        ON CONFLICT (match_id) DO UPDATE
                            SET home_score   = EXCLUDED.home_score,
                                away_score   = EXCLUDED.away_score,
                                match_status = EXCLUDED.match_status,
                                updated_at   = NOW()
                    """), {
                        "mid":    row["match_id"],
                        "season": row["season"],
                        "comp":   row["competition"],
                        "md":     int(row["matchday"]) if pd.notna(row["matchday"]) else None,
                        "htk":    home_key,
                        "atk":    away_key,
                        "dtk":    time_key,
                        "hs":     int(row["home_score"]) if pd.notna(row["home_score"]) else None,
                        "as_":    int(row["away_score"]) if pd.notna(row["away_score"]) else None,
                        "ref":    row.get("referee"),
                    })
                    counts["dim_match"] += 1

                # -- Insert Fact_Match_Events (events only) ------------
                events = df[df["event_type"].notna()].copy()
                for _, row in events.iterrows():
                    match_key = conn.execute(text(
                        f"SELECT match_key FROM {DB_SCHEMA}.Dim_Match WHERE match_id = :m"
                    ), {"m": row["match_id"]}).scalar()
                    team_key = conn.execute(text(
                        f"SELECT team_key FROM {DB_SCHEMA}.Dim_Team WHERE team_name = :n"
                    ), {"n": row.get("team")}).scalar() if row.get("team") else None
                    time_key = conn.execute(text(
                        f"SELECT time_key FROM {DB_SCHEMA}.Dim_Time WHERE full_date = :d"
                    ), {"d": row["match_date"].date() if pd.notna(row["match_date"]) else None}).scalar()

                    if not match_key or not team_key or not time_key:
                        logger.debug("Skipping event row — unresolved FK")
                        continue

                    event_type = row["event_type"]
                    conn.execute(text(f"""
                        INSERT INTO {DB_SCHEMA}.Fact_Match_Events
                            (match_key, team_key, time_key, event_type,
                             event_minute, is_home_team,
                             goals_scored, yellow_cards, red_cards,
                             source_system)
                        VALUES
                            (:mk, :tk, :dtk, :et,
                             :em, :iht,
                             :gs, :yc, :rc,
                             'batch_csv')
                    """), {
                        "mk":  match_key,
                        "tk":  team_key,
                        "dtk": time_key,
                        "et":  event_type,
                        "em":  int(row["event_minute"]) if pd.notna(row.get("event_minute")) else 0,
                        "iht": bool(row["is_home_team"]) if pd.notna(row.get("is_home_team")) else False,
                        "gs":  1 if event_type == "GOAL"        else 0,
                        "yc":  1 if event_type == "YELLOW_CARD" else 0,
                        "rc":  1 if event_type == "RED_CARD"    else 0,
                    })
                    counts["fact_events"] += 1

            logger.info("Load counts: %s", counts)
            return counts

        except SQLAlchemyError as exc:
            logger.error("Database error during load: %s", exc)
            raise


# ===========================================================================
# CLI entry point — for standalone testing without Airflow
# ===========================================================================
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Football League batch ingestor")
    parser.add_argument(
        "--file", required=True,
        help="Path to CSV file to ingest (e.g. data/raw/match_events.csv)"
    )
    parser.add_argument(
        "--db-url", default=DB_URL,
        help="SQLAlchemy DB connection string (overrides FOOTBALL_DB_URL env var)"
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    ingestor = BatchIngestor(db_url=args.db_url)
    report = ingestor.run(args.file)
    print("\n=== Ingest Report ===")
    for k, v in report.items():
        print(f"  {k:<16}: {v}")
    sys.exit(0 if report["status"] == "SUCCESS" else 1)
