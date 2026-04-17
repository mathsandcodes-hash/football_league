"""
processing/spark_league_table.py
=================================
PySpark job that:
  1. Reads historical match event data (Parquet/CSV from HDFS or local)
  2. Validates and casts schemas using a StructType
  3. Calculates the league standings table (Points, W, D, L, GD, GF, GA)
  4. Writes the result back to a partitioned Parquet store and PostgreSQL

Optimization strategy:
  • Partition input data by season + match_date for predicate pushdown.
  • Broadcast Dim_Team (small) when joining against the large fact DataFrame.
  • Persist intermediate DataFrames that are reused in multiple aggregations.
  • Use Spark SQL where readability + optimizer benefits are clear.

Run locally (for testing without a cluster):
  spark-submit --master local[*] processing/spark_league_table.py \
      --input data/raw/sample_match_events.csv \
      --output data/processed/league_table \
      --season 2023-24

Run on cluster:
  spark-submit --master yarn \
      --num-executors 4 --executor-memory 4g --executor-cores 2 \
      processing/spark_league_table.py --input hdfs:///football/raw/events \
      --output hdfs:///football/processed/league_table --season 2023-24

Dependencies:
  pip install pyspark
"""

import argparse
import logging
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, ShortType, BooleanType,
    DateType, TimestampType,
)
from pyspark.sql.window import Window

logger = logging.getLogger("spark_league_table")
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")

# ---------------------------------------------------------------------------
# Schema definition — explicit schema avoids expensive CSV header inference
# and catches upstream data quality issues at job startup.
# ---------------------------------------------------------------------------
RAW_EVENT_SCHEMA = StructType([
    StructField("match_id",      StringType(),  nullable=False),
    StructField("season",        StringType(),  nullable=False),
    StructField("competition",   StringType(),  nullable=True),
    StructField("matchday",      ShortType(),   nullable=True),
    StructField("match_date",    DateType(),    nullable=True),
    StructField("home_team",     StringType(),  nullable=False),
    StructField("away_team",     StringType(),  nullable=False),
    StructField("home_score",    ShortType(),   nullable=True),
    StructField("away_score",    ShortType(),   nullable=True),
    StructField("attendance",    IntegerType(), nullable=True),
    StructField("referee",       StringType(),  nullable=True),
    StructField("player_id",     StringType(),  nullable=True),
    StructField("player_name",   StringType(),  nullable=True),
    StructField("team",          StringType(),  nullable=True),
    StructField("event_type",    StringType(),  nullable=True),
    StructField("event_minute",  ShortType(),   nullable=True),
    StructField("is_home_team",  BooleanType(), nullable=True),
])


# ===========================================================================
# SparkLeagueTableJob — encapsulates the full PySpark computation
# ===========================================================================
class SparkLeagueTableJob:

    def __init__(self, app_name: str = "FootballLeagueTable"):
        self.spark = (
            SparkSession.builder
            .appName(app_name)
            # Tune for CSV/Parquet read parallelism — each partition ~128 MB
            .config("spark.sql.files.maxPartitionBytes", "134217728")
            # Adaptive Query Execution: Spark auto-tunes joins and aggregations
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            # Broadcast threshold: DataFrames < 20 MB are broadcast automatically
            .config("spark.sql.autoBroadcastJoinThreshold", "20971520")
            .getOrCreate()
        )
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("SparkSession created: %s", app_name)

    # ------------------------------------------------------------------
    # PUBLIC: orchestrates the full job
    # ------------------------------------------------------------------
    def run(self, input_path: str, output_path: str, season: str) -> None:
        logger.info("Job started — input=%s  season=%s", input_path, season)

        raw_df       = self._read_input(input_path, season)
        matches_df   = self._build_match_summary(raw_df)
        league_table = self._calculate_league_table(matches_df, season)
        self._write_output(league_table, output_path, season)

        logger.info("Job complete — results written to: %s", output_path)
        self.spark.stop()

    # ------------------------------------------------------------------
    # STAGE 1: Read & filter
    # ------------------------------------------------------------------
    def _read_input(self, path: str, season: str) -> DataFrame:
        """
        Reads CSV or Parquet. If the path ends with .csv, infers format;
        otherwise tries Parquet (preferred for production).
        """
        logger.info("Reading input: %s", path)

        if path.endswith(".csv"):
            df = (
                self.spark.read
                .option("header", "true")
                .option("dateFormat", "yyyy-MM-dd")
                .option("nullValue", "")
                .schema(RAW_EVENT_SCHEMA)
                .csv(path)
            )
        else:
            # Parquet with partition pruning — Spark only reads season=2023-24/
            df = (
                self.spark.read
                .parquet(path)
                .filter(F.col("season") == season)
            )

        # Enforce season filter (CSV has no partition directory)
        df = df.filter(F.col("season") == season)

        # Drop rows without a match_id (our core business key)
        df = df.dropna(subset=["match_id"])

        logger.info("Rows after filter: %d", df.count())
        return df

    # ------------------------------------------------------------------
    # STAGE 2: Build per-match summary (one row per team per match)
    # ------------------------------------------------------------------
    def _build_match_summary(self, df: DataFrame) -> DataFrame:
        """
        Collapse the event-grain DataFrame to match-grain.
        One row per (match_id, team, is_home_team) with final score.

        We use a UNION to stack home and away perspectives, then
        join back the opponent's score for GD calculation.
        """
        logger.info("Building match-level summary")

        # Deduplicate to one row per (match_id, home_team) — scores are stable
        match_meta = (
            df.select("match_id", "season", "home_team", "away_team",
                      "home_score", "away_score", "match_date")
            .dropna(subset=["home_score", "away_score"])
            .dropDuplicates(["match_id"])
            .persist()   # Cache — we reference this twice (home + away union)
        )
        match_meta.count()  # Trigger persist materialisation
        logger.info("Distinct matches: %d", match_meta.count())

        # Home perspective
        home_df = match_meta.select(
            F.col("match_id"),
            F.col("season"),
            F.col("home_team").alias("team"),
            F.col("home_score").alias("goals_for"),
            F.col("away_score").alias("goals_against"),
            F.lit(True).alias("is_home"),
        )

        # Away perspective
        away_df = match_meta.select(
            F.col("match_id"),
            F.col("season"),
            F.col("away_team").alias("team"),
            F.col("away_score").alias("goals_for"),
            F.col("home_score").alias("goals_against"),
            F.lit(False).alias("is_home"),
        )

        # Stack both perspectives
        all_results = home_df.union(away_df)

        # Derive result flag columns
        results_with_flags = all_results.withColumn(
            "is_win",  (F.col("goals_for") > F.col("goals_against")).cast(IntegerType())
        ).withColumn(
            "is_draw", (F.col("goals_for") == F.col("goals_against")).cast(IntegerType())
        ).withColumn(
            "is_loss", (F.col("goals_for") < F.col("goals_against")).cast(IntegerType())
        )

        match_meta.unpersist()
        return results_with_flags

    # ------------------------------------------------------------------
    # STAGE 3: Aggregate to league table
    # ------------------------------------------------------------------
    def _calculate_league_table(
        self, matches_df: DataFrame, season: str
    ) -> DataFrame:
        """
        Group by team and aggregate all result metrics.
        Adds ranking position using a Window function on points + GD.
        """
        logger.info("Calculating league table for season: %s", season)

        standings = matches_df.groupBy("season", "team").agg(
            F.count("*").alias("played"),
            F.sum("is_win").alias("won"),
            F.sum("is_draw").alias("drawn"),
            F.sum("is_loss").alias("lost"),
            F.sum("goals_for").alias("goals_for"),
            F.sum("goals_against").alias("goals_against"),
            # Goal difference
            (F.sum("goals_for") - F.sum("goals_against")).alias("goal_difference"),
            # 3 pts for win, 1 for draw
            (F.sum("is_win") * 3 + F.sum("is_draw")).alias("points"),
        )

        # Rank teams by standard Premier League tiebreak rules:
        # 1. Points (desc)  2. GD (desc)  3. Goals For (desc)  4. Team name (asc)
        rank_window = Window.orderBy(
            F.desc("points"),
            F.desc("goal_difference"),
            F.desc("goals_for"),
            F.asc("team"),
        )

        final_table = (
            standings
            .withColumn("position", F.rank().over(rank_window))
            .select(
                "position", "season", "team",
                "played", "won", "drawn", "lost",
                "goals_for", "goals_against", "goal_difference", "points",
            )
            .orderBy("position")
        )

        logger.info("League table computed — %d teams", final_table.count())
        return final_table

    # ------------------------------------------------------------------
    # STAGE 4: Write output
    # ------------------------------------------------------------------
    def _write_output(
        self, df: DataFrame, output_path: str, season: str
    ) -> None:
        """
        Write the league table to partitioned Parquet.
        Partition by season so downstream queries can prune by year.

        The JDBC write to PostgreSQL is commented out — uncomment and
        add jdbc driver JAR to spark-submit when writing to the DW.
        """
        logger.info("Writing output to: %s", output_path)

        # Show table in console (useful for local testing)
        logger.info("=== League Table (season %s) ===", season)
        df.show(truncate=False)

        # --- Write Parquet (primary storage) --------------------------
        (
            df.write
            .mode("overwrite")
            # Partition by season so historical seasons are isolated
            .partitionBy("season")
            .parquet(output_path)
        )
        logger.info("Parquet written → %s/season=%s/", output_path, season)

        # --- Write to PostgreSQL via JDBC (uncomment for production) --
        # Requires: spark-submit --jars postgresql-42.x.x.jar ...
        #
        # pg_props = {
        #     "user":     os.getenv("DB_USER", "football_user"),
        #     "password": os.getenv("DB_PASS", "password"),
        #     "driver":   "org.postgresql.Driver",
        # }
        # (
        #     df.write
        #     .jdbc(
        #         url   = "jdbc:postgresql://localhost:5432/football_db",
        #         table = "football_dw.mv_league_table_spark",
        #         mode  = "overwrite",
        #         properties = pg_props,
        #     )
        # )
        # logger.info("Written to PostgreSQL table mv_league_table_spark")

    # ------------------------------------------------------------------
    # UTILITY: read back and display output (for CI validation)
    # ------------------------------------------------------------------
    def read_and_display(self, output_path: str, season: str) -> DataFrame:
        df = self.spark.read.parquet(output_path).filter(F.col("season") == season)
        df.show(truncate=False)
        return df


# ===========================================================================
# CLI entry point
# ===========================================================================
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PySpark Football League Table Job")
    parser.add_argument(
        "--input",   required=True,
        help="Input path: CSV file or Parquet directory (HDFS or local)"
    )
    parser.add_argument(
        "--output",  required=True,
        help="Output path for partitioned Parquet (e.g. data/processed/league_table)"
    )
    parser.add_argument(
        "--season",  default="2023-24",
        help="Season to process (e.g. '2023-24')"
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    job  = SparkLeagueTableJob()
    job.run(
        input_path  = args.input,
        output_path = args.output,
        season      = args.season,
    )
