"""
ingestion/kafka_consumer.py
============================
Consumes live match events from the Kafka 'match-events' topic and persists
them to the Fact_Match_Events table via micro-batch inserts.

Design choices:
  • Consumer group 'football-events-cg' — enables horizontal scaling.
    Multiple consumer instances will each handle a subset of partitions.
  • Manual offset commit after successful DB write — prevents data loss on crash.
  • Micro-batch buffering — accumulates messages for up to FLUSH_INTERVAL seconds
    (or BATCH_SIZE messages) before writing to DB, reducing per-row overhead.

Usage:
  python ingestion/kafka_consumer.py --group football-events-cg

Dependencies:
  pip install confluent-kafka sqlalchemy psycopg2-binary python-dotenv
"""

import os
import json
import signal
import logging
from datetime import datetime, timezone
from typing import Optional

from confluent_kafka import Consumer, KafkaError, KafkaException
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("kafka_consumer")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC              = os.getenv("KAFKA_MATCH_EVENTS_TOPIC", "match-events")
DB_URL                   = os.getenv("FOOTBALL_DB_URL",
                                     "postgresql+psycopg2://football_user:password@localhost:5432/football_db")
DB_SCHEMA   = "football_dw"

BATCH_SIZE     = int(os.getenv("CONSUMER_BATCH_SIZE",     "50"))    # max messages before flush
FLUSH_INTERVAL = float(os.getenv("CONSUMER_FLUSH_INTERVAL", "5.0")) # max seconds before flush
POLL_TIMEOUT   = 1.0   # seconds to wait per poll() call


# ===========================================================================
# MatchEventConsumer
# ===========================================================================
class MatchEventConsumer:

    def __init__(self, group_id: str = "football-events-cg"):
        self.engine     = create_engine(DB_URL, pool_pre_ping=True)
        self._running   = True
        self._buffer: list[dict] = []
        self._last_flush = datetime.now(timezone.utc)

        self.consumer = Consumer({
            "bootstrap.servers":        KAFKA_BOOTSTRAP_SERVERS,
            "group.id":                 group_id,
            # Earliest: re-process from the beginning on a fresh consumer group.
            # Change to 'latest' for production consumers that should only see new msgs.
            "auto.offset.reset":        "earliest",
            # Disable auto-commit — we commit manually AFTER successful DB write
            "enable.auto.commit":       False,
            # If the consumer is paused > 6 min, Kafka removes it from the group
            "session.timeout.ms":       30000,
            "max.poll.interval.ms":     300000,
        })
        self.consumer.subscribe([KAFKA_TOPIC])
        logger.info("Consumer subscribed to topic '%s' (group: %s)", KAFKA_TOPIC, group_id)

        # Graceful shutdown on SIGINT / SIGTERM
        signal.signal(signal.SIGINT,  self._shutdown_handler)
        signal.signal(signal.SIGTERM, self._shutdown_handler)

    # ------------------------------------------------------------------
    def run(self) -> None:
        """Main polling loop. Runs until SIGINT/SIGTERM."""
        logger.info("Consumer running — press Ctrl+C to stop")
        try:
            while self._running:
                msg = self.consumer.poll(timeout=POLL_TIMEOUT)

                if msg is None:
                    # No message within poll timeout — check if flush is due
                    self._flush_if_ready(force=False)
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # End of partition — not an error, just no new messages
                        logger.debug("Reached end of partition %d", msg.partition())
                    else:
                        raise KafkaException(msg.error())
                    continue

                # Valid message — parse and buffer
                event = self._parse_message(msg)
                if event:
                    self._buffer.append(event)
                    logger.info(
                        "Buffered [%s] event_type=%s  match=%s  minute=%s",
                        len(self._buffer), event.get("event_type"),
                        event.get("match_id"), event.get("event_minute"),
                    )

                # Flush if batch size or time interval reached
                self._flush_if_ready(force=False)

        finally:
            # Flush remaining buffered messages before exit
            if self._buffer:
                logger.info("Flushing %d remaining buffered events", len(self._buffer))
                self._flush_to_db(self._buffer)
                self._buffer.clear()
            self.consumer.close()
            logger.info("Consumer closed cleanly")

    # ------------------------------------------------------------------
    def _parse_message(self, msg) -> Optional[dict]:
        """Deserialise Kafka message value from JSON. Returns None on error."""
        try:
            return json.loads(msg.value().decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.error("Failed to parse message at offset %d: %s", msg.offset(), exc)
            return None

    # ------------------------------------------------------------------
    def _flush_if_ready(self, force: bool = False) -> None:
        """Write buffer to DB if batch size OR time interval thresholds are met."""
        now     = datetime.now(timezone.utc)
        elapsed = (now - self._last_flush).total_seconds()
        should_flush = (
            force
            or len(self._buffer) >= BATCH_SIZE
            or (elapsed >= FLUSH_INTERVAL and self._buffer)
        )
        if should_flush and self._buffer:
            self._flush_to_db(self._buffer.copy())
            self._buffer.clear()
            self._last_flush = now
            # Commit offsets only after successful DB write (at-least-once semantics)
            self.consumer.commit(asynchronous=False)
            logger.info("Committed Kafka offsets after successful DB flush")

    # ------------------------------------------------------------------
    def _flush_to_db(self, events: list[dict]) -> None:
        """Bulk insert a batch of events into Fact_Match_Events."""
        if not events:
            return

        logger.info("Flushing %d events to database", len(events))
        try:
            with self.engine.begin() as conn:
                for event in events:
                    event_type = str(event.get("event_type", "")).upper()

                    # Resolve team_key from team name
                    team_key = conn.execute(text(
                        f"SELECT team_key FROM {DB_SCHEMA}.Dim_Team WHERE team_name = :n"
                    ), {"n": event.get("team")}).scalar()

                    # Resolve match_key from match_id
                    match_key = conn.execute(text(
                        f"SELECT match_key FROM {DB_SCHEMA}.Dim_Match WHERE match_id = :m"
                    ), {"m": event.get("match_id")}).scalar()

                    if not match_key or not team_key:
                        logger.warning(
                            "Dropping event %s — unresolvable FK (match=%s, team=%s)",
                            event.get("event_id"), match_key, team_key,
                        )
                        continue

                    # Resolve time_key from event timestamp
                    ts_str   = event.get("timestamp_utc")
                    evt_date = datetime.fromisoformat(ts_str).date() if ts_str else None
                    time_key = conn.execute(text(
                        f"SELECT time_key FROM {DB_SCHEMA}.Dim_Time WHERE full_date = :d"
                    ), {"d": evt_date}).scalar()

                    conn.execute(text(f"""
                        INSERT INTO {DB_SCHEMA}.Fact_Match_Events
                            (match_key, team_key, time_key, event_type,
                             event_minute, is_home_team,
                             goals_scored, yellow_cards, red_cards,
                             score_home_at_event, score_away_at_event,
                             source_system, ingested_at)
                        VALUES
                            (:mk, :tk, :dtk, :et,
                             :em, :iht,
                             :gs, :yc, :rc,
                             :sh, :sa,
                             'kafka_stream', NOW())
                    """), {
                        "mk":  match_key,
                        "tk":  team_key,
                        "dtk": time_key,
                        "et":  event_type,
                        "em":  int(event.get("event_minute", 0)),
                        "iht": bool(event.get("is_home_team", False)),
                        "gs":  1 if event_type == "GOAL"        else 0,
                        "yc":  1 if event_type == "YELLOW_CARD" else 0,
                        "rc":  1 if event_type == "RED_CARD"    else 0,
                        "sh":  event.get("score_home"),
                        "sa":  event.get("score_away"),
                    })

            logger.info("Successfully inserted %d events", len(events))

        except Exception as exc:
            logger.error("DB flush failed — events will be retried: %s", exc)
            raise   # Re-raise so the caller (run loop) can handle / alert

    # ------------------------------------------------------------------
    def _shutdown_handler(self, signum, frame) -> None:
        logger.info("Shutdown signal received (%s) — draining buffer…", signum)
        self._running = False


# ===========================================================================
# CLI entry point
# ===========================================================================
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Football match events Kafka consumer")
    parser.add_argument("--group", default="football-events-cg",
                        help="Kafka consumer group ID")
    args = parse_args = parser.parse_args()

    consumer = MatchEventConsumer(group_id=args.group)
    consumer.run()
