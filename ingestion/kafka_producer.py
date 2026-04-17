"""
ingestion/kafka_producer.py
============================
Simulates a live match-event feed by publishing JSON messages to a Kafka topic.

In a real system this script would be replaced by a connector that reads from
the official football data provider API (e.g. Opta, StatsBomb, Football-Data.org)
and pushes normalised events onto the same topic.

Message schema (JSON):
  {
    "event_id":      "uuid-v4",
    "match_id":      "M-2024-001",
    "event_type":    "GOAL",
    "event_minute":  78,
    "team":          "Liverpool FC",
    "player_name":   "Mohamed Salah",
    "is_home_team":  true,
    "score_home":    2,
    "score_away":    1,
    "timestamp_utc": "2024-03-16T19:45:33Z"
  }

Usage:
  # Simulate a single match at 1-second intervals
  python ingestion/kafka_producer.py --match-id M-2024-001 --interval 1.0

  # Fast-forward a whole match (no sleep)
  python ingestion/kafka_producer.py --match-id M-2024-001 --interval 0

Dependencies:
  pip install confluent-kafka faker python-dotenv
"""

import os
import json
import time
import uuid
import random
import logging
import argparse
from datetime import datetime, timezone
from typing import Optional

from confluent_kafka import Producer, KafkaException
from faker import Faker
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("kafka_producer")

fake = Faker("en_GB")

# ---------------------------------------------------------------------------
# Kafka configuration
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC              = os.getenv("KAFKA_MATCH_EVENTS_TOPIC", "match-events")

PRODUCER_CONFIG = {
    "bootstrap.servers":  KAFKA_BOOTSTRAP_SERVERS,
    # Reliability: wait for all in-sync replicas — required when idempotence is on
    "acks":               "all",
    # Retry up to 5 times on transient errors before giving up
    "retries":            5,
    # Batch messages for up to 10ms to improve throughput
    "linger.ms":          10,
    # Compress messages for network efficiency
    "compression.type":   "lz4",
    # Idempotent producer — prevents duplicate messages on retry
    "enable.idempotence": True,
}

# ---------------------------------------------------------------------------
# Simulated match roster — realistic Premier League names for testing
# ---------------------------------------------------------------------------
MATCH_SCENARIOS = {
    "M-2024-001": {
        "home_team":  "Manchester City FC",
        "away_team":  "Arsenal FC",
        "home_squad": ["Erling Haaland", "Phil Foden", "Kevin De Bruyne",
                       "Rodri", "Bernardo Silva", "Jack Grealish"],
        "away_squad": ["Bukayo Saka", "Martin Odegaard", "Gabriel Martinelli",
                       "Declan Rice", "Leandro Trossard", "Kai Havertz"],
    },
    "M-2024-002": {
        "home_team":  "Liverpool FC",
        "away_team":  "Chelsea FC",
        "home_squad": ["Mohamed Salah", "Darwin Nunez", "Luis Diaz",
                       "Trent Alexander-Arnold", "Virgil van Dijk"],
        "away_squad": ["Cole Palmer", "Nicolas Jackson", "Raheem Sterling",
                       "Enzo Fernandez", "Reece James"],
    },
}

# ---------------------------------------------------------------------------
# Event generation helpers
# ---------------------------------------------------------------------------
# Weighted event types — goals are rarer than cards/subs in a real match
EVENT_WEIGHTS = {
    "GOAL":         8,
    "YELLOW_CARD":  20,
    "RED_CARD":     2,
    "SUBSTITUTION": 15,
    "PENALTY":      3,
    "OWN_GOAL":     1,
    "VAR_REVIEW":   5,
}


def _delivery_callback(err, msg) -> None:
    """Called by librdkafka when a message is confirmed delivered (or fails)."""
    if err:
        logger.error("Delivery failed for key=%s: %s", msg.key(), err)
    else:
        logger.debug(
            "Delivered → topic=%s  partition=%d  offset=%d",
            msg.topic(), msg.partition(), msg.offset(),
        )


def generate_match_event(
    match_id: str,
    minute: int,
    score: dict,
    scenario: Optional[dict] = None,
) -> dict:
    """
    Build a single simulated match event dict.

    Args:
        match_id:  Business key of the match (e.g. 'M-2024-001')
        minute:    Current match minute (1–90+)
        score:     Running score {'home': int, 'away': int}
        scenario:  Optional squad/team config from MATCH_SCENARIOS

    Returns:
        Serialisable event dict.
    """
    event_type = random.choices(
        list(EVENT_WEIGHTS.keys()),
        weights=list(EVENT_WEIGHTS.values()),
        k=1,
    )[0]

    is_home = random.choice([True, False])

    if scenario:
        team      = scenario["home_team"] if is_home else scenario["away_team"]
        squad     = scenario["home_squad"] if is_home else scenario["away_squad"]
        player    = random.choice(squad)
    else:
        team   = fake.company() + " FC"
        player = fake.name()

    # Update running score for goal events
    if event_type in ("GOAL", "PENALTY"):
        if is_home:
            score["home"] += 1
        else:
            score["away"] += 1
    elif event_type == "OWN_GOAL":
        # Own goal credits the opposite team
        if is_home:
            score["away"] += 1
        else:
            score["home"] += 1

    event = {
        "event_id":      str(uuid.uuid4()),
        "match_id":      match_id,
        "event_type":    event_type,
        "event_minute":  minute,
        "team":          team,
        "player_name":   player,
        "is_home_team":  is_home,
        "score_home":    score["home"],
        "score_away":    score["away"],
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        # Extra metadata for downstream enrichment
        "source":        "simulated_producer_v1",
        "season":        "2023-24",
    }
    return event


# ===========================================================================
# MatchEventProducer — wraps Confluent Kafka Producer
# ===========================================================================
class MatchEventProducer:

    def __init__(self, config: dict = PRODUCER_CONFIG, topic: str = KAFKA_TOPIC):
        self.topic    = topic
        self.producer = Producer(config)
        logger.info("Kafka Producer initialised → topic: %s", topic)

    def publish(self, event: dict) -> None:
        """Serialise event to JSON and produce to Kafka. Non-blocking."""
        key     = event["match_id"].encode("utf-8")
        payload = json.dumps(event, default=str).encode("utf-8")

        self.producer.produce(
            topic    = self.topic,
            key      = key,
            value    = payload,
            callback = _delivery_callback,
        )
        # poll(0) processes delivery callbacks without blocking
        self.producer.poll(0)

    def simulate_match(
        self,
        match_id: str,
        events_per_match: int = 12,
        interval_sec: float  = 1.0,
    ) -> int:
        """
        Produce `events_per_match` synthetic events spread across 90 minutes.

        Args:
            match_id:        Business key for the match being simulated.
            events_per_match: How many events to generate (real match ≈ 25-40).
            interval_sec:    Sleep between events (set 0 for batch mode).

        Returns:
            Number of messages produced.
        """
        scenario   = MATCH_SCENARIOS.get(match_id)
        score      = {"home": 0, "away": 0}
        # Sample distinct minutes across 90-minute match (random but sorted)
        minutes    = sorted(random.sample(range(1, 92), min(events_per_match, 90)))
        produced   = 0

        logger.info("Simulating %d events for match %s", events_per_match, match_id)

        for minute in minutes:
            event = generate_match_event(match_id, minute, score, scenario)
            try:
                self.publish(event)
                logger.info(
                    "[%s'] %s — %s | Score: %d–%d",
                    str(minute).zfill(3),
                    event["event_type"],
                    event["player_name"],
                    score["home"], score["away"],
                )
                produced += 1
            except KafkaException as exc:
                logger.error("Failed to produce event at minute %d: %s", minute, exc)

            if interval_sec > 0:
                time.sleep(interval_sec)

        # Publish final whistle event
        final_event = {
            "event_id":      str(uuid.uuid4()),
            "match_id":      match_id,
            "event_type":    "FULL_TIME",
            "event_minute":  90,
            "score_home":    score["home"],
            "score_away":    score["away"],
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "source":        "simulated_producer_v1",
        }
        self.publish(final_event)
        produced += 1

        # flush() blocks until all messages are delivered (or timeout)
        remaining = self.producer.flush(timeout=10)
        if remaining:
            logger.warning("%d messages were NOT delivered before flush timeout", remaining)

        logger.info("Simulation complete — %d messages produced", produced)
        return produced

    def close(self) -> None:
        """Flush remaining messages and close the producer."""
        self.producer.flush(timeout=15)
        logger.info("Producer closed cleanly")


# ===========================================================================
# CLI entry point
# ===========================================================================
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Simulate live match Kafka events")
    parser.add_argument("--match-id",  default="M-2024-001",
                        help="Match business key (default: M-2024-001)")
    parser.add_argument("--events",    type=int,   default=12,
                        help="Number of events per match (default: 12)")
    parser.add_argument("--interval",  type=float, default=1.0,
                        help="Sleep seconds between events (default: 1.0, 0=no sleep)")
    parser.add_argument("--topic",     default=KAFKA_TOPIC,
                        help=f"Kafka topic (default: {KAFKA_TOPIC})")
    return parser.parse_args()


if __name__ == "__main__":
    args     = parse_args()
    producer = MatchEventProducer(topic=args.topic)
    try:
        count = producer.simulate_match(
            match_id         = args.match_id,
            events_per_match = args.events,
            interval_sec     = args.interval,
        )
        print(f"\n✓ Produced {count} messages to topic '{args.topic}'")
    finally:
        producer.close()