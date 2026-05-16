"""
scripts/kafka/drip_insert.py
Live demo drip — inserts one synthetic activity at a time into activity_events.

Each INSERT represents an activity that just finished (date_fin = NOW(),
date_debut = NOW() - duration). Picked up by Debezium from the PostgreSQL WAL
and published to the Redpanda topic `activity_events` in real time. Run this
during a demo to show the full pipeline live: INSERT → WAL → Debezium → Redpanda → Slack.

Usage (from SportDataSolution/):
----------------------------------------------------------------------
# Standard demo — one event every 10 seconds, runs until Ctrl+C:
    python scripts/kafka/drip_insert.py

# Faster drip — one event every 3 seconds:
    python scripts/kafka/drip_insert.py --rate 3

# Limited run — insert exactly 5 events then stop:
    python scripts/kafka/drip_insert.py --count 5

# Both flags together — 5 events, one every 3 seconds:
    python scripts/kafka/drip_insert.py --count 5 --rate 3
----------------------------------------------------------------------

Requirements:
- Stack must be running (PostgreSQL + Debezium/Kafka Connect).
- .env must be present at SportDataSolution/ root.
- sport_declared table must be populated (Step 2 done).
- Debezium connector registered on the activity_events table (Step 5).
  Without Step 5, INSERTs land in PostgreSQL but are not streamed to Redpanda.

Security:
- Credentials from env vars only — never hardcoded.
- No PII logged — employee IDs and sport types only.
"""

import argparse
import logging
import os
import random
import signal
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Bootstrap
# ---------------------------------------------------------------------------
load_dotenv(dotenv_path=Path(__file__).resolve().parent.parent.parent / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
DEFAULT_RATE = int(os.getenv("KAFKA_PRODUCER_DRIP_RATE_SECONDS", "10"))

DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST",     "localhost"),
    "port":     int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname":   os.getenv("POSTGRES_DB",       "sportdata"),
    "user":     os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

# ---------------------------------------------------------------------------
# Per-sport config — distance range (meters, None = not applicable) + duration
# range (minutes). Mirrors generate_activities.py — kept self-contained so
# this script can be run independently without importing the generator.
# ---------------------------------------------------------------------------
SPORT_CONFIG: dict[str, dict] = {
    "Running":        {"has_distance": True,  "distance_range": (3_000, 15_000), "duration_range": (20,  90)},
    "Natation":       {"has_distance": True,  "distance_range": (500,   3_000),  "duration_range": (30,  90)},
    "Randonnée":      {"has_distance": True,  "distance_range": (5_000, 25_000), "duration_range": (60, 300)},
    "Tennis":         {"has_distance": False, "distance_range": None,            "duration_range": (45, 120)},
    "Football":       {"has_distance": True,  "distance_range": (5_000, 12_000), "duration_range": (60,  90)},
    "Badminton":      {"has_distance": False, "distance_range": None,            "duration_range": (30,  75)},
    "Basketball":     {"has_distance": False, "distance_range": None,            "duration_range": (45,  90)},
    "Boxe":           {"has_distance": False, "distance_range": None,            "duration_range": (45,  75)},
    "Escalade":       {"has_distance": False, "distance_range": None,            "duration_range": (60, 150)},
    "Judo":           {"has_distance": False, "distance_range": None,            "duration_range": (60,  90)},
    "Rugby":          {"has_distance": True,  "distance_range": (5_000, 12_000), "duration_range": (60,  90)},
    "Triathlon":      {"has_distance": True,  "distance_range": (10_000, 51_500),"duration_range": (60, 180)},
    "Voile":          {"has_distance": False, "distance_range": None,            "duration_range": (120,360)},
    "Tennis De Table":{"has_distance": False, "distance_range": None,            "duration_range": (30,  60)},
    "Équitation":     {"has_distance": True,  "distance_range": (3_000, 15_000), "duration_range": (60, 180)},
}

INSERT_SQL = """
    INSERT INTO activity_events
        (id_salarie, date_debut, sport_type, distance_m, date_fin, commentaire)
    VALUES
        (%s, %s, %s, %s, %s, %s)
    RETURNING id
"""

# ---------------------------------------------------------------------------
# Graceful shutdown on Ctrl+C
# ---------------------------------------------------------------------------
_running = True

def _handle_sigint(sig, frame):
    global _running
    log.info("Interrupt received — stopping after current insert.")
    _running = False

signal.signal(signal.SIGINT, _handle_sigint)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def fetch_employees(conn) -> list[tuple[int, str]]:
    """Return list of (id_salarie, sport_declared) for all employees with a declared sport."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id_salarie, sport_declared "
            "FROM sport_declared "
            "WHERE sport_declared IS NOT NULL"
        )
        return cur.fetchall()


def generate_activity(id_salarie: int, sport: str) -> tuple:
    """
    Build one activity row for the given employee + sport.
    date_fin   = now (live demo — activity just finished).
    date_debut = date_fin - random duration from sport config.
    """
    cfg = SPORT_CONFIG[sport]
    now = datetime.now().replace(second=0, microsecond=0)

    distance_m = (
        random.randint(*cfg["distance_range"]) if cfg["has_distance"] else None
    )
    duration_minutes = random.randint(*cfg["duration_range"])
    date_debut = now - timedelta(minutes=duration_minutes)

    return (id_salarie, date_debut, sport, distance_m, now, None)


def insert_activity(conn, row: tuple) -> int:
    """Insert one activity row, return the generated id."""
    with conn.cursor() as cur:
        cur.execute(INSERT_SQL, row)
        activity_id = cur.fetchone()[0]
    conn.commit()
    return activity_id


def log_insert(activity_id: int, row: tuple) -> None:
    """Log insert summary — no PII, no employee names."""
    id_salarie, date_debut, sport, distance_m, date_fin, _ = row
    duration_min = int((date_fin - date_debut).total_seconds() / 60)
    dist_str = f"{distance_m / 1000:.1f} km" if distance_m else "no distance"
    log.info(
        "Inserted activity #%d | employee=%d | sport=%s | %s | duration=%d min",
        activity_id, id_salarie, sport, dist_str, duration_min,
    )

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Live demo drip — inserts one activity at a time into activity_events."
    )
    parser.add_argument(
        "--rate", type=int, default=DEFAULT_RATE,
        help=f"Seconds between inserts (default: {DEFAULT_RATE}s from KAFKA_PRODUCER_DRIP_RATE_SECONDS).",
    )
    parser.add_argument(
        "--count", type=int, default=None,
        help="Stop after N inserts. Omit to run indefinitely until Ctrl+C.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    rate    = args.rate
    max_count = args.count

    log.info("=== Drip insert starting ===")
    log.info("Rate: %ds between inserts | Limit: %s",
             rate, f"{max_count} events" if max_count else "unlimited (Ctrl+C to stop)")

    # -- Connect -----------------------------------------------------------
    log.info("Connecting to PostgreSQL at %s:%s db=%s",
             DB_CONFIG["host"], DB_CONFIG["port"], DB_CONFIG["dbname"])
    try:
        conn = psycopg2.connect(**DB_CONFIG)
    except psycopg2.OperationalError as e:
        log.error("Cannot connect to PostgreSQL: %s", e)
        sys.exit(1)

    # -- Fetch employee pool -----------------------------------------------
    employees = fetch_employees(conn)
    if not employees:
        log.error("No employees with a declared sport found — run referential_ingestion DAG first.")
        conn.close()
        sys.exit(1)

    log.info("Employee pool: %d employees with a declared sport.", len(employees))
    log.info("Ready — inserting every %ds. Press Ctrl+C to stop.\n", rate)

    # -- Drip loop ---------------------------------------------------------
    inserted = 0
    try:
        while _running:
            if max_count and inserted >= max_count:
                log.info("Reached limit of %d inserts — stopping.", max_count)
                break

            id_salarie, sport = random.choice(employees)

            if sport not in SPORT_CONFIG:
                log.warning("No config for sport '%s' — skipping.", sport)
                continue

            row = generate_activity(id_salarie, sport)
            activity_id = insert_activity(conn, row)
            log_insert(activity_id, row)
            inserted += 1

            if _running and (max_count is None or inserted < max_count):
                time.sleep(rate)

    finally:
        conn.close()
        log.info("=== Drip insert stopped. Total inserted this session: %d ===", inserted)


if __name__ == "__main__":
    main()
