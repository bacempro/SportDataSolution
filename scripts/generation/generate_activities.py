"""
scripts/generation/generate_activities.py
Generate 12 months of synthetic Strava-like activity records.

Rules:
- Only generates activities for employees with a declared sport (NULL → 0 rows).
- sport_type = employee's normalized sport_declared — no type randomization.
- Seeded via DATA_GEN_SEED for full reproducibility.
- Per-sport config: distance range (nullable for non-distance sports), duration range, comments.
- Frequency profile (low / medium / high) assigned once per employee from seed.
- Comments: 2–3 predefined French strings per sport, 80% NULL.
- Security: only aggregate counts logged — no PII.

Usage:
    python scripts/generation/generate_activities.py

Expects .env at SportDataSolution/ root (or env vars already set).
"""

import logging
import os
import random
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2
import psycopg2.extras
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
# Parameters — all from env, never hardcoded
# ---------------------------------------------------------------------------
SEED   = int(os.getenv("DATA_GEN_SEED",   "42"))
MONTHS = int(os.getenv("DATA_GEN_MONTHS", "12"))

DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST",     "localhost"),
    "port":     int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname":   os.getenv("POSTGRES_DB",       "sportdata"),
    "user":     os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

# ---------------------------------------------------------------------------
# Per-sport config
# Keys must match normalized sport_declared values in the DB (title-cased).
# has_distance: False → distance_m is NULL (e.g. climbing, court sports).
# distance_range: (min_m, max_m) — only used when has_distance=True.
# duration_range: (min_minutes, max_minutes).
# comments: 2–3 short French strings used with 20% probability.
# ---------------------------------------------------------------------------
SPORT_CONFIG: dict[str, dict] = {
    "Running": {
        "has_distance":   True,
        "distance_range": (3_000, 15_000),
        "duration_range": (20, 90),
        "comments": [
            "Belle foulée ce matin !",
            "Jambes lourdes mais objectif atteint.",
            "Run matinal avant le bureau.",
        ],
    },
    "Natation": {
        "has_distance":   True,
        "distance_range": (500, 3_000),
        "duration_range": (30, 90),
        "comments": [
            "Super séance en piscine.",
            "Crawl et brasse au programme.",
            "40 longueurs, pas mal pour un lundi.",
        ],
    },
    "Randonnée": {
        "has_distance":   True,
        "distance_range": (5_000, 25_000),
        "duration_range": (60, 300),
        "comments": [
            "Magnifique balade en nature.",
            "Sentiers bien balisés, vue imprenable.",
            "Les jambes parlent, la tête se tait.",
        ],
    },
    "Tennis": {
        "has_distance":   False,
        "distance_range": None,
        "duration_range": (45, 120),
        "comments": [
            "Match serré, tie-break décisif.",
            "Service au point aujourd'hui.",
            "Bonne session d'entraînement.",
        ],
    },
    "Football": {
        "has_distance":   True,
        "distance_range": (5_000, 12_000),
        "duration_range": (60, 90),
        "comments": [
            "Match du dimanche, bonne ambiance.",
            "Deux buts et bonne humeur.",
            "Entraînement collectif productif.",
        ],
    },
    "Badminton": {
        "has_distance":   False,
        "distance_range": None,
        "duration_range": (30, 75),
        "comments": [
            "Échanges rapides, smash gagnant.",
            "Match en double très sympa.",
            "Réflexes au top ce soir.",
        ],
    },
    "Basketball": {
        "has_distance":   False,
        "distance_range": None,
        "duration_range": (45, 90),
        "comments": [
            "Match 3x3, bonne défense.",
            "Entraînement intensif sous le panier.",
            "Dernier tir à la sirène.",
        ],
    },
    "Boxe": {
        "has_distance":   False,
        "distance_range": None,
        "duration_range": (45, 75),
        "comments": [
            "Rounds intenses au sac.",
            "Sparring productif ce soir.",
            "Crochet gauche en progrès.",
        ],
    },
    "Escalade": {
        "has_distance":   False,
        "distance_range": None,
        "duration_range": (60, 150),
        "comments": [
            "Voie 6b réussie au second essai !",
            "Bloc difficile mais très motivant.",
            "Grimpée en salle, bras en feu.",
        ],
    },
    "Judo": {
        "has_distance":   False,
        "distance_range": None,
        "duration_range": (60, 90),
        "comments": [
            "Ippon du soir, propre.",
            "Randori intense, bonne technique.",
            "Préparation passage de grade.",
        ],
    },
    "Rugby": {
        "has_distance":   True,
        "distance_range": (5_000, 12_000),
        "duration_range": (60, 90),
        "comments": [
            "Match de championnat, essai transformé.",
            "Mêlée efficace, belle victoire.",
            "Plaquages propres ce week-end.",
        ],
    },
    "Triathlon": {
        "has_distance":   True,
        "distance_range": (10_000, 51_500),   # sprint → olympique
        "duration_range": (60, 180),
        "comments": [
            "Natation-vélo-course : objectif accompli.",
            "Belle transition vélo → course.",
            "Encore un triathlon dans les jambes.",
        ],
    },
    "Voile": {
        "has_distance":   False,
        "distance_range": None,
        "duration_range": (120, 360),
        "comments": [
            "Beau vent portant aujourd'hui.",
            "Navigation côtière, conditions parfaites.",
            "Régate du week-end, podium en vue.",
        ],
    },
    "Tennis De Table": {
        "has_distance":   False,
        "distance_range": None,
        "duration_range": (30, 60),
        "comments": [
            "Sets serrés, service coupé gagnant.",
            "Match amical au club ce soir.",
            "Reflexes au rendez-vous.",
        ],
    },
    "Équitation": {
        "has_distance":   True,
        "distance_range": (3_000, 15_000),
        "duration_range": (60, 180),
        "comments": [
            "Belle balade à cheval en forêt.",
            "Galop matinal, cheval en forme.",
            "Dressage du week-end, progrès notables.",
        ],
    },
}

# ---------------------------------------------------------------------------
# Frequency profiles — probability of generating 1 activity in a given week.
# Each week is an independent Bernoulli trial: activity happens with prob p.
#
# Calibrated for YTD eligibility (wellness_days threshold = 15 activities).
# The eligibility model counts activities from Jan 1 of the current year,
# so with ~21 weeks of YTD data (Jan–May), probabilities must be high
# enough for active employees to realistically reach 15 activities.
#
# Expected YTD activities (~21 weeks):
#   low    p=0.30 → ~6.3   → almost none hit 15
#   medium p=0.55 → ~11.6  → a few hit 15 through variance
#   high   p=0.80 → ~16.8  → most hit 15
# Weights: 25% low / 40% medium / 35% high.
# Result: ~35–45% of sport-declaring employees qualify for wellness days.
# ---------------------------------------------------------------------------
PROFILES = {
    "low":    0.30,
    "medium": 0.55,
    "high":   0.80,
}
PROFILE_NAMES   = ["low", "medium", "high"]
PROFILE_WEIGHTS = [0.25, 0.40, 0.35]

COMMENT_NULL_RATE = 0.80   # 80% of activities have no comment

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def get_date_range(months: int) -> tuple[datetime, datetime]:
    """Return (start, end) covering the last `months` months up to today midnight."""
    end   = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    start = end - timedelta(days=months * 30)
    return start, end


def random_timestamp_in_week(week_start: datetime, rng: random.Random) -> datetime:
    """
    Pick a random timestamp within the week starting at week_start.
    Weekends → morning slot (08–12h). Weekdays → evening slot (17–21h).
    """
    day_offset = rng.randint(0, 6)
    day = week_start + timedelta(days=day_offset)
    if day.weekday() >= 5:      # Saturday or Sunday
        hour = rng.randint(8, 12)
    else:                        # Monday–Friday
        hour = rng.randint(17, 21)
    minute = rng.randint(0, 59)
    return day.replace(hour=hour, minute=minute, second=0, microsecond=0)


def build_activity_row(
    id_salarie: int,
    sport: str,
    date_debut: datetime,
    rng: random.Random,
) -> tuple:
    """
    Return a row tuple ready for INSERT:
    (id_salarie, date_debut, sport_type, distance_m, date_fin, commentaire)
    """
    cfg = SPORT_CONFIG[sport]

    distance_m = (
        rng.randint(*cfg["distance_range"]) if cfg["has_distance"] else None
    )
    duration_minutes = rng.randint(*cfg["duration_range"])
    date_fin = date_debut + timedelta(minutes=duration_minutes)

    commentaire = (
        None
        if rng.random() < COMMENT_NULL_RATE
        else rng.choice(cfg["comments"])
    )

    return (id_salarie, date_debut, sport, distance_m, date_fin, commentaire)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

INSERT_SQL = """
    INSERT INTO activity_events
        (id_salarie, date_debut, sport_type, distance_m, date_fin, commentaire)
    VALUES %s
"""


def main() -> None:
    rng = random.Random(SEED)

    log.info("Seed=%d | Months=%d", SEED, MONTHS)

    # -- Connect -------------------------------------------------------
    log.info(
        "Connecting to PostgreSQL at %s:%s db=%s",
        DB_CONFIG["host"], DB_CONFIG["port"], DB_CONFIG["dbname"],
    )
    try:
        conn = psycopg2.connect(**DB_CONFIG)
    except psycopg2.OperationalError as e:
        log.error("Cannot connect to PostgreSQL: %s", e)
        raise

    try:
        # -- Fetch employees with a declared sport ---------------------
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id_salarie, sport_declared "
                "FROM sport_declared "
                "WHERE sport_declared IS NOT NULL"
            )
            employees = cur.fetchall()

        log.info("%d employees with a declared sport", len(employees))

        unknown_sports = {
            sport for _, sport in employees if sport not in SPORT_CONFIG
        }
        if unknown_sports:
            log.warning(
                "Unknown sport(s) in DB (no config) — rows skipped: %s",
                unknown_sports,
            )

        # -- Generate --------------------------------------------------
        start, end = get_date_range(MONTHS)
        log.info("Date window: %s → %s", start.date(), end.date())

        rows: list[tuple] = []
        profile_counts: dict[str, int] = {p: 0 for p in PROFILES}

        for id_salarie, sport in employees:
            if sport not in SPORT_CONFIG:
                continue

            profile = rng.choices(PROFILE_NAMES, weights=PROFILE_WEIGHTS, k=1)[0]
            profile_counts[profile] += 1
            p_week = PROFILES[profile]

            week = start
            while week < end:
                if rng.random() < p_week:
                    date_debut = random_timestamp_in_week(week, rng)
                    if date_debut < end:
                        rows.append(build_activity_row(id_salarie, sport, date_debut, rng))
                week += timedelta(weeks=1)

        log.info(
            "Profile distribution — low: %d | medium: %d | high: %d",
            profile_counts["low"], profile_counts["medium"], profile_counts["high"],
        )
        log.info("Total rows generated: %d", len(rows))

        # -- Bulk insert -----------------------------------------------
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, INSERT_SQL, rows, page_size=1_000)
        conn.commit()
        log.info("Inserted %d rows into activity_events.", len(rows))

    finally:
        conn.close()


if __name__ == "__main__":
    main()
