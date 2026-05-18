"""
consumer_slack.py — Slack consumer for activity_events CDC stream.

Reads Debezium INSERT events from the Redpanda topic `activity_events`,
parses the envelope, looks up the employee name, formats a Slack message,
and posts it to the configured channel.

Run (host, PowerShell, from SportDataSolution/):
    python scripts/kafka/consumer_slack.py

Stops cleanly on Ctrl+C.
"""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from kafka import KafkaConsumer
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

# ---------------------------------------------------------------------------
# Environment
# ---------------------------------------------------------------------------
load_dotenv(dotenv_path=Path(__file__).resolve().parent.parent.parent / ".env")

REDPANDA_BROKER  = os.environ["REDPANDA_BROKER"]    # localhost:9092
KAFKA_TOPIC      = os.environ["KAFKA_TOPIC"]         # activity_events
SLACK_BOT_TOKEN  = os.environ["SLACK_BOT_TOKEN"]
SLACK_CHANNEL_ID = os.environ["SLACK_CHANNEL_ID"]

POSTGRES_HOST     = os.environ["POSTGRES_HOST"]      # localhost
POSTGRES_PORT     = int(os.environ["POSTGRES_PORT"]) # 5433
POSTGRES_USER     = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]
POSTGRES_DB       = os.environ["POSTGRES_DB"]

# ---------------------------------------------------------------------------
# Per-sport metadata — drives message formatting.
# verb:    used in the with-distance template ("Tu viens de {verb} X km")
# article: used in the no-distance template ("faire {article}{sport} pendant X min")
# emoji:   appended at the end of every message
# has_distance: must stay in sync with generate_activities.py SPORT_CONFIG
# ---------------------------------------------------------------------------
SPORT_META: dict[str, dict] = {
    "Running":         {"has_distance": True,  "verb": "parcourir", "article": None,      "emoji": "🏃"},
    "Natation":        {"has_distance": True,  "verb": "nager",     "article": None,      "emoji": "🏊"},
    "Randonnée":       {"has_distance": True,  "verb": "parcourir", "article": None,      "emoji": "🥾"},
    "Football":        {"has_distance": True,  "verb": "parcourir", "article": None,      "emoji": "⚽"},
    "Rugby":           {"has_distance": True,  "verb": "parcourir", "article": None,      "emoji": "🏉"},
    "Triathlon":       {"has_distance": True,  "verb": "boucler",   "article": None,      "emoji": "🏅"},
    "Équitation":      {"has_distance": True,  "verb": "parcourir", "article": None,      "emoji": "🐴"},
    "Tennis":          {"has_distance": False, "verb": None,        "article": "du ",     "emoji": "🎾"},
    "Badminton":       {"has_distance": False, "verb": None,        "article": "du ",     "emoji": "🏸"},
    "Basketball":      {"has_distance": False, "verb": None,        "article": "du ",     "emoji": "🏀"},
    "Boxe":            {"has_distance": False, "verb": None,        "article": "de la ",  "emoji": "🥊"},
    "Escalade":        {"has_distance": False, "verb": None,        "article": "de l'",   "emoji": "🧗"},
    "Judo":            {"has_distance": False, "verb": None,        "article": "du ",     "emoji": "🥋"},
    "Voile":           {"has_distance": False, "verb": None,        "article": "de la ",  "emoji": "⛵"},
    "Tennis De Table": {"has_distance": False, "verb": None,        "article": "du ",     "emoji": "🏓"},
}

# Fallback for any sport not in the dict above (defensive — should not happen)
_DEFAULT_META = {"has_distance": False, "verb": None, "article": "du ", "emoji": "🏅"}


# ---------------------------------------------------------------------------
# Message formatting
# ---------------------------------------------------------------------------

def format_message(row: dict, prenom: str, nom: str) -> str:
    """
    Build the Slack message for one activity INSERT event.

    row keys (Debezium payload.after):
        id, id_salarie, sport_type, distance_m, date_debut, date_fin, commentaire
    date_debut / date_fin are epoch microseconds.
    distance_m is a float or None.
    commentaire is a string or None.
    """
    sport = row.get("sport_type") or "Inconnu"
    meta  = SPORT_META.get(sport, _DEFAULT_META)

    # Duration in minutes from epoch-microsecond timestamps
    dur_min: int | None = None
    if row.get("date_debut") is not None and row.get("date_fin") is not None:
        debut   = datetime.fromtimestamp(row["date_debut"] / 1_000_000, tz=timezone.utc)
        fin     = datetime.fromtimestamp(row["date_fin"]   / 1_000_000, tz=timezone.utc)
        dur_min = max(1, int((fin - debut).total_seconds() / 60))

    # Core message — two templates depending on whether distance is available
    if meta["has_distance"] and row.get("distance_m") is not None:
        dist_km = row["distance_m"] / 1_000
        verb    = meta["verb"]
        if dur_min is not None:
            core = f"Tu viens de {verb} {dist_km:.1f} km en {dur_min} min !"
        else:
            core = f"Tu viens de {verb} {dist_km:.1f} km !"
    else:
        article = meta["article"] or "du "
        if dur_min is not None:
            core = f"Tu viens de faire {article}{sport} pendant {dur_min} min !"
        else:
            core = f"Tu viens de faire {article}{sport} !"

    msg = f"Bravo {prenom} {nom} ! {core} {meta['emoji']}"

    # Append comment when present (stored with 20% probability by generate_activities.py)
    commentaire = row.get("commentaire")
    if commentaire:
        msg += f' _"{commentaire}"_'

    return msg


# ---------------------------------------------------------------------------
# Employee name cache — loaded once at startup, kept in memory
# ---------------------------------------------------------------------------

def load_employee_cache() -> dict[int, tuple[str, str]]:
    """Return {id_salarie: (prenom, nom)} for all employees."""
    print("Loading employee name cache from PostgreSQL...", flush=True)
    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        dbname=POSTGRES_DB,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT id_salarie, prenom, nom FROM employees;")
            rows = cur.fetchall()
    finally:
        conn.close()

    cache = {r[0]: (r[1], r[2]) for r in rows}
    print(f"  → {len(cache)} employees loaded.", flush=True)
    return cache


# ---------------------------------------------------------------------------
# Main consumer loop
# ---------------------------------------------------------------------------

def main() -> None:
    employee_cache = load_employee_cache()
    slack_client   = WebClient(token=SLACK_BOT_TOKEN)

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=REDPANDA_BROKER,
        group_id="slack-consumer",
        auto_offset_reset="latest",   # live demo only — never replays the 1 291 existing rows
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    # Force group join + partition assignment before announcing ready.
    # Without this, the first poll() happens inside the for-loop, and any messages
    # produced in the window between KafkaConsumer() and the first real poll()
    # would already be "in the past" when auto_offset_reset="latest" kicks in.
    consumer.poll(timeout_ms=5000)

    print(
        f"Listening on '{KAFKA_TOPIC}' @ {REDPANDA_BROKER} (offset: latest).\n"
        f"Posting to Slack channel {SLACK_CHANNEL_ID}.\n"
        f"Ctrl+C to stop — consumer is ready.\n",
        flush=True,
    )

    try:
        for msg in consumer:
            # msg.value IS the envelope directly — no outer "payload" wrapper.
            # Structure: {"before": null, "after": {...}, "op": "c", "source": {...}, ...}
            envelope = msg.value

            # Guard: only process INSERT events
            if envelope.get("op") != "c":
                continue

            row = envelope.get("after")
            if not row:
                continue

            id_salarie  = row.get("id_salarie")
            prenom, nom = employee_cache.get(id_salarie, ("Employé", "Inconnu"))
            slack_msg   = format_message(row, prenom, nom)

            try:
                slack_client.chat_postMessage(
                    channel=SLACK_CHANNEL_ID,
                    text=slack_msg,
                )
                ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
                print(f"[{ts}] ✓ id={row.get('id')} | salarie={id_salarie} | {slack_msg}", flush=True)

            except SlackApiError as e:
                print(f"[ERROR] Slack API — id={row.get('id')}: {e.response['error']}", flush=True)

    except KeyboardInterrupt:
        print("\nStopping consumer...", flush=True)
    finally:
        consumer.close()
        print("Consumer closed.", flush=True)


if __name__ == "__main__":
    main()
