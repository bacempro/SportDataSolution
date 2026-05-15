"""
scripts/ingestion/compute_commute.py
Compute home→office commute distances for sport commuters and validate eligibility.

Logic:
- Queries employees WHERE commute_processed = FALSE (all rows on first run,
  only address-changed rows on re-runs thanks to ingest_hr.py UPSERT logic).
- Non-sport commuters: marked commute_processed = TRUE, commute_valid = NULL. No API call.
- Sport commuters (Marche/running, Vélo/Trottinette/Autres): calls Google Maps
  Distance Matrix API, compares result to distance cap from benefit_params.yml,
  writes commute_valid + computed_distance_km + commute_anomaly_reason.
- All processed rows get commute_processed = TRUE regardless of outcome.
- Idempotent: safe to re-run — already-processed rows are skipped.

Security:
- GOOGLE_MAPS_API_KEY read from .env only — never logged or hardcoded.
- No PII in logs: only id_salarie, counts, and distances are logged.
- commute_anomaly_reason stored in DB contains numbers and mode labels only.
"""

import logging
import os
import sys
import time
from pathlib import Path

import googlemaps
import psycopg2
import psycopg2.extras
import yaml
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Logging — no PII in any log message
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Load .env from repo root — explicit path avoids CWD-dependent search.
# No-op if env vars are already injected (Docker / Airflow context).
# ---------------------------------------------------------------------------
_REPO_ROOT = Path(__file__).resolve().parent.parent.parent  # scripts/ingestion/ → SportDataSolution/

load_dotenv(dotenv_path=_REPO_ROOT / ".env")

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
BENEFIT_PARAMS_PATH = os.getenv("BENEFIT_PARAMS_PATH", str(_REPO_ROOT / "config" / "benefit_params.yml"))

# ---------------------------------------------------------------------------
# DB connection
# ---------------------------------------------------------------------------
DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST",     "localhost"),
    "port":     int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname":   os.getenv("POSTGRES_DB",       "sportdata"),
    "user":     os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

# ---------------------------------------------------------------------------
# Google Maps API — key loaded from env, never logged
# ---------------------------------------------------------------------------
GOOGLE_MAPS_API_KEY = os.getenv("GOOGLE_MAPS_API_KEY")

# Seconds to sleep between API calls — avoids hitting rate limits
API_CALL_DELAY_S = 0.1


# ---------------------------------------------------------------------------
# Config loading
# ---------------------------------------------------------------------------
def load_config(path: str) -> dict:
    """Load benefit_params.yml and return the full config dict."""
    with open(path) as f:
        return yaml.safe_load(f)


def build_transport_index(config: dict) -> dict:
    """
    Build a lookup dict from transport mode label → config entry.
    Keyed by lowercase-stripped label for case-insensitive matching.
    Example: {"marche/running": {"api_mode": "walking", "max_km": 15, "sport_commute": True}, ...}
    """
    return {
        entry["label"].strip().lower(): entry
        for entry in config["commute_validation"]["transport_modes"]
    }


# ---------------------------------------------------------------------------
# Google Maps API call
# ---------------------------------------------------------------------------
def call_distance_matrix(origin: str, destination: str, mode: str) -> tuple[float | None, str | None]:
    """
    Call Google Maps Distance Matrix API.
    Returns (distance_km, error_reason).
    - On success: (float, None)
    - On API error: (None, error_reason string)
    No PII logged: origin address is never printed.
    """
    if not GOOGLE_MAPS_API_KEY:
        log.error("GOOGLE_MAPS_API_KEY is not set in environment")
        sys.exit(1)

    gmaps = googlemaps.Client(key=GOOGLE_MAPS_API_KEY)

    try:
        result = gmaps.distance_matrix(
            origins=[origin],
            destinations=[destination],
            mode=mode,
            units="metric",
            language="en",
        )
    except Exception as e:
        return None, f"API request failed: {type(e).__name__}"

    status = result.get("status")
    if status != "OK":
        return None, f"API top-level status: {status}"

    element = result["rows"][0]["elements"][0]
    element_status = element.get("status")
    if element_status != "OK":
        return None, f"Route not found (status: {element_status})"

    distance_m = element["distance"]["value"]
    return round(distance_m / 1000, 2), None


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------
def fetch_unprocessed(conn) -> list[dict]:
    """Return all employees with commute_processed = FALSE."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT id_salarie, adresse_domicile, moyen_deplacement
            FROM employees
            WHERE commute_processed = FALSE
            ORDER BY id_salarie
        """)
        return [dict(row) for row in cur.fetchall()]


def update_employee_commute(conn, id_salarie: int, computed_distance_km, commute_valid, commute_anomaly_reason: str | None):
    """Write commute validation results for one employee."""
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE employees SET
                computed_distance_km   = %(computed_distance_km)s,
                commute_valid          = %(commute_valid)s,
                commute_anomaly_reason = %(commute_anomaly_reason)s,
                commute_processed      = TRUE
            WHERE id_salarie = %(id_salarie)s
        """, {
            "id_salarie":            id_salarie,
            "computed_distance_km":  computed_distance_km,
            "commute_valid":         commute_valid,
            "commute_anomaly_reason": commute_anomaly_reason,
        })
    conn.commit()


# ---------------------------------------------------------------------------
# Main processing logic
# ---------------------------------------------------------------------------
def process_employees(rows: list[dict], transport_index: dict, company_address: str, conn) -> dict:
    """
    Process all unprocessed employees.
    Returns a summary dict with counts.
    """
    counts = {
        "total":      len(rows),
        "non_sport":  0,
        "api_called": 0,
        "valid":      0,
        "anomaly":    0,
        "api_error":  0,
    }

    for row in rows:
        id_salarie        = row["id_salarie"]
        adresse_domicile  = row["adresse_domicile"]
        moyen_deplacement = row["moyen_deplacement"]

        # Look up transport mode config (case-insensitive)
        mode_key    = (moyen_deplacement or "").strip().lower()
        mode_config = transport_index.get(mode_key)

        if mode_config is None:
            # Unknown transport value — flag as anomaly, do not call API
            log.warning("id_salarie=%s: unknown transport mode '%s' — flagged as anomaly", id_salarie, moyen_deplacement)
            update_employee_commute(
                conn, id_salarie,
                computed_distance_km=None,
                commute_valid=False,
                commute_anomaly_reason=f"Unknown transport mode: '{moyen_deplacement}'.",
            )
            counts["anomaly"] += 1
            continue

        if not mode_config["sport_commute"]:
            # Non-sport commuter — mark processed, commute_valid stays NULL
            update_employee_commute(
                conn, id_salarie,
                computed_distance_km=None,
                commute_valid=None,
                commute_anomaly_reason=None,
            )
            counts["non_sport"] += 1
            continue

        # Sport commuter — call Google Maps API
        if not adresse_domicile:
            log.warning("id_salarie=%s: sport commuter with no address — flagged as anomaly", id_salarie)
            update_employee_commute(
                conn, id_salarie,
                computed_distance_km=None,
                commute_valid=False,
                commute_anomaly_reason="No home address on record.",
            )
            counts["anomaly"] += 1
            continue

        api_mode  = mode_config["api_mode"]
        max_km    = mode_config["max_km"]

        distance_km, error_reason = call_distance_matrix(adresse_domicile, company_address, api_mode)
        counts["api_called"] += 1
        time.sleep(API_CALL_DELAY_S)

        if error_reason:
            log.warning("id_salarie=%s: Google Maps error — %s", id_salarie, error_reason)
            update_employee_commute(
                conn, id_salarie,
                computed_distance_km=None,
                commute_valid=False,
                commute_anomaly_reason=f"Google Maps error: {error_reason}",
            )
            counts["api_error"] += 1
            continue

        if distance_km <= max_km:
            update_employee_commute(
                conn, id_salarie,
                computed_distance_km=distance_km,
                commute_valid=True,
                commute_anomaly_reason=None,
            )
            counts["valid"] += 1
        else:
            reason = (
                f"Declared: {moyen_deplacement}. "
                f"Computed: {distance_km:.1f} km. "
                f"Max allowed: {max_km} km."
            )
            update_employee_commute(
                conn, id_salarie,
                computed_distance_km=distance_km,
                commute_valid=False,
                commute_anomaly_reason=reason,
            )
            counts["anomaly"] += 1

    return counts


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main():
    # Load config
    config          = load_config(BENEFIT_PARAMS_PATH)
    transport_index = build_transport_index(config)
    company_address = config["commute_validation"]["company_address"]

    log.info("Company address: %s", company_address)
    log.info("Transport modes loaded: %d", len(transport_index))

    # Connect to DB
    log.info("Connecting to PostgreSQL at %s:%s db=%s", DB_CONFIG["host"], DB_CONFIG["port"], DB_CONFIG["dbname"])
    try:
        conn = psycopg2.connect(**DB_CONFIG)
    except psycopg2.OperationalError as e:
        log.error("Could not connect to PostgreSQL: %s", e)
        sys.exit(1)

    try:
        rows = fetch_unprocessed(conn)

        if not rows:
            log.info("No unprocessed employees found — nothing to do")
            return

        log.info("%d employee(s) to process (commute_processed = FALSE)", len(rows))

        counts = process_employees(rows, transport_index, company_address, conn)

        log.info("Done. Summary:")
        log.info("  Total processed : %d", counts["total"])
        log.info("  Non-sport       : %d (commute_valid = NULL)", counts["non_sport"])
        log.info("  API calls made  : %d", counts["api_called"])
        log.info("  Valid commutes  : %d (commute_valid = TRUE)", counts["valid"])
        log.info("  Anomalies       : %d (commute_valid = FALSE)", counts["anomaly"])
        if counts["api_error"] > 0:
            log.warning("  API errors      : %d — check Google Maps key and quota", counts["api_error"])

    finally:
        conn.close()


if __name__ == "__main__":
    main()
