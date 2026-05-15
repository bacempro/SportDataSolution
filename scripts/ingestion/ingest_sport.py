"""
scripts/ingestion/ingest_sport.py
Ingest Données+Sportive.xlsx into the sport_declared table (PostgreSQL sportdata DB).

- Reads sport declaration Excel file, normalizes sport names, upserts 161 rows.
- Idempotent: re-running produces the same end state.
- Keeps sport_declared_raw (original Excel value) alongside sport_declared (normalized).
- Security: only aggregate counts are logged. No PII.
- Paths and DB connection read from environment variables.
  Defaults are relative paths for local host execution.
  When run inside Airflow container, env vars are injected by docker-compose.
"""

import glob as glob_module
import io
import logging
import os
import sys
from pathlib import Path

import pandas as pd
import psycopg2
import psycopg2.extras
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
load_dotenv(dotenv_path=Path(__file__).resolve().parent.parent.parent / ".env")

# ---------------------------------------------------------------------------
# Paths — resolved at startup.
# Host execution: scan raw_data/ with a wildcard so the OS returns the actual
# filename — avoids Windows Unicode normalization mismatches with accented chars.
# Airflow container (D1a): RAW_DATA_SPORT_PATH env var is injected by docker-compose
# with the exact container path, so the scan is skipped entirely.
# ---------------------------------------------------------------------------
_REPO_ROOT = Path(__file__).resolve().parent.parent.parent  # scripts/ingestion/ → SportDataSolution/


def _resolve_raw_file(env_var: str, glob_pattern: str) -> str:
    env_path = os.getenv(env_var)
    if env_path:
        return env_path
    matches = glob_module.glob(str(_REPO_ROOT / "raw_data" / glob_pattern))
    if not matches:
        raise FileNotFoundError(
            f"No file matching '{glob_pattern}' found in {_REPO_ROOT / 'raw_data'}. "
            f"Set {env_var} env var to override the path."
        )
    return matches[0]


RAW_DATA_SPORT_PATH = _resolve_raw_file("RAW_DATA_SPORT_PATH", "*Sportive*.xlsx")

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
# Sport name normalization
# Known misspellings found during data inspection.
# Applied before title-case as a safety net.
# ---------------------------------------------------------------------------
SPORT_CORRECTIONS = {
    "Runing": "Running",
    # extend here if new misspellings are discovered
}

UPSERT_SQL = """
    INSERT INTO sport_declared (id_salarie, sport_declared_raw, sport_declared)
    VALUES (%(id_salarie)s, %(sport_declared_raw)s, %(sport_declared)s)
    ON CONFLICT (id_salarie) DO UPDATE SET
        sport_declared_raw = EXCLUDED.sport_declared_raw,
        sport_declared     = EXCLUDED.sport_declared,
        ingested_at        = NOW()
"""


def normalize_sport(value) -> tuple[str | None, str | None]:
    """
    Return (raw, normalized) for a sport declaration cell value.
    - NaN / None → (None, None)  — no sport declared
    - Known misspelling → corrected, then title-cased
    - All others → title-cased as safety net
    """
    if pd.isna(value) or value is None:
        return None, None

    raw = str(value).strip()
    normalized = SPORT_CORRECTIONS.get(raw, raw)
    normalized = normalized.title()
    return raw, normalized


def load_and_normalize(path: str) -> pd.DataFrame:
    """Read Excel file and return a cleaned DataFrame ready for upsert."""
    log.info("Reading sport file: %s", path)
    with open(path, "rb") as f:
        df = pd.read_excel(io.BytesIO(f.read()))

    expected = {"ID salarié", "Pratique d'un sport"}
    missing = expected - set(df.columns)
    if missing:
        log.error("Missing expected columns in sport file: %s", missing)
        sys.exit(1)

    df = df[["ID salarié", "Pratique d'un sport"]].copy()
    df.rename(columns={"ID salarié": "id_salarie"}, inplace=True)

    df["id_salarie"] = pd.to_numeric(df["id_salarie"], errors="coerce").astype("Int64")
    null_ids = df["id_salarie"].isna().sum()
    if null_ids > 0:
        log.warning("Dropping %d rows with null id_salarie", null_ids)
        df = df.dropna(subset=["id_salarie"])

    # Apply normalization — produces two columns
    normalized = df["Pratique d'un sport"].apply(normalize_sport)
    df["sport_declared_raw"] = normalized.apply(lambda x: x[0])
    df["sport_declared"]     = normalized.apply(lambda x: x[1])
    df.drop(columns=["Pratique d'un sport"], inplace=True)

    # Replace pandas NA with None for psycopg2 compatibility
    df = df.where(pd.notna(df), None)

    # Log summary — counts only, no PII
    n_total   = len(df)
    n_null    = df["sport_declared"].isna().sum()
    n_sport   = n_total - n_null

    corrections_applied = {
        original: corrected
        for original, corrected in SPORT_CORRECTIONS.items()
        if df["sport_declared_raw"].eq(original).any()
    }
    n_corrected = sum(
        (df["sport_declared_raw"] == original).sum()
        for original in SPORT_CORRECTIONS
    )

    log.info("Read %d rows from sport file", n_total)
    log.info("%d rows with declared sport | %d with NULL", n_sport, n_null)
    if corrections_applied:
        log.info(
            "Applied spelling corrections to %d row(s): %s",
            n_corrected,
            corrections_applied,
        )
    else:
        log.info("No spelling corrections needed")

    return df


def upsert(df: pd.DataFrame, conn) -> int:
    """Upsert DataFrame rows into sport_declared table. Returns number of rows processed."""
    records = df.to_dict(orient="records")
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, UPSERT_SQL, records, page_size=100)
    conn.commit()
    return len(records)


def main():
    df = load_and_normalize(RAW_DATA_SPORT_PATH)

    log.info("Connecting to PostgreSQL at %s:%s db=%s", DB_CONFIG["host"], DB_CONFIG["port"], DB_CONFIG["dbname"])
    try:
        conn = psycopg2.connect(**DB_CONFIG)
    except psycopg2.OperationalError as e:
        log.error("Could not connect to PostgreSQL: %s", e)
        sys.exit(1)

    try:
        n = upsert(df, conn)
        log.info("Upserted %d rows into sport_declared", n)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
