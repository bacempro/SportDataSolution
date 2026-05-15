"""
scripts/ingestion/ingest_hr.py
Ingest Données+RH.xlsx into the employees table (PostgreSQL sportdata DB).

- Reads HR Excel file, normalizes columns, upserts 161 rows.
- Idempotent: re-running produces the same end state.
- UPSERT strategy: HR columns are updated on conflict.
  commute validation fields (computed_distance_km, commute_valid,
  commute_anomaly_reason, commute_processed) are NEVER overwritten —
  so re-ingesting HR after commute validation does not wipe results.
- Security: only id_salarie and aggregate counts are logged. No PII.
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
load_dotenv(dotenv_path=Path(__file__).resolve().parent.parent.parent / ".env")

# ---------------------------------------------------------------------------
# Paths — resolved at startup.
# Host execution: scan raw_data/ with a wildcard so the OS returns the actual
# filename — avoids Windows Unicode normalization mismatches with accented chars.
# Airflow container (D1a): RAW_DATA_HR_PATH env var is injected by docker-compose
# with the exact container path, so the scan is skipped entirely.
# ---------------------------------------------------------------------------
_REPO_ROOT = Path(__file__).resolve().parent.parent.parent  # scripts/ingestion/ → SportDataSolution/

BENEFIT_PARAMS_PATH = os.getenv("BENEFIT_PARAMS_PATH", str(_REPO_ROOT / "config" / "benefit_params.yml"))


def _resolve_raw_file(env_var: str, glob_pattern: str) -> str:
    """
    Return the path to a raw data file.
    - If the env var is set, use it as-is (container execution).
    - Otherwise, glob raw_data/ for the pattern and return the first match.
      Globbing lets the OS resolve the actual filename bytes, bypassing
      Unicode normalization issues with accented characters on Windows.
    """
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


RAW_DATA_HR_PATH = _resolve_raw_file("RAW_DATA_HR_PATH", "*RH*.xlsx")

# ---------------------------------------------------------------------------
# DB connection — host differs between local (localhost) and container (postgres)
# ---------------------------------------------------------------------------
DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST",     "localhost"),
    "port":     int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname":   os.getenv("POSTGRES_DB",       "sportdata"),
    "user":     os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

# ---------------------------------------------------------------------------
# Column mapping — Excel header → DB column name
# ---------------------------------------------------------------------------
COLUMN_MAP = {
    "ID salarié":            "id_salarie",
    "Nom":                   "nom",
    "Prénom":                "prenom",
    "Date de naissance":     "date_naissance",
    "BU":                    "bu",
    "Date d'embauche":       "date_embauche",
    "Salaire brut":          "salaire_brut",
    "Type de contrat":       "type_contrat",
    "Nombre de jours de CP": "nb_jours_cp",
    "Adresse du domicile":   "adresse_domicile",
    "Moyen de déplacement":  "moyen_deplacement",
}

# HR columns that are safe to update on conflict (excludes commute validation fields)
HR_COLUMNS = list(COLUMN_MAP.values())

UPSERT_SQL = """
    INSERT INTO employees ({cols})
    VALUES ({placeholders})
    ON CONFLICT (id_salarie) DO UPDATE SET
        nom                  = EXCLUDED.nom,
        prenom               = EXCLUDED.prenom,
        date_naissance       = EXCLUDED.date_naissance,
        bu                   = EXCLUDED.bu,
        date_embauche        = EXCLUDED.date_embauche,
        salaire_brut         = EXCLUDED.salaire_brut,
        type_contrat         = EXCLUDED.type_contrat,
        nb_jours_cp          = EXCLUDED.nb_jours_cp,
        adresse_domicile     = EXCLUDED.adresse_domicile,
        moyen_deplacement    = EXCLUDED.moyen_deplacement,
        ingested_at          = NOW(),
        -- If the home address changed, reset all commute validation fields so
        -- compute_commute.py reprocesses this employee on its next run.
        -- IS DISTINCT FROM handles NULLs correctly (unlike !=).
        commute_processed        = CASE
            WHEN employees.adresse_domicile IS DISTINCT FROM EXCLUDED.adresse_domicile
            THEN FALSE
            ELSE employees.commute_processed
        END,
        commute_valid            = CASE
            WHEN employees.adresse_domicile IS DISTINCT FROM EXCLUDED.adresse_domicile
            THEN NULL
            ELSE employees.commute_valid
        END,
        computed_distance_km     = CASE
            WHEN employees.adresse_domicile IS DISTINCT FROM EXCLUDED.adresse_domicile
            THEN NULL
            ELSE employees.computed_distance_km
        END,
        commute_anomaly_reason   = CASE
            WHEN employees.adresse_domicile IS DISTINCT FROM EXCLUDED.adresse_domicile
            THEN NULL
            ELSE employees.commute_anomaly_reason
        END
""".format(
    cols=", ".join(HR_COLUMNS),
    placeholders=", ".join([f"%({col})s" for col in HR_COLUMNS]),
)


def load_and_normalize(path: str) -> pd.DataFrame:
    """Read Excel file and return a cleaned DataFrame with DB column names."""
    log.info("Reading HR file: %s", path)
    with open(path, "rb") as f:
        df = pd.read_excel(io.BytesIO(f.read()))

    # Validate expected columns are present
    missing = [col for col in COLUMN_MAP if col not in df.columns]
    if missing:
        log.error("Missing expected columns in HR file: %s", missing)
        sys.exit(1)

    # Keep only mapped columns and rename
    df = df[list(COLUMN_MAP.keys())].rename(columns=COLUMN_MAP)

    # Parse date columns — coerce errors to NaT (will insert as NULL)
    for date_col in ("date_naissance", "date_embauche"):
        df[date_col] = pd.to_datetime(df[date_col], errors="coerce").dt.date

    # Convert id_salarie and integer columns — coerce errors to None
    df["id_salarie"]   = pd.to_numeric(df["id_salarie"],   errors="coerce").astype("Int64")
    df["salaire_brut"] = pd.to_numeric(df["salaire_brut"], errors="coerce").astype("Int64")
    df["nb_jours_cp"]  = pd.to_numeric(df["nb_jours_cp"],  errors="coerce").astype("Int64")

    # Drop rows with no id_salarie — cannot upsert without PK
    null_ids = df["id_salarie"].isna().sum()
    if null_ids > 0:
        log.warning("Dropping %d rows with null id_salarie", null_ids)
        df = df.dropna(subset=["id_salarie"])

    # Replace pandas NA with None for psycopg2 compatibility
    df = df.where(pd.notna(df), None)

    log.info("Read %d rows from HR file", len(df))
    return df


def detect_address_changes(df: pd.DataFrame, conn) -> list[int]:
    """
    Compare incoming addresses against what is currently in the DB.
    Returns list of id_salarie values whose address has changed.
    Only meaningful on re-runs (first run: table is empty, no changes to detect).
    No PII logged — only id_salarie values and a count.
    """
    ids = df["id_salarie"].dropna().tolist()
    if not ids:
        return []

    with conn.cursor() as cur:
        cur.execute(
            "SELECT id_salarie, adresse_domicile FROM employees WHERE id_salarie = ANY(%s)",
            (ids,),
        )
        existing = {row[0]: row[1] for row in cur.fetchall()}

    if not existing:
        return []  # First run — table was empty

    incoming = df.set_index("id_salarie")["adresse_domicile"].to_dict()
    changed = [
        eid for eid, old_addr in existing.items()
        if eid in incoming and incoming[eid] != old_addr
    ]
    return changed


def upsert(df: pd.DataFrame, conn) -> int:
    """
    Upsert DataFrame rows into employees table.
    Detects address changes beforehand and logs affected id_salarie values.
    Commute fields are reset automatically by the SQL CASE logic for changed addresses.
    Returns number of rows processed.
    """
    changed_ids = detect_address_changes(df, conn)
    if changed_ids:
        log.warning(
            "Address changed for %d employee(s) — commute will be reprocessed. "
            "id_salarie: %s",
            len(changed_ids),
            sorted(changed_ids),
        )
    else:
        log.info("No address changes detected")

    records = df.to_dict(orient="records")
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, UPSERT_SQL, records, page_size=100)
    conn.commit()
    return len(records)


def main():
    # Load config (not strictly needed here, but consistent pattern across scripts)
    if not os.path.exists(BENEFIT_PARAMS_PATH):
        log.warning("benefit_params.yml not found at %s — continuing without it", BENEFIT_PARAMS_PATH)
    else:
        with open(BENEFIT_PARAMS_PATH) as f:
            yaml.safe_load(f)  # validates YAML is parseable; values used in other scripts

    # Load and normalize HR data
    df = load_and_normalize(RAW_DATA_HR_PATH)

    # Connect and upsert
    log.info("Connecting to PostgreSQL at %s:%s db=%s", DB_CONFIG["host"], DB_CONFIG["port"], DB_CONFIG["dbname"])
    try:
        conn = psycopg2.connect(**DB_CONFIG)
    except psycopg2.OperationalError as e:
        log.error("Could not connect to PostgreSQL: %s", e)
        sys.exit(1)

    try:
        n = upsert(df, conn)
        log.info("Upserted %d rows into employees", n)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
