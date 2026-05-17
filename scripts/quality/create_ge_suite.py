"""
create_ge_suite.py
──────────────────
One-shot script. Run ONCE on the host after init_ge_context.py to:
  1. Query PostgreSQL for valid sport_type values and valid employee IDs
  2. Build and persist the activity_events_suite expectation suite
  3. Print a summary of all expectations registered

Expectations defined:
  E1  — mandatory fields not null (id, id_salarie, date_debut, sport_type, date_fin)
  E2  — id is unique (PK integrity)
  E3  — distance_m >= 0 when not null (no negative distances)
  E4  — date_fin >= date_debut (valid duration) — SQL-native via UnexpectedRowsExpectation
  E5  — sport_type in valid enum (queried from sport_declared at runtime)
  E6  — id_salarie in valid employee IDs (queried from employees at runtime)
  E7  — row count >= 1291 (sanity floor — grows with drip inserts)

Do NOT re-run — it will raise a conflict on the already-existing suite.
To reset: delete the suite JSON in tests/great_expectations/expectations/ and re-run.
"""

import os
from pathlib import Path
from urllib.parse import quote_plus

import psycopg2
from dotenv import load_dotenv
import great_expectations as gx
import great_expectations.expectations as gxe

# ── Paths ──────────────────────────────────────────────────────────────────────
SCRIPT_DIR   = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parent.parent
GE_ROOT      = PROJECT_ROOT / "tests" / "great_expectations"
ENV_FILE     = PROJECT_ROOT / ".env"

# ── Env vars ───────────────────────────────────────────────────────────────────
load_dotenv(dotenv_path=ENV_FILE)

PG_HOST     = os.environ["POSTGRES_HOST"]
PG_PORT     = int(os.environ["POSTGRES_PORT"])
PG_USER     = os.environ["POSTGRES_USER"]
PG_PASSWORD = os.environ["POSTGRES_PASSWORD"]
PG_DB       = os.environ["POSTGRES_DB"]

# ── 1. Query reference sets from PostgreSQL ────────────────────────────────────
print("[1/3] Querying reference sets from PostgreSQL...")
conn = psycopg2.connect(
    host=PG_HOST, port=PG_PORT,
    user=PG_USER, password=PG_PASSWORD,
    dbname=PG_DB,
)
cur = conn.cursor()

cur.execute("SELECT DISTINCT sport_declared FROM sport_declared WHERE sport_declared IS NOT NULL;")
valid_sport_types = {row[0] for row in cur.fetchall()}

cur.execute("SELECT id_salarie FROM employees;")
valid_employee_ids = {row[0] for row in cur.fetchall()}

cur.close()
conn.close()

print(f"      Valid sport types  : {sorted(valid_sport_types)}")
print(f"      Valid employee IDs : {len(valid_employee_ids)} IDs loaded")
print("      OK\n")

# ── 2. Build expectation suite ─────────────────────────────────────────────────
print("[2/3] Building expectation suite: activity_events_suite")

expectations = [

    # E1 — Mandatory fields not null
    # distance_m and commentaire are intentionally nullable — excluded here.
    gxe.ExpectColumnValuesToNotBeNull(column="id",          meta={"E": "E1a"}),
    gxe.ExpectColumnValuesToNotBeNull(column="id_salarie",  meta={"E": "E1b"}),
    gxe.ExpectColumnValuesToNotBeNull(column="date_debut",  meta={"E": "E1c"}),
    gxe.ExpectColumnValuesToNotBeNull(column="sport_type",  meta={"E": "E1d"}),
    gxe.ExpectColumnValuesToNotBeNull(column="date_fin",    meta={"E": "E1e"}),

    # E2 — id is unique (PK integrity)
    gxe.ExpectColumnValuesToBeUnique(column="id", meta={"E": "E2"}),

    # E3 — distance_m >= 0 when not null (no negative distances)
    # GX skips null values for column-level expectations by default.
    gxe.ExpectColumnValuesToBeBetween(
        column="distance_m",
        min_value=0,
        meta={"E": "E3"},
    ),

    # E4 — date_fin >= date_debut (activity cannot end before it starts)
    # Uses UnexpectedRowsExpectation: returns rows that VIOLATE the rule.
    # Zero unexpected rows = expectation passes.
    gxe.UnexpectedRowsExpectation(
        unexpected_rows_query=(
            "SELECT * FROM {batch} "
            "WHERE date_fin < date_debut"
        ),
        description="date_fin must be >= date_debut",
        meta={"E": "E4"},
    ),

    # E5 — sport_type is one of the declared sport values
    gxe.ExpectColumnValuesToBeInSet(
        column="sport_type",
        value_set=valid_sport_types,
        meta={"E": "E5"},
    ),

    # E6 — id_salarie references a valid employee (FK integrity)
    gxe.ExpectColumnValuesToBeInSet(
        column="id_salarie",
        value_set=valid_employee_ids,
        meta={"E": "E6"},
    ),

    # E7 — row count sanity floor (grows with drip inserts, never shrinks)
    gxe.ExpectTableRowCountToBeBetween(
        min_value=1291,
        meta={"E": "E7"},
    ),
]

suite = gx.ExpectationSuite(
    name="activity_events_suite",
    expectations=expectations,
)

# ── 3. Persist suite ───────────────────────────────────────────────────────────
print("[3/3] Persisting suite to GX context...")
context = gx.get_context(mode="file", project_root_dir=str(GE_ROOT))
context.suites.add(suite)
print("      OK\n")

print("=" * 60)
print(f"Suite 'activity_events_suite' created with {len(expectations)} expectations:")
for exp in expectations:
    label = (exp.meta or {}).get("E", "?")
    name  = type(exp).__name__
    col   = getattr(exp, "column", "—")
    print(f"  {label:<4}  {name}  (col: {col})")
print("=" * 60)
