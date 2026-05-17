"""
run_ge_checkpoint.py
────────────────────
Main GE runner — called by Airflow as a gate task and runnable on the host.

Self-healing design:
  - If the suite is missing (Windows/Docker mount instability), it is
    rebuilt from the DB before running.
  - ValidationDefinition and Checkpoint are always deleted and recreated
    on every run. This eliminates stale-ID mismatches that arise when
    the GX state is partially regenerated between host and container.

Connection string:
  - great_expectations.yml uses ${POSTGRES_*} placeholders.
  - On the host: load_dotenv sets them from .env (localhost:5433).
  - In Airflow: docker-compose already sets POSTGRES_HOST=postgres /
    POSTGRES_PORT=5432 before the script runs; load_dotenv is a no-op.

Exit code:
  - 0 → all expectations pass  → Airflow marks task green, pipeline continues
  - 1 → any expectation fails  → Airflow marks task red, downstream blocked
"""

import sys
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

load_dotenv(dotenv_path=ENV_FILE)

PG_HOST     = os.environ["POSTGRES_HOST"]
PG_PORT     = int(os.environ["POSTGRES_PORT"])
PG_USER     = os.environ["POSTGRES_USER"]
PG_PASSWORD = os.environ["POSTGRES_PASSWORD"]
PG_DB       = os.environ["POSTGRES_DB"]

VALIDATION_DEF_NAME = "activity_events_validation"
CHECKPOINT_NAME     = "activity_events_checkpoint"
SUITE_NAME          = "activity_events_suite"
DATASOURCE_NAME     = "sportdata_postgres"
ASSET_NAME          = "activity_events"
BATCH_DEF_NAME      = "full_table"

# ── 1. Load context ────────────────────────────────────────────────────────────
print(f"[GE] Loading context from: {GE_ROOT}")
context = gx.get_context(mode="file", project_root_dir=str(GE_ROOT))

# ── 2. Self-heal suite ─────────────────────────────────────────────────────────
# The suite JSON can disappear due to Windows/Docker mount instability.
# If missing, query the DB and rebuild it before proceeding.
existing_suite_names = [s.name for s in context.suites.all()]
if SUITE_NAME not in existing_suite_names:
    print(f"[GE] Suite '{SUITE_NAME}' missing — rebuilding from DB...")
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        user=PG_USER, password=PG_PASSWORD, dbname=PG_DB,
    )
    cur = conn.cursor()
    cur.execute(
        "SELECT DISTINCT sport_declared FROM sport_declared "
        "WHERE sport_declared IS NOT NULL;"
    )
    valid_sport_types = {row[0] for row in cur.fetchall()}
    cur.execute("SELECT id_salarie FROM employees;")
    valid_employee_ids = {row[0] for row in cur.fetchall()}
    cur.close()
    conn.close()

    suite = gx.ExpectationSuite(
        name=SUITE_NAME,
        expectations=[
            gxe.ExpectColumnValuesToNotBeNull(column="id"),
            gxe.ExpectColumnValuesToBeUnique(column="id"),
            gxe.ExpectColumnValuesToNotBeNull(column="id_salarie"),
            gxe.ExpectColumnValuesToNotBeNull(column="date_debut"),
            gxe.ExpectColumnValuesToNotBeNull(column="sport_type"),
            gxe.ExpectColumnValuesToNotBeNull(column="date_fin"),
            gxe.ExpectColumnValuesToBeBetween(column="distance_m", min_value=0),
            gxe.UnexpectedRowsExpectation(
                unexpected_rows_query=(
                    "SELECT * FROM {batch} WHERE date_fin < date_debut"
                ),
                description="date_fin must be >= date_debut",
            ),
            gxe.ExpectColumnValuesToBeInSet(
                column="sport_type", value_set=valid_sport_types
            ),
            gxe.ExpectColumnValuesToBeInSet(
                column="id_salarie", value_set=valid_employee_ids
            ),
            gxe.ExpectTableRowCountToBeBetween(min_value=1291),
        ],
    )
    context.suites.add(suite)
    print(f"[GE] Suite rebuilt with {len(suite.expectations)} expectations.")
else:
    suite = context.suites.get(SUITE_NAME)
    print(f"[GE] Suite loaded: {SUITE_NAME} ({len(suite.expectations)} expectations)")

# ── 3. Resolve batch definition ────────────────────────────────────────────────
batch_def = (
    context.data_sources
    .get(DATASOURCE_NAME)
    .get_asset(ASSET_NAME)
    .get_batch_definition(BATCH_DEF_NAME)
)

# ── 4. Always recreate ValidationDefinition + Checkpoint ──────────────────────
# Recreating every run eliminates stale-ID mismatches between the suite,
# asset, and batch definition — the root cause of the duplicate-batch bug.
for vd in context.validation_definitions.all():
    if vd.name == VALIDATION_DEF_NAME:
        context.validation_definitions.delete(VALIDATION_DEF_NAME)
        break
validation_def = context.validation_definitions.add(
    gx.ValidationDefinition(
        name=VALIDATION_DEF_NAME,
        data=batch_def,
        suite=suite,
    )
)

for cp in context.checkpoints.all():
    if cp.name == CHECKPOINT_NAME:
        context.checkpoints.delete(CHECKPOINT_NAME)
        break
checkpoint = context.checkpoints.add(
    gx.Checkpoint(
        name=CHECKPOINT_NAME,
        validation_definitions=[validation_def],
    )
)

# ── 5. Run checkpoint ──────────────────────────────────────────────────────────
print(f"\n[GE] Running checkpoint against: {DATASOURCE_NAME}.{ASSET_NAME}")
print("-" * 60)
result = checkpoint.run()

# ── 6. Build Data Docs ─────────────────────────────────────────────────────────
context.build_data_docs()
print("[GE] HTML Data Docs built.")

# ── 7. Print summary ───────────────────────────────────────────────────────────
print("\n[GE] Results summary:")
print("-" * 60)

n_pass = n_fail = 0
for vr in result.run_results.values():
    for er in vr.results:
        status   = "PASS" if er.success else "FAIL"
        exp_type = getattr(er.expectation_config, "type",
                           type(er.expectation_config).__name__)
        col      = getattr(er.expectation_config, "column", "—")
        extra    = ""
        if col == "—":
            desc  = getattr(er.expectation_config, "description", None)
            extra = f"  → {desc or ''}"
        if er.success:
            n_pass += 1
        else:
            n_fail += 1
        print(f"  [{status}]  {exp_type}  (col: {col}){extra}")

print("-" * 60)
print(f"  Total: {n_pass + n_fail} | PASS: {n_pass} | FAIL: {n_fail}")
print(f"  Overall: {'✓ PASSED' if result.success else '✗ FAILED'}")
print("-" * 60)

# ── 8. Exit code ───────────────────────────────────────────────────────────────
if not result.success:
    print("\n[GE] Checkpoint FAILED — downstream tasks will not run.")
    sys.exit(1)

print("\n[GE] Checkpoint PASSED — pipeline may proceed.")
sys.exit(0)
