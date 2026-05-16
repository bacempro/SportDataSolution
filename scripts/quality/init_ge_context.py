"""
init_ge_context.py
──────────────────
One-shot script. Run ONCE on the host to:
  1. Initialize the GX 1.x FileDataContext at tests/great_expectations/
  2. Add the PostgreSQL sportdata datasource
  3. Register the activity_events table asset + whole-table batch definition
  4. Smoke-test the connection

After this runs, the datasource, asset, and batch definition are persisted
as JSON files inside tests/great_expectations/ and committed to git.
The uncommitted/ directory (Data Docs, validation results) stays gitignored.

Do NOT re-run this script — it will raise a conflict on the already-existing
datasource. If you need to reset, delete tests/great_expectations/ and re-run.
"""

import os
from pathlib import Path
from urllib.parse import quote_plus

from dotenv import load_dotenv
import great_expectations as gx

# ── Paths ──────────────────────────────────────────────────────────────────────
SCRIPT_DIR   = Path(__file__).resolve().parent          # scripts/quality/
PROJECT_ROOT = SCRIPT_DIR.parent.parent                 # SportDataSolution/
GE_ROOT      = PROJECT_ROOT / "tests" / "great_expectations"
ENV_FILE     = PROJECT_ROOT / ".env"

# ── Env vars ───────────────────────────────────────────────────────────────────
load_dotenv(dotenv_path=ENV_FILE)

PG_HOST     = os.environ["POSTGRES_HOST"]
PG_PORT     = os.environ["POSTGRES_PORT"]
PG_USER     = os.environ["POSTGRES_USER"]
PG_PASSWORD = quote_plus(os.environ["POSTGRES_PASSWORD"])   # URL-encode special chars
PG_DB       = os.environ["POSTGRES_DB"]

CONNECTION_STRING = (
    f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
)

# ── 1. Init context ────────────────────────────────────────────────────────────
print(f"[1/4] Initializing GX FileDataContext at:\n      {GE_ROOT}")
context = gx.get_context(mode="file", project_root_dir=str(GE_ROOT))
print("      OK\n")

# ── 2. Add datasource ──────────────────────────────────────────────────────────
print(f"[2/4] Adding PostgreSQL datasource")
print(f"      Host : {PG_HOST}:{PG_PORT}  DB: {PG_DB}")
datasource = context.data_sources.add_postgres(
    name="sportdata_postgres",
    connection_string=CONNECTION_STRING,
)
print("      OK\n")

# ── 3. Add table asset + batch definition ──────────────────────────────────────
print("[3/4] Adding table asset: activity_events")
asset = datasource.add_table_asset(
    name="activity_events",
    table_name="activity_events",
    schema_name="public",
)
batch_def = asset.add_batch_definition_whole_table("full_table")
print("      OK\n")

# ── 4. Smoke-test ──────────────────────────────────────────────────────────────
print("[4/4] Smoke-testing connection (fetching batch)...")
batch = batch_def.get_batch()
print(f"      OK — batch: {batch}\n")

print("=" * 60)
print("GX context initialized. Files written to:")
print(f"  {GE_ROOT}")
print("Commit the new JSON files. Do NOT commit uncommitted/.")
print("=" * 60)
