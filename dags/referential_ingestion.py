"""
dags/referential_ingestion.py
DAG: referential_ingestion

Orchestrates the full Step 2 pipeline:
  1. create_schema   — creates employees + sport_declared tables (idempotent DDL)
  2. ingest_hr       — upserts 161 rows from Données+RH.xlsx into employees
  3. ingest_sport    — upserts 161 rows from Données+Sportive.xlsx into sport_declared
  4. validate_commute — calls Google Maps API for 68 sport commuters, writes commute_valid

Task graph:
  create_schema → ingest_hr  ─┐
                               ├─→ validate_commute
                → ingest_sport ┘

Schedule: None (manual trigger only — POC).
Retries: 1 per task with 30s delay.
"""

import os
from pathlib import Path

import pendulum
from airflow.decorators import dag
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


# ---------------------------------------------------------------------------
# Schema creation callable (PythonOperator)
# Runs DDL from schema_sportdata.sql via psycopg2.
# PythonOperator is used instead of BashOperator + psql because psql is not
# guaranteed to be installed in the Airflow image — psycopg2 always is.
# ---------------------------------------------------------------------------
def create_schema_fn():
    import psycopg2

    sql_path = Path("/opt/airflow/sql/schema_sportdata.sql")
    if not sql_path.exists():
        raise FileNotFoundError(f"Schema file not found: {sql_path}")

    conn = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(sql_path.read_text())
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
@dag(
    dag_id="referential_ingestion",
    description="Load HR + sport referential data and validate commute distances.",
    schedule=None,          # manual trigger only
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["step2", "ingestion", "referential"],
    default_args={
        "retries": 1,
        "retry_delay": pendulum.duration(seconds=30),
    },
)
def referential_ingestion():

    create_schema = PythonOperator(
        task_id="create_schema",
        python_callable=create_schema_fn,
    )

    ingest_hr = BashOperator(
        task_id="ingest_hr",
        bash_command="python /opt/airflow/scripts/ingestion/ingest_hr.py",
    )

    ingest_sport = BashOperator(
        task_id="ingest_sport",
        bash_command="python /opt/airflow/scripts/ingestion/ingest_sport.py",
    )

    validate_commute = BashOperator(
        task_id="validate_commute",
        bash_command="python /opt/airflow/scripts/ingestion/compute_commute.py",
    )

    # create_schema must complete first, then ingest_hr and ingest_sport run in parallel,
    # then validate_commute runs once both are done (needs employees table populated).
    create_schema >> [ingest_hr, ingest_sport] >> validate_commute


referential_ingestion()
