"""
dags/generate_activities.py
DAG: generate_activities

Runs the historical activity data generator (Step 3).
Calls scripts/generation/generate_activities.py via BashOperator.

Single task — no upstream dependencies beyond the referential tables
(employees + sport_declared) already being populated by referential_ingestion.

Schedule: None (manual trigger only — one-shot historical load).
"""

import pendulum
from airflow.decorators import dag
from airflow.operators.bash import BashOperator


@dag(
    dag_id="generate_activities",
    description="Generate 12 months of synthetic Strava-like activity records.",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["step3", "generation"],
    default_args={
        "retries": 1,
        "retry_delay": pendulum.duration(seconds=30),
    },
)
def generate_activities():

    BashOperator(
        task_id="generate_activities",
        bash_command="python /opt/airflow/scripts/generation/generate_activities.py",
    )


generate_activities()
