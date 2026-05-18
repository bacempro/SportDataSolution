"""
data_quality_dag.py
───────────────────
Airflow DAG — data quality gate on activity_events.

Runs the Great Expectations checkpoint against the live activity_events table.
If any expectation fails the task fails and no downstream task runs.

Trigger: manual (schedule=None). Run from the Airflow UI on demand,
or wire as an upstream dependency before the dbt task in Step 7.
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="data_quality_check",
    description="GE checkpoint — activity_events raw-layer quality gate",
    schedule=None,          # on-demand only
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["quality", "great-expectations"],
) as dag:

    # GE runs in its own venv (see docker/airflow/Dockerfile).
    # Calling /opt/ge-venv/bin/python directly avoids Airflow's SQLAlchemy 1.4
    # — GE 1.17 needs SQLAlchemy 2.x, which lives only in this venv.
    run_ge_checkpoint = BashOperator(
        task_id="run_ge_checkpoint",
        bash_command="/opt/ge-venv/bin/python /opt/airflow/scripts/quality/run_ge_checkpoint.py",
    )
