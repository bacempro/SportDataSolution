"""
dags/etl_pipeline_dag.py
Step 7 — sub-step 7.10

Full ETL pipeline DAG — orchestrates the entire data flow from raw
quality gate through Spark ETL to dbt transformation and testing.

Task chain:
    ge_checkpoint >> spark_etl >> dbt_run >> dbt_test

Operators:
    - ge_checkpoint : BashOperator  (GE venv inside Airflow container)
    - spark_etl     : DockerOperator (ephemeral sportdata-spark:3.5.1)
    - dbt_run       : DockerOperator (ephemeral sportdata-dbt:latest)
    - dbt_test      : DockerOperator (ephemeral sportdata-dbt:latest)

Config-driven: benefit_params.yml is read at DAG parse time to build
the dbt --vars payload. Runtime vars are the source of truth (audit
fix L2); dbt_project.yml vars are only defaults.

Schedule: manual trigger (schedule=None) for POC.
"""

from __future__ import annotations

import json
import os
from datetime import datetime

import yaml
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

# -------------------------------------------------------------------
# Read benefit_params.yml at parse time → dbt --vars payload
# -------------------------------------------------------------------
# Airflow mounts ./config at /opt/airflow/config (see docker-compose).
_PARAMS_PATH = "/opt/airflow/config/benefit_params.yml"

def _load_dbt_vars() -> str:
    """
    Read benefit_params.yml and return a JSON string suitable for
    dbt run --vars '...'.

    Falls back to project defaults if the file is missing (should
    never happen in normal operation — the file is mounted :ro).
    """
    defaults = {
        "prime_sportive_rate": 0.05,
        "activity_threshold": 15,
        "wellness_days_awarded": 5,
    }
    try:
        with open(_PARAMS_PATH) as f:
            params = yaml.safe_load(f)
        return json.dumps({
            "prime_sportive_rate": params["prime_sportive"]["rate"],
            "activity_threshold": params["wellness_days"]["activity_threshold"],
            "wellness_days_awarded": params["wellness_days"]["days_awarded"],
        })
    except Exception:
        return json.dumps(defaults)


DBT_VARS = _load_dbt_vars()

# -------------------------------------------------------------------
# Shared Docker config
# -------------------------------------------------------------------
# Network: all ephemeral containers attach to sportdata_net so they
# can resolve service names (postgres, redpanda, spark-master).
DOCKER_NETWORK = "sportdata_net"

# Credentials forwarded to ephemeral containers.
# These env vars are already in the Airflow container's environment
# (inherited from .env via docker-compose x-airflow-common).
POSTGRES_USER = os.environ.get("POSTGRES_USER", "sportdata_user")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "")

# -------------------------------------------------------------------
# Mount helpers
# -------------------------------------------------------------------
# DockerOperator `mounts` parameter uses docker-py Mount objects.
# The source paths are ABSOLUTE HOST PATHS — DockerOperator talks to
# the host Docker daemon (via the mounted socket), so paths must be
# relative to the HOST filesystem, not the Airflow container.
#
# We derive the host project root from the AIRFLOW_PROJ_DIR env var
# if set, otherwise from a sensible default. In our docker-compose
# the Airflow build context is "." (SportDataSolution/), so the
# working directory on the host is the project root.
#
# IMPORTANT: DockerOperator creates containers via the HOST docker
# daemon. Mount sources must be host paths. Since we cannot reliably
# detect the host project root from inside the Airflow container,
# we use a dedicated env var.
#
# Set HOST_PROJECT_DIR in docker-compose environment or .env to the
# absolute host path of SportDataSolution/ 
# If not set, we fall back to /opt/airflow which will NOT work for
# DockerOperator mounts — the DAG will fail with a clear error.
HOST_PROJECT_DIR = os.environ.get("HOST_PROJECT_DIR", "")

def _host_path(relative: str) -> str:
    """Resolve a project-relative path to an absolute host path."""
    if not HOST_PROJECT_DIR:
        raise ValueError(
            "HOST_PROJECT_DIR env var is not set. DockerOperator needs "
            "absolute host paths for bind mounts. Set it in .env or "
            "docker-compose.yml to the absolute host path of "
            "SportDataSolution/ (e.g. C:/Users/.../SportDataSolution)."
        )
    return os.path.join(HOST_PROJECT_DIR, relative).replace("\\", "/")


# -------------------------------------------------------------------
# DAG definition
# -------------------------------------------------------------------
with DAG(
    dag_id="etl_pipeline",
    description=(
        "Full ETL: GE quality gate → Spark CDC ingest → "
        "dbt transform → dbt test"
    ),
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["etl", "spark", "dbt", "quality"],
) as dag:

    # ── Task 1: Great Expectations quality gate ───────────────
    # Runs inside the Airflow container (BashOperator) using the
    # isolated GE venv from Step 4. If ANY expectation fails,
    # this task fails and the DAG stops — Spark never runs on
    # bad raw data.
    ge_checkpoint = BashOperator(
        task_id="ge_checkpoint",
        bash_command=(
            "/opt/ge-venv/bin/python "
            "/opt/airflow/scripts/quality/run_ge_checkpoint.py"
        ),
    )

    # ── Task 2: Spark ETL ─────────────────────────────────────
    # Ephemeral container using our custom Spark image (includes
    # delta-spark Python package). Connects to the existing
    # spark-master cluster, reads Redpanda, writes Delta Lake +
    # PostgreSQL staging_activity.
    spark_etl = DockerOperator(
        task_id="spark_etl",
        image="sportdata-spark:3.5.1",
        command=(
            "/opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "/opt/spark/scripts/etl/spark_etl.py"
        ),
        network_mode=DOCKER_NETWORK,
        mounts=[
            Mount(
                source=_host_path("scripts"),
                target="/opt/spark/scripts",
                type="bind",
                read_only=True,
            ),
            Mount(
                source=_host_path("spark/jars"),
                target="/opt/spark/custom-jars",
                type="bind",
                read_only=True,
            ),
            Mount(
                source=_host_path("data/delta_lake"),
                target="/opt/spark/delta",
                type="bind",
                read_only=False,
            ),
            Mount(
                source=_host_path("docker/spark/spark-defaults.conf"),
                target="/opt/spark/conf/spark-defaults.conf",
                type="bind",
                read_only=True,
            ),
        ],
        environment={
            "POSTGRES_USER": POSTGRES_USER,
            "POSTGRES_PASSWORD": POSTGRES_PASSWORD,
            "POSTGRES_JDBC_URL": "jdbc:postgresql://postgres:5432/sportdata",
            "REDPANDA_BOOTSTRAP": "redpanda:29092",
        },
        auto_remove="success",
        docker_url="unix://var/run/docker.sock",
        mount_tmp_dir=False,
    )

    # ── Task 3: dbt run ───────────────────────────────────────
    # Ephemeral container builds all dbt models (staging view +
    # mart tables). Vars injected from benefit_params.yml.
    dbt_run = DockerOperator(
        task_id="dbt_run",
        image="sportdata-dbt:latest",
        command=(
            "dbt run "
            "--project-dir /dbt "
            "--profiles-dir /root/.dbt "
            f"--vars '{DBT_VARS}'"
        ),
        network_mode=DOCKER_NETWORK,
        mounts=[
            Mount(
                source=_host_path("dbt"),
                target="/dbt",
                type="bind",
                read_only=False,
            ),
            Mount(
                source=_host_path("dbt/profiles.yml"),
                target="/root/.dbt/profiles.yml",
                type="bind",
                read_only=True,
            ),
            Mount(
                source=_host_path("config"),
                target="/config",
                type="bind",
                read_only=True,
            ),
        ],
        environment={
            "POSTGRES_USER": POSTGRES_USER,
            "POSTGRES_PASSWORD": POSTGRES_PASSWORD,
        },
        auto_remove="success",
        docker_url="unix://var/run/docker.sock",
        mount_tmp_dir=False,
    )

    # ── Task 4: dbt test ──────────────────────────────────────
    # Runs all schema.yml + singular tests. If any fail, the DAG
    # marks the pipeline as degraded — data is present but may
    # have quality issues at the analytical layer.
    dbt_test = DockerOperator(
        task_id="dbt_test",
        image="sportdata-dbt:latest",
        command=(
            "dbt test "
            "--project-dir /dbt "
            "--profiles-dir /root/.dbt"
        ),
        network_mode=DOCKER_NETWORK,
        mounts=[
            Mount(
                source=_host_path("dbt"),
                target="/dbt",
                type="bind",
                read_only=False,
            ),
            Mount(
                source=_host_path("dbt/profiles.yml"),
                target="/root/.dbt/profiles.yml",
                type="bind",
                read_only=True,
            ),
        ],
        environment={
            "POSTGRES_USER": POSTGRES_USER,
            "POSTGRES_PASSWORD": POSTGRES_PASSWORD,
        },
        auto_remove="success",
        docker_url="unix://var/run/docker.sock",
        mount_tmp_dir=False,
    )

    # ── Task dependencies ─────────────────────────────────────
    ge_checkpoint >> spark_etl >> dbt_run >> dbt_test
