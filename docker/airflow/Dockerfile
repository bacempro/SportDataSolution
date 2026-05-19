# ============================================================
# Airflow image — Projet 12 POC Avantages Sportifs
# Base: apache/airflow:2.9.3
# Adds: project Python deps from requirements.txt
# Runs as: airflow user (never root for runtime)
# ============================================================

FROM apache/airflow:2.9.3

# ------------------------------------------------------------
# Docker CLI for DockerOperator (D6 — Step 7 audit H1/H2)
# Required so Airflow tasks can launch ephemeral Spark/dbt containers
# via /var/run/docker.sock (mounted in docker-compose.yml).
#
# We install ONLY the CLI (docker.io provides /usr/bin/docker), not the
# daemon. The CLI talks to the host's Docker daemon through the mounted
# socket — pattern is "Docker-out-of-Docker" (DooD), not nested Docker.
#
# Security: mounting the host socket gives this container root-equivalent
# access on the host. Acceptable for local POC — flagged for README before
# Step 10 (public repo audit).
# ------------------------------------------------------------
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl gnupg \
 && install -m 0755 -d /etc/apt/keyrings \
 && curl -fsSL https://download.docker.com/linux/debian/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg \
 && chmod a+r /etc/apt/keyrings/docker.gpg \
 && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/debian $(. /etc/os-release && echo "$VERSION_CODENAME") stable" > /etc/apt/sources.list.d/docker.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends docker-ce-cli \
 && rm -rf /var/lib/apt/lists/*
USER airflow

# Copy the project requirements into the image
# The airflow user has pip access in the official image — no sudo needed
COPY requirements.txt /opt/airflow/requirements.txt

# Install all project deps in one layer
# --no-cache-dir keeps the image lean
RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt

# ------------------------------------------------------------
# Isolated venv for Great Expectations
# ------------------------------------------------------------
# Airflow 2.9.x pins SQLAlchemy<2.0 (1.4.x).
# Great Expectations >=1.0 requires SQLAlchemy>=2.0
# (uses sqlalchemy.Select introduced in 2.0).
# Installing GE in Airflow's Python env causes
#   AttributeError: module 'sqlalchemy' has no attribute 'Select'
# at validation time on column-level expectations.
#
# Fix: run GE in its own venv so it gets SQLAlchemy 2.x, while Airflow
# keeps SQLAlchemy 1.4 in /home/airflow/.local. The DAG invokes
# /opt/ge-venv/bin/python explicitly — no PATH or env crossover.
#
# Security: venv is owned by airflow:0 (no setuid, no root at runtime).
# ------------------------------------------------------------
USER root
RUN python -m venv /opt/ge-venv \
 && /opt/ge-venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/ge-venv/bin/pip install --no-cache-dir \
        "sqlalchemy>=2.0,<3.0" \
        "great-expectations==1.17.2" \
        psycopg2-binary \
        python-dotenv \
 && chown -R airflow:0 /opt/ge-venv
USER airflow
