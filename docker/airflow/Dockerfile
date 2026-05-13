# ============================================================
# Airflow image — Projet 12 POC Avantages Sportifs
# Base: apache/airflow:2.9.3
# Adds: project Python deps from requirements.txt
# Runs as: airflow user (never root)
# ============================================================

FROM apache/airflow:2.9.3

# Copy the project requirements into the image
# The airflow user has pip access in the official image — no sudo needed
COPY requirements.txt /opt/airflow/requirements.txt

# Install all project deps in one layer
# --no-cache-dir keeps the image lean
RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt
