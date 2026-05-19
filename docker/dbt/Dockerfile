# ============================================================
# dbt image — Projet 12 POC Avantages Sportifs
# Base: python:3.11-slim
#
# Purpose: dbt-postgres runtime, launched EPHEMERALLY by Airflow
# DockerOperator (one container per `dbt run` / `dbt test` invocation).
# This image is NOT run as a long-lived docker-compose service.
#
# Build (from SportDataSolution/):
#   docker build -t sportdata-dbt:latest .\docker\dbt
#
# At task time, DockerOperator runs:
#   docker run --rm --network sportdata_net \
#     -v ./dbt:/dbt -v ./config:/config:ro \
#     -v ./dbt/profiles.yml:/root/.dbt/profiles.yml:ro \
#     sportdata-dbt:latest \
#     dbt run --project-dir /dbt --profiles-dir /root/.dbt --vars '...'
# ============================================================

FROM python:3.11-slim

# git is required by dbt (checked at `dbt debug`, used for `dbt deps` / packages).
RUN apt-get update \
 && apt-get install -y --no-install-recommends git \
 && rm -rf /var/lib/apt/lists/*

# Install dbt-postgres + pyyaml.
# Pinned to dbt 1.7–1.8 series for stable PostgreSQL adapter behaviour.
# pyyaml lets any in-container helper script parse benefit_params.yml.
RUN pip install --no-cache-dir \
    "dbt-postgres>=1.7,<1.9" \
    pyyaml

# Default working dir matches the bind mount target.
# DockerOperator overrides with --project-dir on the command line, but this
# makes interactive `docker run -it sportdata-dbt:latest bash` land in /dbt.
WORKDIR /dbt

# No CMD / ENTRYPOINT — DockerOperator supplies the command at task time:
#   dbt run  --project-dir /dbt --profiles-dir /root/.dbt --vars '...'
#   dbt test --project-dir /dbt --profiles-dir /root/.dbt
