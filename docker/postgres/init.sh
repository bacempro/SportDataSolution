#!/bin/bash
# ============================================================
# SportDataSolution/docker/postgres/init.sh
#
# HOW THIS RUNS:
# The official postgres Docker image ships with an entrypoint
# script that automatically scans /docker-entrypoint-initdb.d/
# and executes every .sql and .sh file found there —
# in alphabetical order — but ONLY on the very first startup,
# when the data volume is empty (fresh initialization).
# On any subsequent restart, this folder is ignored entirely.
#
# This script is bind-mounted into that folder via docker-compose:
#   ./docker/postgres/init.sh:/docker-entrypoint-initdb.d/init.sh
#
# WHAT IT DOES:
# Docker already creates the superuser (POSTGRES_USER) and the
# main database (POSTGRES_DB = sportdata) from env vars before
# this script runs. This script only creates the second database
# (airflow_meta) and grants the same user access to it.
# Both databases share one user — no user switching needed.
# ============================================================

set -e

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" \
     --dbname   "$POSTGRES_DB" \
     <<-EOSQL

    CREATE DATABASE airflow_meta
        OWNER      "$POSTGRES_USER"
        ENCODING   'UTF8'
        LC_COLLATE 'en_US.utf8'
        LC_CTYPE   'en_US.utf8'
        TEMPLATE   template0;

    GRANT ALL PRIVILEGES ON DATABASE airflow_meta TO "$POSTGRES_USER";

EOSQL

echo "airflow_meta database created and granted to $POSTGRES_USER."
