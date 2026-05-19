# ============================================================
# Spark image — Projet 12 POC Avantages Sportifs
# Base: apache/spark:3.5.1
#
# Extends the stock image with the delta-spark Python package.
# The JVM-side Delta JARs are already on the classpath via
# spark-defaults.conf (extraClassPath → /opt/spark/custom-jars/*).
# This Dockerfile adds the Python side so `from delta.tables import DeltaTable`
# resolves at runtime.
#
# Build (from SportDataSolution/):
#   docker compose build spark-master spark-worker
# ============================================================

FROM apache/spark:3.5.1

USER root
RUN pip install --no-cache-dir delta-spark==3.2.0
USER spark
