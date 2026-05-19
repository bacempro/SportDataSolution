"""
scripts/etl/spark_etl.py
Step 7 — sub-step 7.5

Batch ETL: Redpanda → Spark → Delta Lake bronze → PostgreSQL staging_activity.

Pipeline:
    1. Read Redpanda `activity_events` topic in batch mode (earliest → latest).
    2. Parse each Kafka message value as a Debezium envelope JSON.
    3. Keep only INSERT events (op = "c"); skip "u"/"d"/"r" (none expected — config filters at source — but defensive).
    4. Extract `after` fields; cast epoch µs timestamps → TIMESTAMP (UTC).
    5. Add etl_loaded_at = current_timestamp() (Spark job time).
    6. Delta Lake MERGE on `id` into /opt/spark/delta/activity_events/
       (idempotent re-runs — only NEW ids are inserted).
    7. Read the full Delta table back as the canonical staging payload.
    8. Write to PostgreSQL `staging_activity` via JDBC, mode=overwrite + truncate=true
       (preserves DDL, PK, and idx_staging_activity_id_salarie).

Invocation (inside the Airflow DAG via DockerOperator → ephemeral apache/spark:3.5.1 container):
    spark-submit \\
        --master spark://spark-master:7077 \\
        --jars /opt/spark/custom-jars/postgresql-42.7.3.jar \\
        /opt/spark/scripts/etl/spark_etl.py

(Delta + Kafka JARs are picked up automatically via spark-defaults.conf's
 extraClassPath wildcard — no need to list them on --jars.)

Required environment variables (set by DockerOperator):
    POSTGRES_JDBC_URL   jdbc:postgresql://postgres:5432/sportdata
    POSTGRES_USER       sportdata_user
    POSTGRES_PASSWORD   <from .env>
    REDPANDA_BOOTSTRAP  redpanda:29092

Author: Bacem — Projet 12 POC Avantages Sportifs
"""

from __future__ import annotations

import logging
import os
import sys

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("spark_etl")


# ---------------------------------------------------------------------------
# Configuration (env-driven, sensible Docker-network defaults)
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.environ.get("REDPANDA_BOOTSTRAP", "redpanda:29092")
KAFKA_TOPIC = "activity_events"

# Delta Lake bronze layer — host-mounted at ./data/delta_lake/ (M3b mount).
DELTA_PATH = "/opt/spark/delta/activity_events"

# PostgreSQL JDBC — uses Docker service name; container-internal port.
POSTGRES_JDBC_URL = os.environ.get(
    "POSTGRES_JDBC_URL", "jdbc:postgresql://postgres:5432/sportdata"
)
POSTGRES_USER = os.environ.get("POSTGRES_USER")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD")
POSTGRES_TABLE = "staging_activity"


# ---------------------------------------------------------------------------
# Debezium envelope schema
# ---------------------------------------------------------------------------
# `after` mirrors activity_events DDL exactly. Order does not matter for
# from_json (it matches by field name), but mirroring the source aids review.
#
# Critical: Debezium emits PostgreSQL TIMESTAMP as epoch MICROSECONDS
# (LongType — 10^6 µs per second). Most code defaults to milliseconds —
# divide by 1_000_000 (not 1_000) when casting to TIMESTAMP.
AFTER_SCHEMA = StructType(
    [
        StructField("id", IntegerType(), nullable=False),
        StructField("id_salarie", IntegerType(), nullable=False),
        StructField("date_debut", LongType(), nullable=False),    # epoch µs
        StructField("sport_type", StringType(), nullable=False),
        StructField("distance_m", IntegerType(), nullable=True),  # nullable
        StructField("date_fin", LongType(), nullable=False),      # epoch µs
        StructField("commentaire", StringType(), nullable=True),  # nullable
        StructField("created_at", LongType(), nullable=False),    # epoch µs
    ]
)

# We only need `op` (filter on "c") and `after` (the actual row).
# `before`, `source`, `ts_ms`, etc. are present in the envelope but ignored.
ENVELOPE_SCHEMA = StructType(
    [
        StructField("op", StringType(), nullable=True),
        StructField("after", AFTER_SCHEMA, nullable=True),
    ]
)


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------
def build_spark_session() -> SparkSession:
    """
    Build the SparkSession.

    Delta extensions are configured both here (defensive — survives running
    the script outside the cluster) AND in spark-defaults.conf (where the
    cluster picks them up automatically). Setting them twice is harmless;
    SparkConf merges on key.
    """
    builder = (
        SparkSession.builder.appName("sportdata_etl_step7")
        # Delta SQL hooks — needed for MERGE / DESCRIBE HISTORY.
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return builder.getOrCreate()


# ---------------------------------------------------------------------------
# Step 1+2: Read Kafka + parse Debezium envelope
# ---------------------------------------------------------------------------
def read_and_parse_kafka(spark: SparkSession) -> DataFrame:
    """
    Read activity_events topic in batch mode and return a DataFrame with the
    `after` struct exploded into top-level columns. Includes ONLY INSERT
    events (op = "c").
    """
    log.info("Reading Kafka topic '%s' from %s ...", KAFKA_TOPIC, KAFKA_BOOTSTRAP)

    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        # Batch read: full topic from beginning to current end.
        # Idempotency comes from Delta MERGE downstream, not from offset tracking.
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    log.info("Raw Kafka rows: %d", raw.count())

    # The Kafka source returns binary `value`. Cast to string, then parse JSON.
    parsed = (
        raw.selectExpr("CAST(value AS STRING) AS json_str")
        .withColumn("envelope", F.from_json("json_str", ENVELOPE_SCHEMA))
        # Drop messages that didn't parse (envelope IS NULL).
        .filter(F.col("envelope").isNotNull())
        # Keep INSERT + snapshot events. Debezium op codes: c=create, u=update, d=delete, r=snapshot read.
        # snapshot.mode=initial replays existing rows as op="r"; live CDC inserts arrive as op="c".
        # Both are needed for a complete dataset. Updates/deletes excluded (append-only activity log).
        .filter(F.col("envelope.op").isin("c", "r"))
        .select("envelope.after.*")
        # Dedup by id: the Kafka topic may contain both a CDC event (op="c")
        # and a snapshot event (op="r") for the same row (drip-inserted rows
        # that existed before the snapshot). Both carry identical `after` data,
        # so a simple dropDuplicates on id is safe. Without this, Delta MERGE
        # would insert both (source evaluated atomically against target), and
        # the downstream JDBC write would hit the PK constraint.
        .dropDuplicates(["id"])
    )

    log.info("Insert events after filter + dedup: %d", parsed.count())
    return parsed


# ---------------------------------------------------------------------------
# Step 4: Cast epoch µs → TIMESTAMP, add audit column
# ---------------------------------------------------------------------------
def normalize_columns(df: DataFrame) -> DataFrame:
    """
    Convert the three epoch-microsecond columns to native Spark TIMESTAMP
    (which JDBC will write as TIMESTAMPTZ in PostgreSQL) and add the
    etl_loaded_at audit column.

    Spark's TIMESTAMP type is timezone-naive in the type system but stored as
    UTC; PostgreSQL TIMESTAMP WITH TIME ZONE stores UTC and converts on read.
    Net effect: timestamps round-trip correctly as UTC throughout.
    """
    return (
        df.withColumn("date_debut", (F.col("date_debut") / F.lit(1_000_000)).cast("timestamp"))
        .withColumn("date_fin", (F.col("date_fin") / F.lit(1_000_000)).cast("timestamp"))
        .withColumn("created_at", (F.col("created_at") / F.lit(1_000_000)).cast("timestamp"))
        .withColumn("etl_loaded_at", F.current_timestamp())
        # Reorder to match staging_activity DDL column order — purely cosmetic
        # but makes EXPLAIN plans and debug output easier to read.
        .select(
            "id",
            "id_salarie",
            "sport_type",
            "date_debut",
            "date_fin",
            "distance_m",
            "commentaire",
            "created_at",
            "etl_loaded_at",
        )
    )


# ---------------------------------------------------------------------------
# Step 6: Delta Lake MERGE
# ---------------------------------------------------------------------------
def merge_into_delta(spark: SparkSession, df: DataFrame) -> None:
    """
    MERGE the new batch into the Delta bronze table on `id`.

    First run: the table doesn't exist yet → createIfNotExists() builds an
    empty Delta table with the same schema, then the MERGE runs cleanly.

    Subsequent runs: MERGE matches on id; only NEW ids are inserted.
    No update path because activity_events is append-only at source —
    if a row reappears in the stream, it's the same row.
    """
    log.info("Ensuring Delta table exists at %s ...", DELTA_PATH)

    (
        DeltaTable.createIfNotExists(spark)
        .location(DELTA_PATH)
        .addColumns(df.schema)
        .execute()
    )

    target = DeltaTable.forPath(spark, DELTA_PATH)
    log.info("Running Delta MERGE on id ...")

    (
        target.alias("t")
        .merge(df.alias("s"), "t.id = s.id")
        .whenNotMatchedInsertAll()
        .execute()
    )

    new_count = spark.read.format("delta").load(DELTA_PATH).count()
    log.info("Delta table row count after MERGE: %d", new_count)


# ---------------------------------------------------------------------------
# Step 7+8: Read Delta back, write to PostgreSQL staging
# ---------------------------------------------------------------------------
def write_staging(spark: SparkSession) -> None:
    """
    Read the full Delta bronze table and overwrite-truncate staging_activity.

    `overwrite` + `truncate=true` semantics (Spark JDBC):
      - Without truncate=true: DROP + CREATE TABLE — wipes our DDL,
        column types, PK, and idx_staging_activity_id_salarie.
      - With truncate=true: TRUNCATE + INSERT — preserves everything.
    Critical for keeping the index we created in 7.1.
    """
    if POSTGRES_USER is None or POSTGRES_PASSWORD is None:
        raise RuntimeError(
            "POSTGRES_USER / POSTGRES_PASSWORD env vars are required "
            "for the JDBC write — none provided."
        )

    df_full = spark.read.format("delta").load(DELTA_PATH)
    row_count = df_full.count()
    log.info("Writing %d rows to PostgreSQL %s ...", row_count, POSTGRES_TABLE)

    (
        df_full.write.format("jdbc")
        .option("url", POSTGRES_JDBC_URL)
        .option("dbtable", POSTGRES_TABLE)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        # truncate=true preserves DDL + index (see docstring above).
        .option("truncate", "true")
        # Batch size keeps memory bounded; 1000 is a sane default for our scale.
        .option("batchsize", 1_000)
        .mode("overwrite")
        .save()
    )
    log.info("JDBC write done.")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main() -> int:
    spark = build_spark_session()
    try:
        df_parsed = read_and_parse_kafka(spark)

        # Empty-batch guard: if the topic has no INSERT events (initial state,
        # Kafka unreachable masked by an error caught upstream, etc.), do NOT
        # cascade to Delta MERGE + JDBC truncate. Truncating staging on an
        # empty read would silently wipe all data the marts depend on.
        if df_parsed.isEmpty():
            log.warning("No INSERT events in topic — skipping Delta MERGE and JDBC write.")
            return 0

        df_norm = normalize_columns(df_parsed)
        merge_into_delta(spark, df_norm)
        write_staging(spark)

        log.info("ETL run complete.")
        return 0
    finally:
        # Spark context is reused across an Airflow run only if we passed an
        # existing one in; here we own it — stop it cleanly so the container
        # exits with the right status code under DockerOperator.
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
