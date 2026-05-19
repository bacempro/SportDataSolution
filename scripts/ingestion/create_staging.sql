-- ============================================================
-- scripts/ingestion/create_staging.sql
-- Step 7 — sub-step 7.1
--
-- Creates the staging_activity table in the sportdata DB.
-- This is the Spark→PostgreSQL landing zone and the dbt source.
--
-- Why a standalone migration (not init.sh): the postgres_data volume
-- already contains ~1300 generated activities + referentials from
-- Steps 2–3. init.sh only runs on first boot of an empty volume,
-- so adding the DDL there would force `docker compose down -v`
-- and wipe everything. This file is applied surgically via psql.
--
-- Idempotent: re-running is a no-op (CREATE ... IF NOT EXISTS).
--
-- Apply (run on Windows host, from SportDataSolution/):
--   Get-Content scripts\ingestion\create_staging.sql `
--     | docker exec -i sportdata_postgres psql -U sportdata_user -d sportdata
--
-- Verify:
--   docker exec -i sportdata_postgres psql -U sportdata_user -d sportdata `
--     -c "\d staging_activity"
-- ============================================================

-- ------------------------------------------------------------
-- staging_activity
-- 1:1 landing zone for Spark JDBC writes.
-- Schema mirrors activity_events with timestamps already parsed
-- from epoch µs to TIMESTAMPTZ (done in Spark before the JDBC write).
-- Spark uses .mode("overwrite").option("truncate", "true") so this
-- table is TRUNCATEd + reloaded on every ETL run — idempotent.
-- No FK to employees: Spark truncates every run, which would break
-- referential integrity. We enforce it in dbt tests instead.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging_activity (
    id              INTEGER                  PRIMARY KEY,        -- Copied from activity_events.id (NOT a new sequence — natural dedup key)
    id_salarie      INTEGER                  NOT NULL,           -- Logical FK → employees.id_salarie (enforced in dbt tests, not here)
    sport_type      VARCHAR(50)              NOT NULL,
    date_debut      TIMESTAMP WITH TIME ZONE NOT NULL,           -- Parsed by Spark from epoch µs → UTC
    date_fin        TIMESTAMP WITH TIME ZONE NOT NULL,
    distance_m      INTEGER,                                     -- Nullable: yoga, musculation, etc. have no distance
    commentaire     TEXT,                                        -- Nullable, free-form
    created_at      TIMESTAMP WITH TIME ZONE NOT NULL,           -- CDC row insert time (parsed from activity_events.created_at)
    etl_loaded_at   TIMESTAMP WITH TIME ZONE NOT NULL            -- Audit: Spark job timestamp. Powers "freshness" indicator in Power BI.
);

-- ------------------------------------------------------------
-- idx_staging_activity_id_salarie
-- Every mart model joins staging_activity → employees on id_salarie.
-- Without this index each join does a seq scan; trivial cost to add now.
-- ------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_staging_activity_id_salarie
    ON staging_activity(id_salarie);

-- ------------------------------------------------------------
-- Privileges (defensive — sportdata_user already owns the DB,
-- but this makes the intent explicit for future least-privilege audit).
-- ------------------------------------------------------------
-- GRANT SELECT, INSERT, TRUNCATE ON staging_activity TO sportdata_user;
-- Currently commented: sportdata_user owns the DB and inherits all privileges.
-- Uncomment + adjust before Step 10 if we split into separate ETL/read users.
