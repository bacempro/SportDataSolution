-- ============================================================
-- models/staging/stg_activity.sql
-- Step 7 — sub-step 7.7
--
-- Light renaming + typing layer over the Spark-loaded
-- staging_activity table.  No business logic here — that
-- belongs in the marts layer (eligibility, financial_impact,
-- kpi_* models).
--
-- Materialized as VIEW (set in dbt_project.yml → staging folder):
--   zero storage overhead, always reflects the latest ETL load.
--
-- References the source via source() so dbt tracks lineage
-- and freshness automatically (sources.yml — sub-step 7.6).
--
-- Audit fix M4: etl_loaded_at is carried through for downstream
-- freshness indicators in Power BI.
-- ============================================================

SELECT
    -- ── Identity ──────────────────────────────────────────────
    id              AS activity_id,
    id_salarie      AS employee_id,

    -- ── Activity descriptors ─────────────────────────────────
    sport_type,
    date_debut      AS started_at,
    date_fin        AS ended_at,

    -- ── Distance ─────────────────────────────────────────────
    distance_m,
    -- Derived: benefit_params thresholds are in km; avoids
    -- repeating the conversion in every mart model.
    ROUND(distance_m / 1000.0, 2)   AS distance_km,

    -- ── Duration ─────────────────────────────────────────────
    -- Derived from the two timestamps.  EXTRACT(EPOCH FROM ...)
    -- gives seconds; divide by 60 for minutes.
    ROUND(
        EXTRACT(EPOCH FROM (date_fin - date_debut)) / 60.0,
        1
    )                               AS duration_minutes,

    -- ── Free-text ────────────────────────────────────────────
    commentaire     AS comment,

    -- ── Audit / lineage ──────────────────────────────────────
    created_at,
    etl_loaded_at

FROM {{ source('sportdata', 'staging_activity') }}
