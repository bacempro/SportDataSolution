-- ============================================================
-- models/marts/kpi_by_sport.sql
-- Step 7 — sub-step 7.8
--
-- Sport-type distribution of activities YTD.
-- One row per sport type — Power BI uses this for the practice
-- breakdown chart.
--
-- YTD filter uses Europe/Paris timezone (audit fix L3).
-- ============================================================

SELECT
    sport_type,

    COUNT(*)                                AS activity_count,
    COUNT(DISTINCT employee_id)             AS athlete_count,

    ROUND(AVG(duration_minutes), 1)         AS avg_duration_minutes,
    ROUND(AVG(distance_km), 2)              AS avg_distance_km,

    -- Audit
    CURRENT_TIMESTAMP                       AS dbt_loaded_at

FROM {{ ref('stg_activity') }}
WHERE
    EXTRACT(YEAR FROM (started_at AT TIME ZONE 'Europe/Paris'))
    = EXTRACT(YEAR FROM (CURRENT_DATE AT TIME ZONE 'Europe/Paris'))
GROUP BY sport_type
