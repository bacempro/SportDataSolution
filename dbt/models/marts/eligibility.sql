-- ============================================================
-- models/marts/eligibility.sql
-- Step 7 — sub-step 7.8
--
-- One row per employee (all 161).  Joins the staging activity
-- view with HR and sport referentials to produce two eligibility
-- flags that drive everything downstream.
--
-- Business rules (from benefit_params.yml, injected as dbt vars):
--   - Prime sportive:  commute_valid = TRUE
--   - Wellness days:   YTD activity count >= activity_threshold
--
-- YTD is computed in Europe/Paris timezone (audit fix L3) so an
-- activity recorded at 23:30 UTC on 31 Dec counts as 1 Jan in
-- Paris if it crosses midnight locally.
--
-- Materialized as TABLE (dbt_project.yml → marts folder) so
-- downstream marts and Power BI read a physical snapshot.
-- ============================================================

WITH activity_counts AS (
    SELECT
        employee_id,
        COUNT(*) AS activity_count_ytd
    FROM {{ ref('stg_activity') }}
    WHERE
        EXTRACT(YEAR FROM (started_at AT TIME ZONE 'Europe/Paris'))
        = EXTRACT(YEAR FROM (CURRENT_DATE AT TIME ZONE 'Europe/Paris'))
    GROUP BY employee_id
)

SELECT
    -- ── Employee identity ────────────────────────────────────
    e.id_salarie,
    e.nom,
    e.prenom,
    e.bu,
    e.salaire_brut,
    e.moyen_deplacement,
    e.commute_valid,
    e.computed_distance_km,

    -- ── Sport declaration ────────────────────────────────────
    sd.sport_declared,

    -- ── Activity volume ──────────────────────────────────────
    COALESCE(ac.activity_count_ytd, 0) AS activity_count_ytd,

    -- ── Eligibility flags ────────────────────────────────────
    -- Prime: requires a validated sport commute (walk/run ≤15 km
    -- or bike/scooter ≤25 km — already encoded in commute_valid
    -- by compute_commute.py in Step 2).
    (e.commute_valid IS TRUE)                                       AS eligible_prime_sportive,

    -- Wellness days: requires at least activity_threshold (default 15)
    -- validated activities in the current calendar year.
    (COALESCE(ac.activity_count_ytd, 0) >= {{ var('activity_threshold') }})
                                                                    AS eligible_wellness_days,

    -- ── Audit ────────────────────────────────────────────────
    CURRENT_TIMESTAMP                                               AS dbt_loaded_at

FROM {{ source('sportdata', 'employees') }}      AS e

LEFT JOIN {{ source('sportdata', 'sport_declared') }} AS sd
    ON e.id_salarie = sd.id_salarie

LEFT JOIN activity_counts AS ac
    ON e.id_salarie = ac.employee_id
