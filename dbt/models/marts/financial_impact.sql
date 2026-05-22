-- ============================================================
-- models/marts/financial_impact.sql
-- Step 7 — sub-step 7.8
--
-- One row per employee (all 161).  Computes the actual financial
-- amounts from the eligibility flags set in eligibility.sql.
--
-- Non-eligible employees get 0 (not NULL) so SUM() in the KPI
-- models works without COALESCE gymnastics.
--
-- Business rules (config-driven via dbt vars):
--   - prime_amount       = salaire_brut * prime_sportive_rate
--                          (only if eligible_prime_sportive)
--   - wellness_days      = wellness_days_awarded
--                          (only if eligible_wellness_days)
-- ============================================================

SELECT
    id_salarie,
    nom,
    prenom,
    bu,
    salaire_brut,
    moyen_deplacement,
    sport_declared,
    activity_count_ytd,

    eligible_prime_sportive,
    eligible_wellness_days,

    -- ── Financial amounts ────────────────────────────────────
    CASE
        WHEN eligible_prime_sportive
        THEN ROUND(salaire_brut * {{ var('prime_sportive_rate') }}, 2)
        ELSE 0
    END                             AS prime_amount,

    CASE
        WHEN eligible_wellness_days
        THEN {{ var('wellness_days_awarded') }}
        ELSE 0
    END                             AS wellness_days_awarded,

    -- ── Audit ────────────────────────────────────────────────
    CURRENT_TIMESTAMP               AS dbt_loaded_at

FROM {{ ref('eligibility') }}
