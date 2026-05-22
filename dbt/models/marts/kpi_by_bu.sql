-- ============================================================
-- models/marts/kpi_by_bu.sql
-- Step 7 — sub-step 7.8
--
-- Per-BU rollup of headcount, eligibility, and financial impact.
-- One row per business unit — Power BI slices on this.
-- ============================================================

SELECT
    bu,

    COUNT(*)                                                    AS employee_count,

    -- Prime sportive
    COUNT(CASE WHEN eligible_prime_sportive THEN 1 END)         AS count_eligible_prime,
    SUM(prime_amount)                                           AS total_prime_cost,

    -- Wellness days
    COUNT(CASE WHEN eligible_wellness_days THEN 1 END)          AS count_eligible_wellness,
    SUM(wellness_days_awarded)                                   AS total_wellness_days,

    -- Activity engagement
    COUNT(CASE WHEN activity_count_ytd > 0 THEN 1 END)          AS employees_with_activity,

    -- Audit
    CURRENT_TIMESTAMP                                           AS dbt_loaded_at

FROM {{ ref('financial_impact') }}
GROUP BY bu
