-- ============================================================
-- models/marts/kpi_company.sql
-- Step 7 — sub-step 7.8
--
-- Single-row company-wide scalar KPIs for Power BI.
-- Reads from financial_impact (which already has eligibility
-- flags + amounts for all 161 employees).
-- ============================================================

SELECT
    COUNT(*)                                                    AS total_employees,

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
