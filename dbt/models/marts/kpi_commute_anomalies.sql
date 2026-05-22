-- ============================================================
-- models/marts/kpi_commute_anomalies.sql
-- Step 7 — sub-step 7.8
--
-- Commute validation breakdown for Power BI.
-- Single row with counts per validation state.
--
-- commute_valid values (set by compute_commute.py in Step 2):
--   TRUE  → sport commute mode + distance within threshold
--   NULL  → non-sport commute mode (car, public transit) —
--           never processed, not an anomaly
--   FALSE → sport commute mode but distance exceeds threshold
--           (flagged as anomaly, not rejected)
-- ============================================================

SELECT
    COUNT(*)                                                    AS total_employees,

    COUNT(CASE WHEN commute_valid IS TRUE  THEN 1 END)          AS commute_valid_count,
    COUNT(CASE WHEN commute_valid IS FALSE THEN 1 END)          AS commute_anomaly_count,
    COUNT(CASE WHEN commute_valid IS NULL  THEN 1 END)          AS commute_not_applicable,

    -- Audit
    CURRENT_TIMESTAMP                                           AS dbt_loaded_at

FROM {{ source('sportdata', 'employees') }}
