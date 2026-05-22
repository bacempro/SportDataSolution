-- Singular test: wellness_days_awarded must be >= 0 for every employee.
-- Returns rows that violate the constraint (should return 0 rows).

SELECT
    id_salarie,
    wellness_days_awarded
FROM {{ ref('financial_impact') }}
WHERE wellness_days_awarded < 0
