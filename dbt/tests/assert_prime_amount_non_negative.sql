-- Singular test: prime_amount must be >= 0 for every employee.
-- Returns rows that violate the constraint (should return 0 rows).

SELECT
    id_salarie,
    prime_amount
FROM {{ ref('financial_impact') }}
WHERE prime_amount < 0
