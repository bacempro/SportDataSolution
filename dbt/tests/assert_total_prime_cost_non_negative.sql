-- Singular test: total_prime_cost at company level must be >= 0.
-- Returns rows that violate the constraint (should return 0 rows).

SELECT
    total_prime_cost
FROM {{ ref('kpi_company') }}
WHERE total_prime_cost < 0
