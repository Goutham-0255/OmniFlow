SELECT
    customer_id,
    LOWER(TRIM(email)) AS email,
    TRIM(city) AS city,
    UPPER(TRIM(state)) AS state,
    plan_tier,
    created_at::TIMESTAMP AS created_at,
    updated_at::TIMESTAMP AS updated_at
FROM {{ source('raw', 'customers') }}
