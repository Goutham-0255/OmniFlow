SELECT
    dbt_scd_id AS customer_sk,
    customer_id,
    email,
    city,
    state,
    plan_tier,
    created_at,
    updated_at,
    dbt_valid_from AS valid_from,
    dbt_valid_to AS valid_to,
    (dbt_valid_to IS NULL) AS is_current
FROM {{ ref('snap_customers') }}
