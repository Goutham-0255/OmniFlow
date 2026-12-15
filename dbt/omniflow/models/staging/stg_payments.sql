SELECT
    payment_id,
    order_id,
    LOWER(TRIM(payment_type)) AS payment_type,
    payment_value::NUMERIC(10, 2) AS payment_value,
    LOWER(TRIM(payment_status)) AS payment_status
FROM {{ source('raw', 'payments') }}
