SELECT
    p.payment_id,
    p.order_id,
    o.customer_id,
    o.order_date,
    o.order_month,
    p.payment_type,
    p.payment_value,
    p.payment_status
FROM {{ ref('stg_payments') }} p
INNER JOIN {{ ref('fct_orders') }} o
    ON p.order_id = o.order_id
