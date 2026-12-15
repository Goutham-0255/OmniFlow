WITH item_agg AS (
    SELECT
        order_id,
        SUM(quantity) AS total_items,
        SUM(line_total) AS items_subtotal
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
),
pay_agg AS (
    SELECT
        order_id,
        SUM(payment_value) AS total_paid,
        MAX(payment_type) AS primary_payment_type,
        MAX(payment_status) AS payment_status
    FROM {{ ref('stg_payments') }}
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    o.order_purchase_ts,
    DATE(o.order_purchase_ts) AS order_date,
    o.order_month,
    o.order_delivered_ts,
    COALESCE(i.total_items, 0) AS total_items,
    COALESCE(i.items_subtotal, 0)::NUMERIC(12, 2) AS items_subtotal,
    COALESCE(p.total_paid, 0)::NUMERIC(12, 2) AS total_paid,
    p.primary_payment_type,
    p.payment_status
FROM {{ ref('stg_orders') }} o
LEFT JOIN item_agg i ON o.order_id = i.order_id
LEFT JOIN pay_agg p ON o.order_id = p.order_id
