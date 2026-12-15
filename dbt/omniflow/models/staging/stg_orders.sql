SELECT
    order_id,
    customer_id,
    LOWER(TRIM(order_status)) AS order_status,
    order_purchase_ts::TIMESTAMP AS order_purchase_ts,
    order_delivered_ts::TIMESTAMP AS order_delivered_ts,
    order_month
FROM {{ source('raw', 'orders') }}
