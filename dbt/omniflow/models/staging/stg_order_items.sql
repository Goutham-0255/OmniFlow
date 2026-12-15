SELECT
    order_item_id,
    order_id,
    product_id,
    quantity::INTEGER AS quantity,
    item_price::NUMERIC(10, 2) AS item_price,
    (quantity * item_price)::NUMERIC(12, 2) AS line_total
FROM {{ source('raw', 'order_items') }}
