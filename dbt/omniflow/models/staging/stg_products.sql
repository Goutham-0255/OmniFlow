SELECT
    product_id,
    TRIM(category_name) AS category_name,
    price::NUMERIC(10, 2) AS price,
    weight_g::INTEGER AS weight_g
FROM {{ source('raw', 'products') }}
