SELECT
    product_id,
    category_name,
    price,
    weight_g
FROM {{ ref('stg_products') }}
