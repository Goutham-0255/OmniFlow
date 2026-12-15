WITH current_customers AS (
    SELECT
        customer_id,
        plan_tier,
        CASE plan_tier
            WHEN 'Enterprise' THEN 199.00
            WHEN 'Pro' THEN 49.00
            ELSE 0.00
        END AS monthly_subscription_fee
    FROM {{ ref('dim_customers') }}
    WHERE is_current = TRUE
)
SELECT
    o.order_month,
    c.plan_tier,
    COUNT(DISTINCT o.customer_id) AS active_customers,
    COUNT(DISTINCT o.order_id) AS total_orders,
    SUM(o.total_paid)::NUMERIC(14, 2) AS transactional_revenue,
    SUM(DISTINCT c.monthly_subscription_fee)::NUMERIC(14, 2) AS tier_mrr_sample,
    ROUND(AVG(o.total_paid), 2) AS avg_order_value
FROM {{ ref('fct_orders') }} o
INNER JOIN current_customers c
    ON o.customer_id = c.customer_id
GROUP BY o.order_month, c.plan_tier
ORDER BY o.order_month DESC, c.plan_tier
