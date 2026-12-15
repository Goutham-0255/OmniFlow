-- ============================================================================
-- OmniFlow ClickHouse Analytics Queries
-- ============================================================================

-- 1. Funnel Conversion & Drop-Off Rates (Objective #1)
SELECT
    level_1_views,
    level_2_cart,
    level_3_checkout,
    level_4_completed,
    round(level_2_cart * 100.0 / nullIf(level_1_views, 0), 2) AS view_to_cart_pct,
    round(level_3_checkout * 100.0 / nullIf(level_2_cart, 0), 2) AS cart_to_checkout_pct,
    round(level_4_completed * 100.0 / nullIf(level_3_checkout, 0), 2) AS checkout_to_order_pct,
    round(level_4_completed * 100.0 / nullIf(level_1_views, 0), 2) AS overall_conversion_pct
FROM (
    SELECT
        countIf(step >= 1) AS level_1_views,
        countIf(step >= 2) AS level_2_cart,
        countIf(step >= 3) AS level_3_checkout,
        countIf(step >= 4) AS level_4_completed
    FROM (
        SELECT
            session_id,
            windowFunnel(3600)(
                event_ts,
                event_type = 'page_view',
                event_type = 'add_to_cart',
                event_type = 'checkout_started',
                event_type = 'order_completed'
            ) AS step
        FROM omniflow_olap.clickstream_events FINAL
        GROUP BY session_id
    )
);

-- 2. Funnel Breakdown by Device (mobile vs web)
SELECT
    device,
    countIf(event_type = 'page_view') AS page_views,
    countIf(event_type = 'add_to_cart') AS add_to_cart,
    countIf(event_type = 'checkout_started') AS checkout_started,
    countIf(event_type = 'order_completed') AS order_completed,
    countIf(event_type = 'subscription_upgraded') AS subscription_upgrades
FROM omniflow_olap.clickstream_events FINAL
GROUP BY device;

-- 3. Duplicate Retry Event Detection (Objective #3)
SELECT
    count() AS total_raw_events,
    uniqExact(event_id) AS unique_events,
    total_raw_events - unique_events AS duplicate_retry_events,
    round((total_raw_events - unique_events) * 100.0 / nullIf(total_raw_events, 0), 2) AS duplicate_rate_pct
FROM omniflow_olap.clickstream_raw;

-- 4. Orphan Foreign Key Clickstream Events (Objective #3)
SELECT
    countIf(startsWith(customer_id, 'orphan_')) AS orphan_customer_events,
    countIf(startsWith(product_id, 'orphan_')) AS orphan_product_events
FROM omniflow_olap.clickstream_events FINAL;
