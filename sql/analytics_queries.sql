-- ============================================================
-- Analytics Queries for the Gold Layer Warehouse
-- Run against PostgreSQL after pipeline completes
-- ============================================================

-- ─── 1. Daily KPI Dashboard ───
-- Revenue, users, conversion rate by day
SELECT
    d.full_date,
    d.day_name,
    m.total_events,
    m.unique_users,
    m.total_revenue,
    m.purchases,
    ROUND(m.conversion_rate * 100, 2) AS conversion_rate_pct,
    ROUND(m.total_revenue / NULLIF(m.purchases, 0), 2) AS avg_order_value
FROM analytics.fact_daily_metrics m
JOIN analytics.dim_date d ON d.date_key = m.date_key
ORDER BY d.full_date DESC
LIMIT 30;


-- ─── 2. Revenue by Product Category ───
SELECT
    p.category,
    p.subcategory,
    COUNT(DISTINCT e.event_id) AS purchase_count,
    SUM(e.quantity) AS total_units,
    SUM(e.revenue) AS total_revenue,
    ROUND(AVG(e.revenue), 2) AS avg_revenue_per_order
FROM analytics.fact_events e
JOIN analytics.dim_products p ON p.product_id = e.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category, p.subcategory
ORDER BY total_revenue DESC;


-- ─── 3. User Engagement Funnel ───
-- Tracks drop-off from page_view → product_view → add_to_cart → purchase
SELECT
    'page_view' AS stage,
    1 AS stage_order,
    COUNT(DISTINCT user_id) AS unique_users
FROM analytics.fact_events WHERE event_type = 'page_view'
UNION ALL
SELECT 'product_view', 2, COUNT(DISTINCT user_id)
FROM analytics.fact_events WHERE event_type = 'product_view'
UNION ALL
SELECT 'add_to_cart', 3, COUNT(DISTINCT user_id)
FROM analytics.fact_events WHERE event_type = 'add_to_cart'
UNION ALL
SELECT 'purchase', 4, COUNT(DISTINCT user_id)
FROM analytics.fact_events WHERE event_type = 'purchase'
ORDER BY stage_order;


-- ─── 4. Top 10 Revenue-Generating Users ───
SELECT
    u.user_id,
    u.user_name,
    u.user_tier,
    u.country,
    COUNT(e.event_id) AS total_purchases,
    SUM(e.revenue) AS total_revenue,
    ROUND(AVG(e.revenue), 2) AS avg_order_value
FROM analytics.fact_events e
JOIN analytics.dim_users u ON u.user_id = e.user_id
WHERE e.event_type = 'purchase'
GROUP BY u.user_id, u.user_name, u.user_tier, u.country
ORDER BY total_revenue DESC
LIMIT 10;


-- ─── 5. Device & Browser Analytics ───
SELECT
    e.device_type,
    e.browser,
    COUNT(*) AS total_events,
    COUNT(DISTINCT e.user_id) AS unique_users,
    SUM(CASE WHEN e.event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases,
    SUM(e.revenue) AS total_revenue,
    ROUND(
        SUM(CASE WHEN e.event_type = 'purchase' THEN 1 ELSE 0 END)::DECIMAL
        / NULLIF(COUNT(DISTINCT e.user_id), 0) * 100, 2
    ) AS conversion_rate_pct
FROM analytics.fact_events e
GROUP BY e.device_type, e.browser
ORDER BY total_revenue DESC;


-- ─── 6. Revenue by User Tier ───
SELECT
    u.user_tier,
    COUNT(DISTINCT u.user_id) AS user_count,
    COUNT(e.event_id) FILTER (WHERE e.event_type = 'purchase') AS purchases,
    SUM(e.revenue) AS total_revenue,
    ROUND(SUM(e.revenue) / NULLIF(COUNT(DISTINCT u.user_id), 0), 2) AS revenue_per_user
FROM analytics.dim_users u
LEFT JOIN analytics.fact_events e ON e.user_id = u.user_id
GROUP BY u.user_tier
ORDER BY total_revenue DESC;


-- ─── 7. Hourly Event Distribution ───
SELECT
    EXTRACT(HOUR FROM e.event_timestamp) AS hour_of_day,
    COUNT(*) AS total_events,
    COUNT(DISTINCT e.user_id) AS unique_users,
    SUM(e.revenue) AS hourly_revenue
FROM analytics.fact_events e
GROUP BY EXTRACT(HOUR FROM e.event_timestamp)
ORDER BY hour_of_day;


-- ─── 8. Weekend vs Weekday Performance ───
SELECT
    CASE WHEN d.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    COUNT(*) AS total_events,
    COUNT(DISTINCT e.user_id) AS unique_users,
    SUM(e.revenue) AS total_revenue,
    ROUND(AVG(e.revenue) FILTER (WHERE e.revenue > 0), 2) AS avg_purchase_value
FROM analytics.fact_events e
JOIN analytics.dim_date d ON d.date_key = e.date_key
GROUP BY d.is_weekend
ORDER BY day_type;


-- ─── 9. Product Performance with Ranking ───
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.price AS list_price,
    COUNT(e.event_id) AS times_purchased,
    SUM(e.quantity) AS units_sold,
    SUM(e.revenue) AS total_revenue,
    RANK() OVER (ORDER BY SUM(e.revenue) DESC) AS revenue_rank
FROM analytics.fact_events e
JOIN analytics.dim_products p ON p.product_id = e.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.product_id, p.product_name, p.category, p.price
ORDER BY revenue_rank;


-- ─── 10. Country-Level Revenue Summary ───
SELECT
    u.country,
    COUNT(DISTINCT u.user_id) AS users,
    COUNT(e.event_id) FILTER (WHERE e.event_type = 'purchase') AS purchases,
    SUM(e.revenue) AS total_revenue,
    ROUND(SUM(e.revenue) / NULLIF(COUNT(DISTINCT u.user_id), 0), 2) AS arpu
FROM analytics.dim_users u
LEFT JOIN analytics.fact_events e ON e.user_id = u.user_id
GROUP BY u.country
ORDER BY total_revenue DESC;
