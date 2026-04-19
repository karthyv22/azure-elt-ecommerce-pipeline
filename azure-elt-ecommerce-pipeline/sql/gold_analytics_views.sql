-- ============================================================
-- Gold Layer Analytics Views
-- Run these in Databricks SQL or Azure Synapse (serverless)
-- after Gold Delta tables are created by 02_silver_to_gold.py
-- ============================================================

-- 1. Monthly Revenue Summary
CREATE OR REPLACE VIEW gold_vw_monthly_revenue AS
SELECT
    year,
    month,
    CONCAT(year, '-', LPAD(month, 2, '0'))  AS year_month,
    COUNT(order_id)                          AS total_orders,
    COUNT(DISTINCT customer_id)              AS unique_customers,
    ROUND(SUM(net_amount), 2)               AS total_revenue,
    ROUND(AVG(net_amount), 2)               AS avg_order_value,
    SUM(total_units)                         AS total_units_sold,
    ROUND(SUM(total_discount), 2)           AS total_discount_given,
    COUNT(CASE WHEN order_status = 'Cancelled' THEN 1 END) AS cancelled_orders
FROM fact_orders
GROUP BY year, month
ORDER BY year, month;

-- 2. Customer Segment Performance
CREATE OR REPLACE VIEW gold_vw_segment_performance AS
SELECT
    c.customer_segment,
    c.age_group,
    COUNT(DISTINCT o.customer_id)                               AS unique_customers,
    COUNT(o.order_id)                                           AS total_orders,
    ROUND(SUM(o.net_amount), 2)                                 AS total_revenue,
    ROUND(AVG(o.net_amount), 2)                                 AS avg_order_value,
    ROUND(SUM(o.net_amount) / COUNT(DISTINCT o.customer_id), 2) AS revenue_per_customer
FROM fact_orders o
JOIN dim_customers c ON o.customer_id = c.customer_id
WHERE o.order_status != 'Cancelled'
GROUP BY c.customer_segment, c.age_group;

-- 3. Order Fulfilment KPIs
CREATE OR REPLACE VIEW gold_vw_fulfilment_kpis AS
SELECT
    order_status,
    COUNT(order_id)                                                         AS order_count,
    ROUND(100.0 * COUNT(order_id) / SUM(COUNT(order_id)) OVER (), 2)       AS pct_of_total,
    ROUND(AVG(days_to_ship), 1)                                             AS avg_days_to_ship,
    ROUND(SUM(net_amount), 2)                                               AS total_revenue
FROM fact_orders
GROUP BY order_status;

-- 4. Return Rate by Month
CREATE OR REPLACE VIEW gold_vw_return_rate AS
SELECT
    YEAR(o.order_date)                                                      AS year,
    MONTH(o.order_date)                                                     AS month,
    COUNT(DISTINCT o.order_id)                                              AS delivered_orders,
    COUNT(DISTINCT r.return_id)                                             AS returned_orders,
    ROUND(100.0 * COUNT(DISTINCT r.return_id) / COUNT(DISTINCT o.order_id), 2) AS return_rate_pct,
    ROUND(SUM(r.refund_amount), 2)                                          AS total_refunded
FROM fact_orders o
LEFT JOIN fact_returns r ON o.order_id = r.order_id
WHERE o.order_status = 'Delivered'
GROUP BY YEAR(o.order_date), MONTH(o.order_date)
ORDER BY year, month;

-- 5. Payment Method Analysis
CREATE OR REPLACE VIEW gold_vw_payment_analysis AS
SELECT
    payment_method,
    COUNT(order_id)                                                         AS total_orders,
    ROUND(SUM(net_amount), 2)                                               AS total_revenue,
    ROUND(AVG(net_amount), 2)                                               AS avg_order_value,
    ROUND(100.0 * COUNT(order_id) / SUM(COUNT(order_id)) OVER (), 2)       AS pct_of_orders
FROM fact_orders
WHERE order_status != 'Cancelled'
GROUP BY payment_method
ORDER BY total_orders DESC;

-- 6. Top Cities by Revenue
CREATE OR REPLACE VIEW gold_vw_city_revenue AS
SELECT
    shipping_city,
    COUNT(order_id)                AS total_orders,
    ROUND(SUM(net_amount), 2)      AS total_revenue,
    ROUND(AVG(net_amount), 2)      AS avg_order_value,
    SUM(total_units)               AS total_units_sold
FROM fact_orders
WHERE order_status != 'Cancelled'
GROUP BY shipping_city
ORDER BY total_revenue DESC;
