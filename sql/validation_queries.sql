
-- AWS Serverless Ecommerce ETL Pipeline
-- Data Quality and Validation Queries

-- 1. Validate total processed orders
-- Expected: 10

SELECT COUNT(*) AS total_orders
FROM ecommerce_db.processed_orders;


-- 2. Validate total order value
-- Expected: 9600

SELECT SUM(order_amount) AS total_order_value
FROM ecommerce_db.processed_orders;


-- 3. Validate completed sales revenue
-- Expected: 8050

SELECT SUM(order_amount) AS total_revenue
FROM ecommerce_db.processed_orders
WHERE status = 'COMPLETED';


-- 4. Validate order status distribution

SELECT
    status,
    COUNT(*) AS total_orders,
    SUM(order_amount) AS total_revenue
FROM ecommerce_db.processed_orders
GROUP BY status;


-- 5. Validate curated sales tables
-- Expected: 8050 for each table

SELECT 'category_sales' AS table_name,
       SUM(total_revenue) AS revenue
FROM ecommerce_db.category_sales

UNION ALL

SELECT 'city_sales', SUM(total_revenue)
FROM ecommerce_db.city_sales

UNION ALL

SELECT 'product_sales', SUM(total_revenue)
FROM ecommerce_db.product_sales

UNION ALL

SELECT 'daily_sales', SUM(total_revenue)
FROM ecommerce_db.daily_sales;


-- 6. Validate customer spending
-- Expected: 6 customers, 8 orders, 8050 revenue

SELECT
    COUNT(*) AS active_customers,
    SUM(total_orders) AS completed_orders,
    SUM(total_spending) AS total_revenue
FROM ecommerce_db.customer_spending;
