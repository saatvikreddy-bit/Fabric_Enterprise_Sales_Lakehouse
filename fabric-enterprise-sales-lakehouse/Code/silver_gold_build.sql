-- Enterprise Sales & Procurement: Silver + Gold build (Spark SQL, Microsoft Fabric)
-- Run in a Fabric notebook (Spark SQL) with EnterpriseLH attached as default lakehouse.

-- ======================================================================
-- 0. Session settings
-- ======================================================================
SET spark.sql.legacy.timeParserPolicy = CORRECTED;
SET spark.sql.ansi.enabled = false;

-- ======================================================================
-- S1. Silver customers: dedupe (300 ALL-CAPS copies), trim names, standardise country, parse dates
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_Silver.dbo.customers AS
WITH ranked AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY customer_id
                            ORDER BY CASE WHEN customer_name = upper(customer_name) THEN 1 ELSE 0 END, customer_name) AS rn,
         COUNT(*)     OVER (PARTITION BY customer_id) AS id_rows
  FROM EnterpriseLH.dbo.customers
)
SELECT customer_id,
       trim(regexp_replace(customer_name, '\\s+', ' '))      AS customer_name,
       segment,
       lower(trim(email))                                     AS email,
       city, state,
       CASE WHEN lower(trim(country)) IN ('us','usa','u.s.a.','u.s.','united states') THEN 'United States' WHEN lower(trim(country)) IN ('de','germany') THEN 'Germany' WHEN lower(trim(country)) IN ('in','india') THEN 'India' WHEN lower(trim(country)) IN ('uk','gb','united kingdom') THEN 'United Kingdom' ELSE initcap(trim(country)) END                                   AS country,
       region,
       coalesce(to_date(substr(CAST(signup_date AS STRING),1,10),'yyyy-MM-dd'), to_date(CAST(signup_date AS STRING),'MM/dd/yyyy'))                                     AS signup_date,
       id_rows > 1                                            AS dq_had_duplicate,
       customer_name <> trim(customer_name)                   AS dq_name_whitespace,
       email IS NULL                                          AS dq_missing_email,
       country <> CASE WHEN lower(trim(country)) IN ('us','usa','u.s.a.','u.s.','united states') THEN 'United States' WHEN lower(trim(country)) IN ('de','germany') THEN 'Germany' WHEN lower(trim(country)) IN ('in','india') THEN 'India' WHEN lower(trim(country)) IN ('uk','gb','united kingdom') THEN 'United Kingdom' ELSE initcap(trim(country)) END                        AS dq_country_fixed
FROM ranked
WHERE rn = 1;

-- ======================================================================
-- S2. Silver products: standardise category casing, flag missing cost
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_Silver.dbo.products AS
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY product_name) AS rn
  FROM EnterpriseLH.dbo.products
)
SELECT product_id,
       trim(product_name)                       AS product_name,
       initcap(trim(category))                  AS category,
       trim(sub_category)                       AS sub_category,
       CAST(unit_price AS DECIMAL(12,2))        AS unit_price,
       CAST(unit_cost  AS DECIMAL(12,2))        AS unit_cost,
       brand,
       category <> initcap(trim(category))      AS dq_category_fixed,
       unit_cost IS NULL                        AS dq_missing_cost
FROM ranked
WHERE rn = 1;

-- ======================================================================
-- S3. Silver vendors: remove the 10 exact duplicates
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_Silver.dbo.vendors AS
WITH ranked AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY vendor_id ORDER BY rating DESC) AS rn,
         COUNT(*)     OVER (PARTITION BY vendor_id) AS id_rows
  FROM EnterpriseLH.dbo.vendors
)
SELECT vendor_id,
       trim(vendor_name)              AS vendor_name,
       CASE WHEN lower(trim(country)) IN ('us','usa','u.s.a.','u.s.','united states') THEN 'United States' WHEN lower(trim(country)) IN ('de','germany') THEN 'Germany' WHEN lower(trim(country)) IN ('in','india') THEN 'India' WHEN lower(trim(country)) IN ('uk','gb','united kingdom') THEN 'United Kingdom' ELSE initcap(trim(country)) END           AS country,
       payment_terms,
       CAST(rating AS DOUBLE)         AS rating,
       id_rows > 1                    AS dq_had_duplicate
FROM ranked
WHERE rn = 1;

-- ======================================================================
-- S4. Silver orders: parse mixed dates, fill region, flag ship-before-order and orphan customers
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_Silver.dbo.orders AS
WITH o AS (
  SELECT r.*,
         coalesce(to_date(substr(CAST(r.order_date AS STRING),1,10),'yyyy-MM-dd'), to_date(CAST(r.order_date AS STRING),'MM/dd/yyyy')) AS order_dt,
         coalesce(to_date(substr(CAST(r.ship_date AS STRING),1,10),'yyyy-MM-dd'), to_date(CAST(r.ship_date AS STRING),'MM/dd/yyyy'))  AS ship_dt
  FROM EnterpriseLH.dbo.orders r
)
SELECT o.order_id,
       o.customer_id,
       o.order_dt                                                   AS order_date,
       o.ship_dt                                                    AS ship_date,
       o.ship_mode, o.order_priority, o.order_status,
       coalesce(o.region, 'Unknown')                                AS region,
       o.market,
       CASE WHEN o.ship_dt >= o.order_dt THEN datediff(o.ship_dt, o.order_dt) END AS lead_time_days,
       CAST(o.order_date AS STRING) RLIKE '^[0-9]{2}/'            AS dq_date_reformatted,
       o.ship_dt IS NULL                                            AS dq_missing_ship_date,
       o.ship_dt < o.order_dt                                       AS dq_ship_before_order,
       o.region IS NULL                                             AS dq_missing_region,
       c.customer_id IS NULL                                        AS dq_orphan_customer
FROM o
LEFT JOIN EnterpriseLH_Silver.dbo.customers c ON o.customer_id = c.customer_id;

-- ======================================================================
-- S5. Silver order_lines: flag returns, discount outliers, sales mismatches, orphan products; fill null profit
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_Silver.dbo.order_lines AS
WITH l AS (
  SELECT CAST(order_line_id AS BIGINT)      AS order_line_id,
         order_id, product_id,
         CAST(quantity      AS INT)           AS quantity,
         CAST(unit_price    AS DECIMAL(12,2)) AS unit_price,
         CAST(discount      AS DOUBLE)        AS discount,
         CAST(sales         AS DECIMAL(14,2)) AS sales,
         CAST(profit        AS DECIMAL(14,2)) AS profit,
         CAST(shipping_cost AS DECIMAL(12,2)) AS shipping_cost
  FROM EnterpriseLH.dbo.order_lines
)
SELECT l.order_line_id, l.order_id, l.product_id,
       l.quantity, l.unit_price, l.discount, l.sales,
       coalesce(l.profit, CAST(l.sales - l.quantity * p.unit_cost AS DECIMAL(14,2))) AS profit,
       l.shipping_cost,
       CAST(round(l.quantity * l.unit_price * (1 - l.discount), 2) AS DECIMAL(14,2)) AS expected_sales,
       l.quantity < 0                                                 AS is_return,
       (l.discount < 0 OR l.discount > 1)                             AS dq_discount_outlier,
       abs(l.sales - round(l.quantity * l.unit_price * (1 - l.discount), 2)) > 0.05 AS dq_sales_mismatch,
       l.profit IS NULL                                               AS dq_profit_estimated,
       p.product_id IS NULL                                           AS dq_orphan_product,
       o.order_id IS NULL                                             AS dq_orphan_order
FROM l
LEFT JOIN EnterpriseLH_Silver.dbo.products p ON l.product_id = p.product_id
LEFT JOIN EnterpriseLH_Silver.dbo.orders   o ON l.order_id   = o.order_id;

-- ======================================================================
-- S6. Silver purchase_orders: delivery metrics, orphan vendors/products
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_Silver.dbo.purchase_orders AS
WITH x AS (
  SELECT po_id, vendor_id, product_id,
         coalesce(to_date(substr(CAST(po_date AS STRING),1,10),'yyyy-MM-dd'), to_date(CAST(po_date AS STRING),'MM/dd/yyyy'))                      AS po_date,
         CAST(quantity  AS INT)              AS quantity,
         CAST(unit_cost AS DECIMAL(12,2))    AS unit_cost,
         po_status,
         coalesce(to_date(substr(CAST(expected_delivery AS STRING),1,10),'yyyy-MM-dd'), to_date(CAST(expected_delivery AS STRING),'MM/dd/yyyy'))            AS expected_delivery,
         coalesce(to_date(substr(CAST(actual_delivery AS STRING),1,10),'yyyy-MM-dd'), to_date(CAST(actual_delivery AS STRING),'MM/dd/yyyy'))              AS actual_delivery
  FROM EnterpriseLH.dbo.purchase_orders
)
SELECT x.*,
       CAST(x.quantity * x.unit_cost AS DECIMAL(16,2))                  AS po_value,
       datediff(x.actual_delivery, x.expected_delivery)                AS delivery_delay_days,
       x.actual_delivery IS NULL                                        AS is_open,
       CASE WHEN x.actual_delivery IS NOT NULL
            THEN x.actual_delivery <= x.expected_delivery END           AS is_on_time,
       v.vendor_id IS NULL                                              AS dq_orphan_vendor,
       p.product_id IS NULL                                             AS dq_orphan_product
FROM x
LEFT JOIN EnterpriseLH_Silver.dbo.vendors  v ON x.vendor_id  = v.vendor_id
LEFT JOIN EnterpriseLH_Silver.dbo.products p ON x.product_id = p.product_id;

-- ======================================================================
-- S7. Data-quality summary (feeds the DQ report page)
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_Silver.dbo.dq_summary AS
SELECT 'customers' AS table_name, 'Duplicate customer rows removed' AS check_name,
       (SELECT COUNT(*) FROM EnterpriseLH.dbo.customers) - (SELECT COUNT(*) FROM EnterpriseLH_Silver.dbo.customers) AS issue_count
UNION ALL SELECT 'customers','Names with extra whitespace',   COUNT_IF(dq_name_whitespace) FROM EnterpriseLH_Silver.dbo.customers
UNION ALL SELECT 'customers','Missing email',                  COUNT_IF(dq_missing_email)   FROM EnterpriseLH_Silver.dbo.customers
UNION ALL SELECT 'customers','Country values standardised',    COUNT_IF(dq_country_fixed)   FROM EnterpriseLH_Silver.dbo.customers
UNION ALL SELECT 'products', 'Category casing fixed',          COUNT_IF(dq_category_fixed)  FROM EnterpriseLH_Silver.dbo.products
UNION ALL SELECT 'products', 'Missing unit cost',              COUNT_IF(dq_missing_cost)    FROM EnterpriseLH_Silver.dbo.products
UNION ALL SELECT 'vendors',  'Duplicate vendor rows removed',
       (SELECT COUNT(*) FROM EnterpriseLH.dbo.vendors) - (SELECT COUNT(*) FROM EnterpriseLH_Silver.dbo.vendors)
UNION ALL SELECT 'orders',   'Order dates reformatted (MM/DD/YYYY)', COUNT_IF(dq_date_reformatted)  FROM EnterpriseLH_Silver.dbo.orders
UNION ALL SELECT 'orders',   'Missing ship date',              COUNT_IF(dq_missing_ship_date)  FROM EnterpriseLH_Silver.dbo.orders
UNION ALL SELECT 'orders',   'Ship date before order date',    COUNT_IF(dq_ship_before_order)  FROM EnterpriseLH_Silver.dbo.orders
UNION ALL SELECT 'orders',   'Missing region',                 COUNT_IF(dq_missing_region)     FROM EnterpriseLH_Silver.dbo.orders
UNION ALL SELECT 'orders',   'Orphan customer_id',             COUNT_IF(dq_orphan_customer)    FROM EnterpriseLH_Silver.dbo.orders
UNION ALL SELECT 'order_lines','Negative quantity (returns)',  COUNT_IF(is_return)             FROM EnterpriseLH_Silver.dbo.order_lines
UNION ALL SELECT 'order_lines','Discount outliers (<0 or >1)', COUNT_IF(dq_discount_outlier)   FROM EnterpriseLH_Silver.dbo.order_lines
UNION ALL SELECT 'order_lines','Sales != qty x price x (1-disc)', COUNT_IF(dq_sales_mismatch)  FROM EnterpriseLH_Silver.dbo.order_lines
UNION ALL SELECT 'order_lines','Null profit (estimated)',      COUNT_IF(dq_profit_estimated)   FROM EnterpriseLH_Silver.dbo.order_lines
UNION ALL SELECT 'order_lines','Orphan product_id',            COUNT_IF(dq_orphan_product)     FROM EnterpriseLH_Silver.dbo.order_lines
UNION ALL SELECT 'purchase_orders','Orphan vendor_id',         COUNT_IF(dq_orphan_vendor)      FROM EnterpriseLH_Silver.dbo.purchase_orders
UNION ALL SELECT 'purchase_orders','Orphan product_id',        COUNT_IF(dq_orphan_product)     FROM EnterpriseLH_Silver.dbo.purchase_orders
UNION ALL SELECT 'purchase_orders','Open POs (no delivery yet)', COUNT_IF(is_open)             FROM EnterpriseLH_Silver.dbo.purchase_orders;

-- ======================================================================
-- S8. Check: data-quality summary
-- ======================================================================
SELECT * FROM EnterpriseLH_Silver.dbo.dq_summary ORDER BY table_name, check_name;

-- ======================================================================
-- G1. dim_date (shared by both facts; contiguous so it can be marked as a date table)
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_GOLD.dbo.dim_date AS
WITH bounds AS (
  SELECT least(MIN(order_date), (SELECT MIN(po_date) FROM EnterpriseLH_Silver.dbo.purchase_orders)) AS d0,
         greatest(MAX(coalesce(ship_date, order_date)),
                  (SELECT MAX(greatest(po_date, expected_delivery, coalesce(actual_delivery, po_date)))
                   FROM EnterpriseLH_Silver.dbo.purchase_orders)) AS d1
  FROM EnterpriseLH_Silver.dbo.orders
),
days AS (SELECT explode(sequence(d0, d1, INTERVAL 1 DAY)) AS dt FROM bounds)
SELECT CAST(date_format(dt,'yyyyMMdd') AS INT)  AS date_key,
       dt                                       AS date,
       year(dt)                                 AS year,
       quarter(dt)                              AS quarter,
       concat('Q', quarter(dt))                 AS quarter_name,
       month(dt)                                AS month,
       date_format(dt,'MMM')                    AS month_name,
       date_format(dt,'yyyy-MM')                AS year_month,
       dayofweek(dt)                            AS day_of_week,
       date_format(dt,'EEE')                    AS day_name,
       dayofweek(dt) IN (1,7)                   AS is_weekend
FROM days;

-- ======================================================================
-- G2. dim_customer (surrogate key; -1 = unknown member for orphan orders)
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_GOLD.dbo.dim_customer AS
SELECT CAST(ROW_NUMBER() OVER (ORDER BY customer_id) AS INT) AS customer_sk,
       customer_id, customer_name, segment, email, city, state, country, region, signup_date
FROM EnterpriseLH_Silver.dbo.customers
UNION ALL
SELECT -1, 'UNKNOWN', 'Unknown customer', 'Unknown', NULL, NULL, NULL, 'Unknown', 'Unknown', NULL;

-- ======================================================================
-- G3. dim_product (conformed: shared by fact_sales and fact_purchase)
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_GOLD.dbo.dim_product AS
SELECT CAST(ROW_NUMBER() OVER (ORDER BY product_id) AS INT) AS product_sk,
       product_id, product_name, category, sub_category, brand, unit_price, unit_cost
FROM EnterpriseLH_Silver.dbo.products
UNION ALL
SELECT -1, 'UNKNOWN', 'Unknown product', 'Unknown', 'Unknown', 'Unknown', NULL, NULL;

-- ======================================================================
-- G4. dim_vendor
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_GOLD.dbo.dim_vendor AS
SELECT CAST(ROW_NUMBER() OVER (ORDER BY vendor_id) AS INT) AS vendor_sk,
       vendor_id, vendor_name, country, payment_terms, rating
FROM EnterpriseLH_Silver.dbo.vendors
UNION ALL
SELECT -1, 'UNKNOWN', 'Unknown vendor', 'Unknown', 'Unknown', NULL;

-- ======================================================================
-- G5. fact_sales (grain: one order line)
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_GOLD.dbo.fact_sales AS
SELECT l.order_line_id,
       l.order_id,
       coalesce(CAST(date_format(o.order_date,'yyyyMMdd') AS INT), -1) AS order_date_key,
       coalesce(CAST(date_format(o.ship_date ,'yyyyMMdd') AS INT), -1) AS ship_date_key,
       coalesce(dc.customer_sk, -1)                                     AS customer_sk,
       coalesce(dp.product_sk , -1)                                     AS product_sk,
       coalesce(o.order_status, 'Unknown')                              AS order_status,
       coalesce(o.ship_mode, 'Unknown')                                 AS ship_mode,
       coalesce(o.order_priority, 'Unknown')                            AS order_priority,
       coalesce(o.region, 'Unknown')                                    AS region,
       coalesce(o.market, 'Unknown')                                    AS market,
       l.quantity, l.unit_price, l.discount, l.sales, l.profit, l.shipping_cost,
       o.lead_time_days,
       l.is_return, l.dq_discount_outlier, l.dq_sales_mismatch, l.dq_profit_estimated,
       (l.dq_orphan_product OR coalesce(o.dq_orphan_customer, true))    AS dq_orphan_key
FROM EnterpriseLH_Silver.dbo.order_lines l
LEFT JOIN EnterpriseLH_Silver.dbo.orders       o  ON l.order_id    = o.order_id
LEFT JOIN EnterpriseLH_GOLD.dbo.dim_customer dc ON o.customer_id = dc.customer_id
LEFT JOIN EnterpriseLH_GOLD.dbo.dim_product  dp ON l.product_id  = dp.product_id;

-- ======================================================================
-- G6. fact_purchase (grain: one purchase order) - second fact sharing dim_product = galaxy schema
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_GOLD.dbo.fact_purchase AS
SELECT po.po_id,
       coalesce(CAST(date_format(po.po_date,'yyyyMMdd') AS INT), -1)           AS po_date_key,
       coalesce(CAST(date_format(po.expected_delivery,'yyyyMMdd') AS INT), -1) AS expected_date_key,
       coalesce(CAST(date_format(po.actual_delivery,'yyyyMMdd') AS INT), -1)   AS actual_date_key,
       coalesce(dv.vendor_sk , -1)                                              AS vendor_sk,
       coalesce(dp.product_sk, -1)                                              AS product_sk,
       po.po_status, po.quantity, po.unit_cost, po.po_value,
       po.delivery_delay_days, po.is_open, po.is_on_time,
       (po.dq_orphan_vendor OR po.dq_orphan_product)                           AS dq_orphan_key
FROM EnterpriseLH_Silver.dbo.purchase_orders po
LEFT JOIN EnterpriseLH_GOLD.dbo.dim_vendor  dv ON po.vendor_id  = dv.vendor_id
LEFT JOIN EnterpriseLH_GOLD.dbo.dim_product dp ON po.product_id = dp.product_id;

-- ======================================================================
-- G7. Reconciliation: gold must tie back to raw
-- ======================================================================
CREATE OR REPLACE TABLE EnterpriseLH_GOLD.dbo.reconciliation AS
WITH r AS (
  SELECT 'order_lines rows'   AS check_name, CAST((SELECT COUNT(*) FROM EnterpriseLH.dbo.order_lines) AS DECIMAL(18,2)) AS raw_value,
         CAST((SELECT COUNT(*) FROM EnterpriseLH_GOLD.dbo.fact_sales) AS DECIMAL(18,2)) AS gold_value
  UNION ALL
  SELECT 'order_lines total sales',
         CAST((SELECT SUM(CAST(sales AS DECIMAL(14,2))) FROM EnterpriseLH.dbo.order_lines) AS DECIMAL(18,2)),
         CAST((SELECT SUM(sales) FROM EnterpriseLH_GOLD.dbo.fact_sales) AS DECIMAL(18,2))
  UNION ALL
  SELECT 'order_lines total quantity',
         CAST((SELECT SUM(CAST(quantity AS INT)) FROM EnterpriseLH.dbo.order_lines) AS DECIMAL(18,2)),
         CAST((SELECT SUM(quantity) FROM EnterpriseLH_GOLD.dbo.fact_sales) AS DECIMAL(18,2))
  UNION ALL
  SELECT 'purchase_orders rows',
         CAST((SELECT COUNT(*) FROM EnterpriseLH.dbo.purchase_orders) AS DECIMAL(18,2)),
         CAST((SELECT COUNT(*) FROM EnterpriseLH_GOLD.dbo.fact_purchase) AS DECIMAL(18,2))
  UNION ALL
  SELECT 'purchase_orders total value',
         CAST((SELECT SUM(CAST(quantity AS INT) * CAST(unit_cost AS DECIMAL(12,2))) FROM EnterpriseLH.dbo.purchase_orders) AS DECIMAL(18,2)),
         CAST((SELECT SUM(po_value) FROM EnterpriseLH_GOLD.dbo.fact_purchase) AS DECIMAL(18,2))
  UNION ALL
  SELECT 'distinct customers (raw ids) vs dim rows excl. unknown',
         CAST((SELECT COUNT(DISTINCT customer_id) FROM EnterpriseLH.dbo.customers) AS DECIMAL(18,2)),
         CAST((SELECT COUNT(*) FROM EnterpriseLH_GOLD.dbo.dim_customer WHERE customer_sk > 0) AS DECIMAL(18,2))
)
SELECT check_name, raw_value, gold_value,
       CASE WHEN raw_value = gold_value THEN 'PASS' ELSE 'FAIL' END AS status
FROM r;

-- ======================================================================
-- G8. Check: reconciliation (every row should say PASS)
-- ======================================================================
SELECT * FROM EnterpriseLH_GOLD.dbo.reconciliation;

