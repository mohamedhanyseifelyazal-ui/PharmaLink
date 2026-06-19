-- ═══════════════════════════════════════════════════════════════
-- PHARMACY_DW VIEWS — Compatibility layer
-- Maps the names used in all_analytics.sql (pharmacy_dw.*) to the
-- tables that actually exist in postgresql.public.*
--
-- Run this ONCE in Postgres (psql or any SQL client connected to
-- the 'postgresql' database). After this, all_analytics.sql will
-- run unchanged against pharmacy_dw.* and can be used directly in
-- Superset.
--
-- NOTE: column names below are taken from how columns are USED in
-- all_analytics.sql. If a real column name differs slightly,
-- Postgres will throw "column ... does not exist" with the exact
-- name — fix that one line and re-run.
-- ═══════════════════════════════════════════════════════════════

CREATE SCHEMA IF NOT EXISTS pharmacy_dw;

-- ─────────────────────────────────────────────────────────────
-- DIM_PHARMACY
-- بيانات الصيدلية مش في جدول منفصل، فبنستخرجها من sales
-- (pharm_id / pharm_name)
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW pharmacy_dw.dim_pharmacy AS
SELECT DISTINCT
    pharm_id   AS pharmacy_key,
    pharm_id   AS pharm_id,
    pharm_name AS pharm_name
FROM postgresql.public.sales
WHERE pharm_id IS NOT NULL;

-- ─────────────────────────────────────────────────────────────
-- DIM_MEDICATION
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW pharmacy_dw.dim_medication AS
SELECT
    medication_id   AS medication_key,
    medication_id   AS medication_id,
    medication_name,
    medication_type,
    category
FROM postgresql.public.t_medication;

-- ─────────────────────────────────────────────────────────────
-- DIM_WAREHOUSE
-- لا يوجد جدول مخازن منفصل — مستخرج من المخزون
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW pharmacy_dw.dim_warehouse AS
SELECT DISTINCT
    warehouse_id   AS warehouse_key,
    warehouse_id   AS warehouse_id,
    warehouse_code
FROM postgresql.public.t_pharm_inventory
WHERE warehouse_id IS NOT NULL;

-- ─────────────────────────────────────────────────────────────
-- DIM_ORDER
-- مطلوب فقط في تحليل واحد (status = 'COMPLETED')
-- مفيش جدول orders هنا — لو ده غير موجود فعلياً عند حضرتك،
-- استبدل المصدر بالجدول الصحيح أو علّق على هذا الـ view
-- وعلى الكويري اللي بيستخدمه (تحليل المبيعات #10).
-- ─────────────────────────────────────────────────────────────
-- CREATE OR REPLACE VIEW pharmacy_dw.dim_order AS
-- SELECT
--     order_id AS order_key,
--     order_id,
--     order_date,
--     status
-- FROM postgresql.public.orders;

-- ─────────────────────────────────────────────────────────────
-- DIM_DATE
-- مولّد ديناميكياً من تاريخ المبيعات + المخزون + التبادل
-- يغطي آخر 3 سنين وأي تواريخ مستقبلية محتاجها التحليل
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW pharmacy_dw.dim_date AS
SELECT
    d::date                              AS date_key,
    d::date                              AS full_date,
    EXTRACT(DAY   FROM d)::int           AS day,
    EXTRACT(MONTH FROM d)::int           AS month,
    TO_CHAR(d, 'Month')                  AS month_name,
    EXTRACT(QUARTER FROM d)::int         AS quarter,
    EXTRACT(YEAR  FROM d)::int           AS year,
    EXTRACT(WEEK  FROM d)::int           AS week_number
FROM generate_series(
    (CURRENT_DATE - INTERVAL '3 years')::date,
    (CURRENT_DATE + INTERVAL '1 year')::date,
    INTERVAL '1 day'
) AS d;

-- ─────────────────────────────────────────────────────────────
-- FACT_SALES
-- مصدر: postgresql.public.sales
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW pharmacy_dw.fact_sales AS
SELECT
    sale_id                       AS sales_key,
    date_out::date                AS date_key,
    order_id                      AS order_key,
    client_id                     AS client_key,
    pharm_id                      AS pharmacy_key,
    pharm_name,
    warehouse_id                  AS warehouse_key,
    medication_id                 AS medication_key,
    medication_name,
    sale_id,
    order_id,
    inventory_id,
    quantity_ordered,
    price_per_unit,
    total_sales,
    date_out,
    date_out::date                AS partition_date
FROM postgresql.public.sales;

-- ─────────────────────────────────────────────────────────────
-- FACT_INVENTORY
-- مصدر: postgresql.public.t_pharm_inventory
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW pharmacy_dw.fact_inventory AS
SELECT
    inventory_id                  AS inventory_fact_key,
    date_in::date                 AS date_key,
    pharm_id                       AS pharmacy_key,
    warehouse_id                   AS warehouse_key,
    medication_id                  AS medication_key,
    category,
    inventory_id,
    quantity,
    warehouse_price,
    price_sell,
    movement_type,
    availability,
    (date_expiry::date - CURRENT_DATE) AS days_until_expiry,
    warehouse_code                 AS stock_source,
    date_in::date                  AS partition_date
FROM postgresql.public.t_pharm_inventory;

-- ─────────────────────────────────────────────────────────────
-- FACT_EXCHANGE
-- مصدر: postgresql.public.t_exchange_pharm
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW pharmacy_dw.fact_exchange AS
SELECT
    request_id                     AS exchange_fact_key,
    request_date::date             AS date_key,
    from_pharm_id                  AS from_pharmacy_key,
    from_pharm_name,
    to_pharm_id                    AS to_pharmacy_key,
    to_pharm_name,
    warehouse_id                   AS warehouse_key,
    medication_id                  AS medication_key,
    medication_name,
    request_id,
    inventory_id,
    quantity_requested,
    price_sell,
    discount_percent,
    price_after_discount,
    (quantity_requested * price_after_discount) AS total_exchange_amount,
    status,
    request_date::date             AS partition_date,
    request_date
FROM postgresql.public.t_exchange_pharm;
