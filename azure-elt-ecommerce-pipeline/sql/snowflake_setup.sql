-- ================================================================
-- SNOWFLAKE SETUP — PROJECT 1
-- Azure ELT Pipeline: ADF + Databricks + Snowflake
--
-- Run this ENTIRE script in Snowflake Worksheet ONCE
-- before running any ADF pipeline or Databricks notebooks.
--
-- What this script creates:
--   AZURE_ELT_DB database
--   GOLD schema        → 5 final dim/fact tables
--   CDC_STAGING schema → 2 staging tables for CDC merge
--   AUDIT schema       → pipeline run log + watermark table
--   METADATA schema    → table list driving the dynamic ADF pipeline
-- ================================================================

-- ── Step 1: Compute warehouse ─────────────────────────────────
CREATE WAREHOUSE IF NOT EXISTS AZURE_PIPELINE_WH
    WITH WAREHOUSE_SIZE  = 'X-SMALL'
         AUTO_SUSPEND    = 60
         AUTO_RESUME     = TRUE
    COMMENT = 'Warehouse for ADF + Databricks ELT pipeline';

-- ── Step 2: Database ─────────────────────────────────────────
CREATE DATABASE IF NOT EXISTS AZURE_ELT_DB
    COMMENT = 'Destination for Azure ELT pipeline — Gold Delta tables via Databricks';

USE DATABASE AZURE_ELT_DB;

-- ── Step 3: Schemas ───────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS GOLD;       -- final dim/fact tables
CREATE SCHEMA IF NOT EXISTS CDC_STAGING;-- landing zone before MERGE
CREATE SCHEMA IF NOT EXISTS AUDIT;      -- pipeline run log + watermark
CREATE SCHEMA IF NOT EXISTS METADATA;   -- drives dynamic ADF ForEach


-- ================================================================
-- GOLD SCHEMA — Final dimensional model
-- ================================================================
USE SCHEMA GOLD;

CREATE TABLE IF NOT EXISTS DIM_CUSTOMERS (
    customer_id         VARCHAR(20)   NOT NULL,
    full_name           VARCHAR(200),
    email               VARCHAR(200),
    city                VARCHAR(100),
    state               VARCHAR(100),
    country             VARCHAR(100),
    customer_segment    VARCHAR(20),
    registration_date   DATE,
    age                 NUMBER(3,0),
    age_group           VARCHAR(10),
    _updated_at         TIMESTAMP_NTZ,
    _cdc_operation      VARCHAR(10)   DEFAULT 'INSERT',
    _cdc_loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (customer_id)
);

CREATE TABLE IF NOT EXISTS DIM_PRODUCTS (
    product_id          VARCHAR(20)   NOT NULL,
    product_name        VARCHAR(500),
    category            VARCHAR(100),
    sub_category        VARCHAR(100),
    brand               VARCHAR(100),
    unit_price          NUMBER(12,2),
    cost_price          NUMBER(12,2),
    margin_pct          NUMBER(6,2),
    price_tier          VARCHAR(20),
    _updated_at         TIMESTAMP_NTZ,
    _cdc_operation      VARCHAR(10)   DEFAULT 'INSERT',
    _cdc_loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (product_id)
);

CREATE TABLE IF NOT EXISTS DIM_DATE (
    date_id             NUMBER(8,0)   NOT NULL,
    full_date           VARCHAR(10),
    year                NUMBER(4,0),
    quarter             NUMBER(1,0),
    month               NUMBER(2,0),
    month_name          VARCHAR(20),
    week_of_year        NUMBER(2,0),
    day_of_month        NUMBER(2,0),
    day_of_week         NUMBER(1,0),
    day_name            VARCHAR(20),
    is_weekend          BOOLEAN,
    is_month_start      BOOLEAN,
    is_month_end        BOOLEAN,
    PRIMARY KEY (date_id)
);

CREATE TABLE IF NOT EXISTS FACT_ORDERS (
    order_id            VARCHAR(20)   NOT NULL,
    customer_id         VARCHAR(20),
    order_date          DATE,
    year                NUMBER(4,0),
    month               NUMBER(2,0),
    quarter             NUMBER(1,0),
    order_status        VARCHAR(20),
    payment_method      VARCHAR(30),
    shipping_city       VARCHAR(100),
    days_to_ship        NUMBER(3,0),
    net_amount          NUMBER(14,2),
    gross_amount        NUMBER(14,2),
    total_discount      NUMBER(14,2),
    total_items         NUMBER(5,0),
    total_units         NUMBER(5,0),
    avg_discount_pct    NUMBER(6,2),
    _updated_at         TIMESTAMP_NTZ,
    _cdc_operation      VARCHAR(10)   DEFAULT 'INSERT',
    _cdc_loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (order_id)
);

CREATE TABLE IF NOT EXISTS FACT_RETURNS (
    return_id           VARCHAR(20)   NOT NULL,
    order_id            VARCHAR(20),
    customer_id         VARCHAR(20),
    return_date         DATE,
    return_reason       VARCHAR(100),
    refund_amount       NUMBER(14,2),
    return_status       VARCHAR(20),
    _updated_at         TIMESTAMP_NTZ,
    _cdc_operation      VARCHAR(10)   DEFAULT 'INSERT',
    _cdc_loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (return_id)
);


-- ================================================================
-- CDC_STAGING SCHEMA — Temporary landing for change records
-- ADF copies CDC files here → Databricks MERGE pushes to GOLD
-- ================================================================
USE SCHEMA CDC_STAGING;

CREATE TABLE IF NOT EXISTS STG_CUSTOMERS_CDC (
    customer_id         VARCHAR(20),
    full_name           VARCHAR(200),
    email               VARCHAR(200),
    city                VARCHAR(100),
    state               VARCHAR(100),
    country             VARCHAR(100),
    customer_segment    VARCHAR(20),
    registration_date   DATE,
    age                 NUMBER(3,0),
    age_group           VARCHAR(10),
    _updated_at         TIMESTAMP_NTZ,
    _operation          VARCHAR(10),   -- 'INSERT', 'UPDATE', 'DELETE'
    _source_timestamp   TIMESTAMP_NTZ,
    _batch_id           VARCHAR(50)
);

CREATE TABLE IF NOT EXISTS STG_ORDERS_CDC (
    order_id            VARCHAR(20),
    customer_id         VARCHAR(20),
    order_date          DATE,
    year                NUMBER(4,0),
    month               NUMBER(2,0),
    quarter             NUMBER(1,0),
    order_status        VARCHAR(20),
    payment_method      VARCHAR(30),
    shipping_city       VARCHAR(100),
    days_to_ship        NUMBER(3,0),
    net_amount          NUMBER(14,2),
    gross_amount        NUMBER(14,2),
    total_discount      NUMBER(14,2),
    total_items         NUMBER(5,0),
    total_units         NUMBER(5,0),
    avg_discount_pct    NUMBER(6,2),
    _updated_at         TIMESTAMP_NTZ,
    _operation          VARCHAR(10),
    _source_timestamp   TIMESTAMP_NTZ,
    _batch_id           VARCHAR(50)
);


-- ================================================================
-- AUDIT SCHEMA
-- PIPELINE_RUN_LOG  → records every pipeline execution
-- WATERMARK_TABLE   → tracks last successfully loaded timestamp
--                     per table — drives incremental copy in ADF
-- ================================================================
USE SCHEMA AUDIT;

CREATE TABLE IF NOT EXISTS PIPELINE_RUN_LOG (
    run_id              VARCHAR(100)  NOT NULL,
    pipeline_name       VARCHAR(200),
    stage               VARCHAR(100),  -- 'INITIAL_LOAD', 'INCREMENTAL', 'CDC_MERGE'
    table_name          VARCHAR(100),
    rows_read           NUMBER(10,0)  DEFAULT 0,
    rows_inserted       NUMBER(10,0)  DEFAULT 0,
    rows_updated        NUMBER(10,0)  DEFAULT 0,
    rows_deleted        NUMBER(10,0)  DEFAULT 0,
    load_type           VARCHAR(20),   -- 'FULL' or 'INCREMENTAL'
    watermark_used      TIMESTAMP_NTZ, -- watermark value used for this run
    status              VARCHAR(20),   -- 'RUNNING', 'SUCCESS', 'FAILED'
    started_at          TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP(),
    completed_at        TIMESTAMP_NTZ,
    error_message       VARCHAR(2000)
);

-- ── WATERMARK TABLE ─────────────────────────────────────────────
-- This is the KEY table that makes incremental loading work.
--
-- How it works:
--   Before ADF copies a table, it does a LOOKUP on this table
--   to find the last_loaded_at timestamp for that table.
--   The Copy Activity then uses this as a filter:
--     WHERE updated_at > last_loaded_at
--   After a successful copy, ADF updates this row with
--   the current timestamp.
--
-- This means on Day 1: copies everything (watermark = 1970-01-01)
-- On Day 2: copies only rows updated after Day 1's run timestamp
-- On Day 3: copies only rows updated after Day 2's run timestamp
-- ────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS WATERMARK_TABLE (
    table_name          VARCHAR(100)  NOT NULL,
    last_loaded_at      TIMESTAMP_NTZ NOT NULL,
    load_type           VARCHAR(20)   DEFAULT 'FULL',   -- 'FULL' or 'INCREMENTAL'
    updated_by          VARCHAR(100)  DEFAULT 'ADF_PIPELINE',
    PRIMARY KEY (table_name)
);

-- ── Seed watermark with epoch date ──────────────────────────────
-- Using 1900-01-01 ensures the FIRST run copies ALL rows
-- (every row has updated_at > 1900-01-01)
-- After the first successful run, ADF updates these to current time
INSERT INTO AUDIT.WATERMARK_TABLE (table_name, last_loaded_at, load_type)
SELECT * FROM VALUES
    ('customers',   '1900-01-01 00:00:00'::TIMESTAMP_NTZ, 'FULL'),
    ('products',    '1900-01-01 00:00:00'::TIMESTAMP_NTZ, 'FULL'),
    ('orders',      '1900-01-01 00:00:00'::TIMESTAMP_NTZ, 'FULL'),
    ('order_items', '1900-01-01 00:00:00'::TIMESTAMP_NTZ, 'FULL'),
    ('returns',     '1900-01-01 00:00:00'::TIMESTAMP_NTZ, 'FULL')
WHERE NOT EXISTS (
    SELECT 1 FROM AUDIT.WATERMARK_TABLE WHERE table_name = 'customers'
);


-- ================================================================
-- METADATA SCHEMA — Table list for dynamic ADF ForEach pipeline
-- ================================================================
USE SCHEMA METADATA;

-- ── PIPELINE_TABLES ─────────────────────────────────────────────
-- This table is what makes the ADF pipeline DYNAMIC.
-- The ForEach activity reads ALL rows from this table.
-- For each row it runs one Copy Activity using the values here.
--
-- Adding a new source table = just INSERT a new row here.
-- NO changes needed to the ADF pipeline structure.
-- ────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS PIPELINE_TABLES (
    table_name          VARCHAR(100)  NOT NULL, -- source folder name in ADLS raw/
    source_folder       VARCHAR(200)  NOT NULL, -- ADLS raw/ subfolder path
    sink_folder         VARCHAR(200)  NOT NULL, -- ADLS landing/ subfolder path
    watermark_column    VARCHAR(100),           -- column used for incremental filter
    is_active           BOOLEAN       DEFAULT TRUE,  -- FALSE = skip this table
    load_order          NUMBER(3,0)   DEFAULT 1,     -- lower = processed first
    PRIMARY KEY (table_name)
);

-- Seed with our 5 tables
INSERT INTO METADATA.PIPELINE_TABLES
    (table_name, source_folder, sink_folder, watermark_column, is_active, load_order)
SELECT * FROM VALUES
    ('customers',   'customers',   'customers',   'registration_date', TRUE, 1),
    ('products',    'products',    'products',    'unit_price',        TRUE, 2),
    ('orders',      'orders',      'orders',      'order_date',        TRUE, 3),
    ('order_items', 'order_items', 'order_items', 'order_item_id',     TRUE, 4),
    ('returns',     'returns',     'returns',     'return_date',       TRUE, 5)
WHERE NOT EXISTS (
    SELECT 1 FROM METADATA.PIPELINE_TABLES WHERE table_name = 'customers'
);


-- ================================================================
-- VERIFY — Run section by section after script completes
-- ================================================================

-- Check all schemas exist
SHOW SCHEMAS IN DATABASE AZURE_ELT_DB;
-- Expected: GOLD, CDC_STAGING, AUDIT, METADATA

-- Check GOLD tables
SHOW TABLES IN SCHEMA GOLD;
-- Expected: DIM_CUSTOMERS, DIM_PRODUCTS, DIM_DATE, FACT_ORDERS, FACT_RETURNS

-- Check watermark seeded correctly
SELECT * FROM AUDIT.WATERMARK_TABLE ORDER BY table_name;
-- Expected: 5 rows with last_loaded_at = 1900-01-01

-- Check metadata table seeded correctly
SELECT * FROM METADATA.PIPELINE_TABLES ORDER BY load_order;
-- Expected: 5 rows, is_active = TRUE for all
