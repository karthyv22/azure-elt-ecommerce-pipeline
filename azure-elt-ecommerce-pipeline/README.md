# 🛒 E-Commerce Azure ELT Pipeline — Delta Lake + Snowflake + CDC

> **Tech Stack:** Azure Data Factory · ADLS Gen2 · Azure Databricks · Delta Lake · PySpark · Snowflake · SQL

---

## 🗺️ Architecture

```
CSV Files (generated locally)
      │
      ▼ Upload to ADLS Gen2 raw/
Azure ADLS Gen2 — raw/              ← source of truth, never modified
      │
      ▼ ADF Copy Activity (5 parallel — CSV → Parquet)
Azure ADLS Gen2 — landing/          ← Parquet staging, faster for Databricks to read
      │
      ▼ ADF triggers Notebook 01
Databricks — Bronze → Silver        ← data quality checks, type casting, reconciliation flags
Delta Tables in ADLS silver/
      │
      ▼ ADF triggers Notebook 02
Databricks — Silver → Gold          ← star schema dimensional model
Delta Tables in ADLS gold/
      │
      ▼ ADF triggers Notebook 03
Databricks — Analytics              ← 6 business SQL analyses on Gold tables
      │
      ▼ ADF triggers Notebook 04  ← NEW
Databricks — Gold → Snowflake       ← full OVERWRITE load, row count verification
Snowflake AZURE_ELT_DB.GOLD
      │
      ▼ ADF triggers Notebook 05  ← NEW
Databricks — CDC → Snowflake MERGE  ← only changed rows applied via MERGE
Snowflake GOLD updated + AUDIT log written
```

---

## 📁 Repository Structure

```
azure-elt-ecommerce-pipeline/
├── data/
│   └── generate_data.py                  # Generates 5 CSVs (500 customers, 2000 orders...)
├── notebooks/
│   ├── 01_bronze_to_silver.py            # PySpark: raw CSV → Silver Delta (quality checks)
│   ├── 02_silver_to_gold.py              # PySpark: Silver → Gold star schema
│   ├── 03_gold_analytics.py              # SQL: 6 business analyses on Gold
│   ├── 04_gold_to_snowflake.py           # NEW: Gold Delta → Snowflake full load
│   └── 05_cdc_to_snowflake.py            # NEW: CDC change detection + MERGE into Snowflake
├── pipelines/
│   └── PL_EcommerceELT_Master.json       # ADF pipeline — 10 activities, import directly
├── sql/
│   ├── snowflake_setup.sql               # NEW: Snowflake setup (GOLD, CDC_STAGING, AUDIT schemas)
│   └── gold_analytics_views.sql          # Reusable SQL views for Power BI
└── docs/
    └── data_dictionary.md                # Full schema documentation
```

---

## 🗂️ Data Model

### Silver Layer — 5 Delta tables (cleansed)
| Table | Rows | Key Additions |
|-------|------|--------------|
| `customers` | 500 | `full_name`, `age`, cleaned email |
| `products` | 200 | `margin_pct` derived |
| `orders` | 2,000 | `days_to_ship`, date parts |
| `order_items` | ~6,000 | **`reconciliation_flag`** — catches line total errors |
| `returns` | 150 | Parsed dates |

### Gold Layer — 5 Delta tables + Snowflake tables (analytics-ready)
```
              ┌──────────────────┐
              │  dim_customers   │   ← age_group, customer_segment
              └────────┬─────────┘
                       │
      ┌────────────────┼──────────────────┐
      ▼                ▼                  ▼
┌─────────────┐  ┌──────────────┐  ┌───────────┐
│ fact_orders │  │ fact_returns │  │ dim_date  │
│ revenue     │  │ refunds      │  │ date spine │
│ discount    │  │ return reason│  │ 2023-2024  │
└─────────────┘  └──────────────┘  └───────────┘
      │
      ▼
┌──────────────┐
│ dim_products │   ← price_tier, margin_pct
└──────────────┘
```

### Snowflake Layer — 3 schemas
| Schema | Purpose |
|--------|---------|
| `GOLD` | Final dim/fact tables — what BI tools query |
| `CDC_STAGING` | Temporary landing zone for change records before MERGE |
| `AUDIT` | Pipeline run logs — rows inserted/updated/deleted per run |

---

## 🔄 ADF Pipeline — 10 Activities

```
Copy_Customers  ─┐
Copy_Products   ─┤
Copy_Orders     ─┼── (all 5 run in PARALLEL) ──► BronzeToSilver ──► SilverToGold
Copy_OrderItems ─┤                                                         │
Copy_Returns    ─┘                                                         ▼
                                                                    GoldAnalytics
                                                                         │
                                                                         ▼
                                                                 GoldToSnowflake
                                                                         │
                                                                         ▼
                                                                    CDC_Merge
```

| Activity | Type | What It Does |
|----------|------|-------------|
| Copy_Customers/Products/Orders/OrderItems/Returns | Copy | CSV → Parquet format conversion, runs in parallel |
| Databricks_BronzeToSilver | DatabricksNotebook | Runs after ALL 5 copies succeed |
| Databricks_SilverToGold | DatabricksNotebook | Star schema build + row count reconciliation |
| Databricks_GoldAnalytics | DatabricksNotebook | 6 business SQL queries |
| Databricks_GoldToSnowflake | DatabricksNotebook | Full OVERWRITE load to Snowflake |
| Databricks_CDC_Merge | DatabricksNotebook | MERGE changes into Snowflake, write audit log |

---

## 🔁 CDC (Change Data Capture) — How It Works

Without CDC: reload all 2000 orders every night (slow, expensive).

With CDC: detect only what changed → apply via MERGE (fast, cheap).

```sql
-- The MERGE pattern used in notebook 05
MERGE INTO GOLD.DIM_CUSTOMERS AS target
USING CDC_STAGING.STG_CUSTOMERS_CDC AS source
ON target.customer_id = source.customer_id

WHEN MATCHED AND source._operation = 'UPDATE' THEN UPDATE SET ...
WHEN MATCHED AND source._operation = 'DELETE' THEN DELETE
WHEN NOT MATCHED AND source._operation = 'INSERT' THEN INSERT ...
```

Each run is logged to `AUDIT.PIPELINE_RUN_LOG` with rows inserted, updated, deleted per table.

---

## 🔍 Data Quality Implemented

| Check | Where | Method |
|-------|-------|--------|
| Null primary keys | All Silver tables | `assert null_count == 0` — stops pipeline |
| Duplicate detection | customers, orders | `dropDuplicates()` + assert |
| Non-positive prices | products | `assert price > 0` |
| **Line total reconciliation** | order_items | Recalculate vs source, flag MISMATCH |
| **Row count reconciliation** | fact_orders | Silver count must equal Gold count |
| Snowflake load verification | All Gold tables | Read back from Snowflake and compare counts |

---

## 🚀 Setup Instructions (Summary)

See `SETUP_GUIDE.txt` for complete step-by-step instructions with every click documented.

**Prerequisites:**
- Azure free account (azure.microsoft.com/free — $200 credit)
- Snowflake free trial (signup.snowflake.com — 30 days free)

**Key steps:**
1. Create Azure resources (Resource Group → ADLS Gen2 → Databricks → ADF)
2. Run `sql/snowflake_setup.sql` in Snowflake
3. Generate data: `python data/generate_data.py`
4. Upload CSVs to ADLS raw/ container
5. Import and configure 5 Databricks notebooks
6. Create ADF Linked Services (ADLS + Databricks)
7. Import `pipelines/PL_EcommerceELT_Master.json` into ADF
8. Run pipeline → all 10 activities turn green

---

## 🎤 Interview Talking Points

**1. ADF as orchestrator**
ADF doesn't process data — it orchestrates. The 5 Copy activities run in parallel because they have no dependencies. BronzeToSilver only starts when all 5 succeed. This means a failure in any single copy blocks the entire pipeline — protecting data integrity.

**2. Medallion architecture**
Raw is immutable source of truth. Silver adds data quality and typing. Gold adds business logic and dimensional structure. Separating layers means a bug fix in Silver flows through without touching Gold SQL.

**3. Reconciliation at two levels**
Line-item level: recalculate order_items totals and flag mismatches. Table level: Silver row count must equal Gold row count before writing to Snowflake. Two-tier validation catches both calculation errors and load failures.

**4. CDC with staging-and-merge pattern**
CDC records land in Snowflake CDC_STAGING with an `_operation` column. A MERGE statement applies INSERTs, UPDATEs, and DELETEs atomically to GOLD — so even if the run fails halfway, the target is never in a partial state. Audit logs track exactly what changed each run.

**5. Why Snowflake as the serving layer**
Delta Lake on ADLS is the processing layer — excellent for PySpark transformations. Snowflake is the serving layer — standard SQL, native BI tool connectivity, role-based access for analysts, and zero infrastructure to manage. Separating processing and serving gives you the best of both.

---

## 📬 Connect
Built by Karthy V — Cloud Data Engineer | Azure · Snowflake · dbt
