# Enterprise Sales & Procurement Lakehouse on Microsoft Fabric

An end-to-end **Microsoft Fabric** project. It takes a messy 1.37M-row sales and procurement dataset through a **medallion architecture** (bronze → silver → gold), models it as a **galaxy schema**, and serves it to **Power BI** through a Direct Lake semantic model. Every gold total reconciles back to the raw source.

![Fabric](https://img.shields.io/badge/Microsoft_Fabric-Lakehouse-0078D4) ![Spark SQL](https://img.shields.io/badge/Spark_SQL-Delta-E25A1C) ![Power BI](https://img.shields.io/badge/Power_BI-Direct_Lake-F2C811) ![Reconciliation](https://img.shields.io/badge/reconciliation-6%2F6_PASS-2ea44f)

![Sales overview report](fabric-enterprise-sales-lakehouse/docs/screenshots/06_report_sales_overview.png)

---

## At a glance

| | |
|---|---|
| **Source** | 6 CSVs, ~1.37M rows (1M sales lines, 150K orders, 200K purchase orders) with deliberately added data-quality problems |
| **Platform** | Microsoft Fabric: Lakehouse (Delta), Spark SQL notebooks, Direct Lake semantic model, Power BI |
| **Silver** | 15+ data-quality rules: dedup, mixed-date parsing, standardisation, orphan-key detection, outlier and calculation-mismatch flags |
| **Gold** | Galaxy schema: `fact_sales` + `fact_purchase` sharing conformed `dim_product` and `dim_date`, with surrogate keys and Unknown (-1) members |
| **Quality gate** | Gold row counts and totals reconcile **100%** to raw: £871.3M sales, 7.46M units, £4.52bn PO value |
| **Report** | Sales Overview and Procurement & Vendors pages ([PDF](fabric-enterprise-sales-lakehouse/docs/Enterprise_Sales_Procurement_Report.pdf)) |

---

## Architecture

```mermaid
flowchart LR
    A[6 source CSVs] -->|Load to Tables| B[(Bronze<br/>EnterpriseLH)]
    B -->|Spark SQL<br/>clean + flag| C[(Silver<br/>EnterpriseLH_Silver)]
    C -->|Spark SQL<br/>model + keys| D[(Gold<br/>EnterpriseLH_GOLD)]
    D -->|Direct Lake| E[Semantic model<br/>DAX measures]
    E --> F[Power BI report]
    D --> G[Reconciliation<br/>6/6 PASS]
```

| Layer | Lakehouse | Contents |
|---|---|---|
| Bronze | `EnterpriseLH` | Raw CSVs loaded as Delta tables, unchanged |
| Silver | `EnterpriseLH_Silver` | Cleaned, typed, deduplicated; issues flagged in `dq_*` columns rather than deleted; `dq_summary` table |
| Gold | `EnterpriseLH_GOLD` | Star/galaxy schema plus a `reconciliation` table |

The workspace task flow in Fabric:

![Fabric task flow](fabric-enterprise-sales-lakehouse/docs/screenshots/01_task_flow.png)

---

## Data quality: what Silver fixes

The counts below are what the pipeline found in the source data.

| Table | Issue | Rows | Treatment |
|---|---|---:|---|
| customers | Duplicate `customer_id` (ALL-CAPS copies) | 300 | Kept the proper-case row (`ROW_NUMBER`) |
| vendors | Exact duplicate rows | 10 | Deduplicated |
| customers | Country variants (`US`, `U.S.A.`, `india`, `DE`…) | 3,195 | Mapped to standard names |
| customers | Leading/trailing whitespace in names | 455 | Trimmed |
| products | Category casing (`furniture`) | 107 | `initcap` |
| orders | `order_date` in MM/DD/YYYY | 7,396 | Parsed with pattern-tested `to_date` |
| orders | Ship date before order date | 784 | Flagged; lead time set to NULL |
| orders | Missing region | 2,282 | Set to `Unknown` |
| orders | Orphan `customer_id` | 1,199 | Mapped to Unknown customer (-1) |
| order_lines | Orphan `product_id` | 6,101 | Mapped to Unknown product (-1) |
| purchase_orders | Orphan `vendor_id` | 1,419 | Mapped to Unknown vendor (-1) |
| order_lines | Negative quantity | 3,936 | Flagged as returns (`is_return`) |
| order_lines | Discount < 0 or > 1 | 3,003 | Flagged |
| order_lines | `sales` ≠ qty × price × (1 − disc) | 3,968 | Flagged; `expected_sales` kept alongside |
| order_lines | Null profit | 20,061 | Estimated from cost, flagged |

**Design choice: flag, don't delete.** Only true duplicates are removed. Every other issue stays visible in a `dq_*` column, so the business decides how to treat it and the totals still reconcile.

**Before and after (customers):** raw country values such as `US`, `DE` and `india` in bronze become `United States`, `Germany` and `India` in silver.

| Bronze (raw) | Silver (clean) |
|---|---|
| ![Bronze customers](fabric-enterprise-sales-lakehouse/docs/screenshots/03_bronze_customers_raw.png) | ![Silver customers](fabric-enterprise-sales-lakehouse/docs/screenshots/04_silver_customers_clean.png) |

---

## Gold model (galaxy schema)

```mermaid
erDiagram
    dim_date     ||--o{ fact_sales    : order_date_key
    dim_customer ||--o{ fact_sales    : customer_sk
    dim_product  ||--o{ fact_sales    : product_sk
    dim_date     ||--o{ fact_purchase : po_date_key
    dim_vendor   ||--o{ fact_purchase : vendor_sk
    dim_product  ||--o{ fact_purchase : product_sk
```

![Semantic model](fabric-enterprise-sales-lakehouse/docs/screenshots/08_semantic_model_galaxy_schema.png)

- **fact_sales**: one row per order line (1,000,000)
- **fact_purchase**: one row per purchase order (200,000)
- **dim_product** and **dim_date** are **conformed**, shared by both facts. That is what lets one visual compare units sold with units purchased by category.
- **Surrogate keys** come from `ROW_NUMBER()`, and a **-1 Unknown member** in each dimension catches orphan keys, so no fact rows are dropped.
- **dim_date** is a contiguous calendar (2011–2015), suitable for DAX time intelligence.

### Reconciliation (gold vs raw)

| Check | Raw | Gold | Status |
|---|---:|---:|:---:|
| order_lines rows | 1,000,000 | 1,000,000 | PASS |
| total sales | 871,281,997.82 | 871,281,997.82 | PASS |
| total quantity | 7,460,943 | 7,460,943 | PASS |
| purchase_orders rows | 200,000 | 200,000 | PASS |
| total PO value | 4,521,910,316.99 | 4,521,910,316.99 | PASS |
| distinct customers | 15,000 | 15,000 | PASS |

---

## Power BI report

**Semantic model:** Direct Lake on the Gold Lakehouse, with 6 relationships and DAX measures including `SUMX`-based spend and `DIVIDE`-safe ratios.

| Page | Shows |
|---|---|
| **Sales Overview** | Sales £871.3M · Profit £68.3M · Margin 7.8% · 149.8K orders; monthly trend; sales by category and region; year and segment slicers |
| **Procurement & Vendors** | Spend £4.52bn · 200K POs · on-time 23.8% · open exposure £1.13bn; PO status mix; top 10 vendors; units sold vs units purchased |

![Procurement report](fabric-enterprise-sales-lakehouse/docs/screenshots/07_report_procurement.png)

### Findings

- **Stable sales:** about £18M a month with no long-term growth. February dips match its fewer trading days. Margin stays in a tight 7.6–8.0% band.
- **Weak supplier delivery:** only **23.8%** of delivered POs arrive on time, with an average delay of **7 days**.
- **Possible overstock:** about **51M units purchased vs 7.5M sold**, roughly 7× across every category. *(Synthetic data, but this is the kind of signal the conformed product dimension is there to catch.)*
- **Open exposure:** **£1.13bn** in open purchase orders (49,865 POs not yet delivered).

---

## Repository structure

```
├── Code/
│   ├── NB_Silver_Gold_Build.ipynb   # Main notebook: Silver + Gold + DQ + reconciliation
│   ├── silver_gold_build.sql        # Same logic as one Spark SQL script
│   └── exploration/                 # Early notebooks: profiling, first joins, first dedup
├── gold_export/                     # Final Gold tables (Parquet) + dq_summary.csv
├── docs/
│   ├── Enterprise_Sales_Procurement_Report.pdf
│   └── screenshots/                 # Task flow, bronze/silver/gold tables, model, report pages
└── README.md
```

## How to reproduce

1. In a Fabric workspace, create three schema-enabled Lakehouses: `EnterpriseLH`, `EnterpriseLH_Silver` and `EnterpriseLH_GOLD`.
2. Upload the 6 source CSVs to `EnterpriseLH` → **Load to Tables**. The source data isn't in this repo; the Gold output is in `gold_export/`.
3. Import `Code/NB_Silver_Gold_Build.ipynb`, attach `EnterpriseLH` as the default Lakehouse, then **Run all**. The reconciliation cell should show 6/6 PASS.
4. From `EnterpriseLH_GOLD`, create a semantic model, add the 6 relationships above, and build the report.

To explore without Fabric, the Parquet files in `gold_export/` load directly into Power BI, Tableau, DuckDB, pandas or Databricks.

## Next steps

- Orchestrate with a scheduled **Data Factory pipeline**
- **Incremental loads** of `order_lines` by year using Delta `MERGE`
- **SCD Type 2** on `dim_customer` to track region and segment history
- Year-over-year DAX measures and a dedicated Data Quality report page
- Advanced analytics: RFM segmentation, cohort retention, vendor scorecard, profit bridge

---

*Built by Saatvik Reddy Gutha.*
