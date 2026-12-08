# Databricks-Ecommerce-Lakehouse
End-to-end E-commerce Data Engineering pipeline using Databricks, PySpark, SQL, Delta Lake and Medallion Architecture, with data quality validation, dimensional modeling, workflow orchestration and analytics dashboards.

**End-to-end batch lakehouse pipeline | Databricks · PySpark · Spark SQL · Delta Lake · Unity Catalog**

A portfolio data engineering project that processes the public Brazilian Olist e-commerce dataset through **Bronze → Silver → Gold** layers, validates data quality, models transactional and analytical tables, and serves an interactive Databricks dashboard. The three processing stages are orchestrated with a Databricks Job.

> **Project status:** The original Databricks workflow completed a successful three-task run (Bronze, Silver and Gold). The exported, presentation-cleaned notebooks are separate copies and have **not** been independently rerun end-to-end. This is a full-refresh historical batch pipeline, not a production deployment.

## Business problem

An e-commerce marketplace needs consistent reporting across orders, customers, products, sellers, payments, reviews and geography. Raw datasets contain formatting inconsistencies, repeated geographic observations and financial records that require reconciliation. This pipeline turns those inputs into reusable analytical tables to explore:

- Order volume and sales value over time
- Product and seller revenue concentration
- Regional demand and delivery performance
- Customer lifetime spending, purchase frequency and RFM segmentation
- Data-quality exceptions such as invalid coordinates and payment discrepancies

## Dataset

**Source:** [Brazilian E-Commerce Public Dataset by Olist (Kaggle)](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

The dataset includes nine related CSV files: customers, orders, order items, order payments, order reviews, products, sellers, geolocation and product-category translations. It covers historical Brazilian marketplace activity from approximately 2016–2018.

| Source | Raw rows in corrected ingestion |
|---|---:|
| Customers | 99,441 |
| Orders | 99,441 |
| Order items | 112,650 |
| Order payments | 103,886 |
| Order reviews | 99,224 |
| Products | 32,951 |
| Sellers | 3,095 |
| Geolocation | 1,000,163 |
| Category translations | 71 |

The original CSVs are **not redistributed in this repository**. Download them from Kaggle and upload them to a Unity Catalog Volume before running the pipeline.

## Architecture

```text
Olist CSV files (Kaggle)
         |
         v
Unity Catalog managed Volume
/Volumes/workspace/olist_ecommerce/raw_data/
         |
         v
BRONZE: workspace.olist_bronze
9 raw Delta tables + ingestion timestamps
         |
         v
SILVER: workspace.olist_silver
Cleaning, type conversion, geography standardization,
validation, exception handling and reconciliation
         |
         v
GOLD: workspace.olist_gold
4 dimensions + 2 facts + 6 aggregate tables
         |
         +--> Spark SQL analytics and RFM segmentation
         |
         +--> Databricks AI/BI dashboard

Databricks Job: bronze_ingestion -> silver_transformation -> gold_transformation
```

## Technology stack

| Technology | Use |
|---|---|
| Databricks Free Edition | Development and serverless execution |
| PySpark | File ingestion, cleaning, joins, aggregations and window functions |
| Spark SQL | Business analysis and RFM segmentation |
| Delta Lake | Managed Bronze, Silver and Gold tables |
| Unity Catalog | Catalog/schema organization and managed Volume |
| Databricks Jobs | Sequential three-task orchestration |
| Databricks AI/BI Dashboards | Interactive reporting |

## Pipeline implementation

### Bronze: reproducible raw ingestion

- A dictionary-driven PySpark loop loads all nine CSV files from a managed Volume into Delta tables.
- Raw source fields are read as strings to avoid unintended type inference; `ingestion_timestamp` is added.
- The reviews CSV uses **multiline parsing** because quoted customer comments contain line breaks. Without this option, the initial load incorrectly split review records; correcting it restored the expected **99,224** rows.
- Full-refresh writes use `mode("overwrite")`; row counts are checked against the expected static dataset.

### Silver: quality and standardization

- **Customers and sellers:** reusable city-name normalization, municipality mapping, ZIP/state checks and Brazilian macro-region enrichment.
- **Geolocation:** country-bounds coordinate validation, canonical city/state selection by ZIP, and average valid coordinates per ZIP. The curated geolocation model targets **one row per ZIP prefix** instead of arbitrarily retaining a raw observation.
- **Order items:** decimal price/freight values, shipping timestamps, validation flags and derived item value.
- **Payments:** normalized payment fields, validation and a separate rejected-record table.
- **Reviews:** valid 1–5 review scores, safely parsed timestamps and rejected-record handling.
- **Orders:** typed timestamps, normalized statuses, delivery durations and early/on-time/late classifications.
- **Products:** English category lookup, physical-dimension checks and gram-to-kilogram conversion.
- **Cross-table checks:** six foreign-key relationships and order-level payment-versus-item reconciliation.

**Data-quality examples from development:** 31 geolocation observations were flagged outside the selected Brazil coordinate bounds. Eight ZIP prefixes contained conflicting raw state assignments, motivating canonical state selection. Payment reconciliation reported **98,362 matched**, **303 mismatched** and **773 missing-side** order groups in the observed run; these are investigation categories, not proof of financial loss.

### Gold: dimensional and aggregate modelling

**Dimensions (4):**
- `dim_customers` — one row per `customer_id`
- `dim_products` — one row per `product_id`
- `dim_sellers` — one row per `seller_id`
- `dim_dates` — one row per calendar date

**Facts (2):**
- `fact_order_items` — one row per `(order_id, order_item_id)`
- `fact_orders` — one row per `order_id`; order-level items, payments and reviews are aggregated **before** joining to avoid fanout

**Aggregates (6):**
- `agg_daily_sales`
- `agg_monthly_sales` (including month-over-month changes)
- `agg_product_performance`
- `agg_top_sellers` (ranking and cumulative revenue share)
- `agg_customer_lifespan` (historical spending, frequency and recency)
- `agg_regional_sales` (state/region demand and delivery metrics)

**Metric definition:** Sales-value reporting uses eligible order-item value (product price plus freight) and excludes canceled/unavailable orders. This is an analytical sales-value measure, **not audited or accounting-recognized revenue**. Product/seller revenue analyses exclude freight where indicated.

## SQL analytics and dashboard

The SQL notebook includes monthly sales, product and freight-burden analysis, seller Pareto analysis, regional revenue and delivery benchmarks, customer lifetime value and **RFM scoring**. RFM output is persisted as `workspace.olist_gold.customer_rfm_segmentation`.

The Databricks dashboard contains:

1. Total Revenue KPI
2. Total Orders KPI
3. Monthly Revenue Trend
4. Top 10 Product Categories by Revenue
5. Top 10 States by Revenue
6. On-Time Delivery Rate by State

> The RFM implementation uses `NTILE(5)`. Tied purchase-frequency values can receive different scores; this is a known modelling limitation rather than a verified prediction of customer behavior.

## Orchestration and validation

The Databricks Job **`Olist_Ecommerce_ETL_Pipeline`** runs three dependent notebook tasks:

1. `bronze_ingestion`
2. `silver_transformation` (depends on Bronze)
3. `gold_transformation` (depends on Silver)

A successful run of the original notebooks was observed on **8 December 2026**. Checks implemented during development include source/target row counts, fact-key uniqueness, foreign-key integrity, and financial reconciliation across analytical aggregates. Job success alone is not treated as proof of business-metric accuracy.

## Repository structure

```text
.
├── README.md
└── notebooks/
    ├── 01_Bronze_Ingestion.ipynb
    ├── 02_Silver_Transformation.ipynb
    ├── 03_Gold_Transformation.ipynb
    └── 04_SQL_Analytics.ipynb
```

Optional dashboard and workflow screenshots can be added under `screenshots/` after removing account-specific details.

## How to reproduce

1. Create or access a Databricks workspace with Unity Catalog and compatible compute.
2. Download the nine CSVs from [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).
3. Create catalog `workspace` (if not already available), schema `olist_ecommerce`, and managed Volume `raw_data`.
4. Upload the CSV files to `/Volumes/workspace/olist_ecommerce/raw_data/`.
5. Create schemas `olist_bronze`, `olist_silver` and `olist_gold` under `workspace`.
6. Import the notebooks. Check the configured paths and table names for your environment.
7. Run Bronze, then Silver, then Gold, and finally SQL Analytics. Review validation outputs before relying on results.
8. Optionally create a three-task Databricks Job with the dependencies described above and recreate the dashboard using Gold tables.

**Reproducibility note:** The exported notebooks were cleaned for presentation after the successful job run; they have not been independently rerun as a fresh imported set. Some exploratory/development dependencies may require further consolidation. The notebook code and fixed workspace paths are provided as an educational reference, not a one-click deployment package.

## Known limitations and next improvements

- **Batch full refresh only:** no implemented incremental ingestion, Auto Loader, CDC, Delta MERGE or SCD Type 2.
- **Historical snapshot:** the Olist data is not a live feed; late-period trend drops should not be interpreted without checking date coverage.
- **Quality rules:** geographic bounding-box checks and municipality mappings are pragmatic project rules, not a full authoritative geographic reference system.
- **Revenue and payment differences:** reconciliation exceptions require business investigation; the dataset does not establish their causes.
- **RFM:** frequency-score ties and historical recency limit interpretation.
- **Operations:** no demonstrated CI/CD deployment, alerting, automated tests in a separate test framework, or production SLA.

Planned enhancements include incremental loads with MERGE, reusable tests, parameterized jobs, stronger geography reference data and additional pipeline monitoring.

## Credits

- **Dataset:** Olist, [Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).
- **Reference implementation:** [ZacTanner/Olist-E-Commerce-Data-Pipeline](https://github.com/ZacTanner/Olist-E-Commerce-Data-Pipeline). This project was developed as a guided learning implementation, with adaptations including explicit schemas, corrected multiline review ingestion, rejected-record handling and ZIP-level canonical geography.

---

*Portfolio project for learning and demonstrating batch Data Engineering concepts. Not an Olist-operated production system.*
