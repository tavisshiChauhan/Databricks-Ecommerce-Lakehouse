# Databricks E-Commerce Lakehouse

**End-to-end E-Commerce Data Engineering Pipeline using Databricks, PySpark, Spark SQL and Delta Lake**

A hands-on lakehouse project that ingests nine related e-commerce datasets, processes them through **Bronze, Silver and Gold** layers, and delivers curated analytics through SQL and an interactive Databricks dashboard. A three-task Databricks Job orchestrates the pipeline from ingestion to business-ready tables.

## Project Overview

E-commerce data arrives across orders, customers, products, sellers, payments, reviews and geographic reference files. The objective is to create a unified, quality-checked analytical foundation for understanding sales trends, product and seller performance, customer purchasing patterns and delivery outcomes.

### Key Highlights

- **9 source datasets** ingested into Bronze Delta tables
- **9 core Silver tables** with cleaning, standardization and quality checks
- **12 Gold tables:** 4 dimensions, 2 facts and 6 aggregates
- **SQL analytics** for sales, freight, seller concentration, regional delivery and RFM segmentation
- **6 dashboard visuals** including revenue and order KPIs
- **Databricks Jobs orchestration** with a successful Bronze → Silver → Gold run

## Architecture

```text
Brazilian E-Commerce CSV Dataset (Olist)
                    |
                    v
          Unity Catalog Volume
                    |
                    v
        BRONZE - Raw Delta Tables
        9 datasets + ingestion metadata
                    |
                    v
      SILVER - Curated Delta Tables
      Cleaning, validation, enrichment
                    |
                    v
      GOLD - Analytical Data Model
      4 Dimensions | 2 Facts | 6 Aggregates
                    |
              +-----+-----+
              |           |
              v           v
        Spark SQL     Databricks AI/BI
         Analytics       Dashboard

Databricks Job: bronze_ingestion -> silver_transformation -> gold_transformation
```

## Tech Stack

| Technology | Purpose |
|---|---|
| Databricks | Data engineering development and compute |
| PySpark | Ingestion, transformation, validation and aggregation |
| Spark SQL | Business analysis and customer segmentation |
| Delta Lake | Transactional lakehouse tables |
| Unity Catalog | Data organization and managed source-file storage |
| Databricks Jobs | Workflow orchestration and task dependencies |
| Databricks AI/BI Dashboards | Interactive business reporting |
| GitHub | Version control and project documentation |

## Data Source

This project uses the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), a public historical marketplace dataset covering roughly 100,000 orders. It includes nine CSV files for customers, orders, order items, payments, reviews, products, sellers, geolocation and product-category translations.

The source files are downloaded separately from Kaggle and placed in a Unity Catalog Volume.

## Pipeline Implementation

### Bronze Layer: Data Ingestion

- Ingests all nine CSV datasets using a reusable, dictionary-driven PySpark loop.
- Stores source records in Delta tables with ingestion timestamps.
- Preserves original source fields as strings for controlled downstream casting.
- Supports quoted multiline customer-review comments during CSV parsing.
- Validates source-to-Bronze row counts.

### Silver Layer: Data Cleaning and Validation

- Standardizes city names and applies municipality mappings across geographical datasets.
- Validates geographic coordinates and creates canonical ZIP-level geolocation records.
- Validates customer and seller state codes and derives Brazilian macro-regions.
- Converts financial values and dates to appropriate data types.
- Calculates order-item values and delivery-performance classifications.
- Translates product categories and validates product measurements.
- Separates selected invalid payment and review records for investigation.
- Checks six cross-table foreign-key relationships and reconciles payments with order-item totals.

### Gold Layer: Dimensional Modelling

**Dimension tables**

| Table | Grain |
|---|---|
| `dim_customers` | One row per customer ID |
| `dim_products` | One row per product ID |
| `dim_sellers` | One row per seller ID |
| `dim_dates` | One row per calendar date |

**Fact tables**

| Table | Grain |
|---|---|
| `fact_order_items` | One row per order item |
| `fact_orders` | One row per order |

**Aggregate tables**

- `agg_daily_sales`: daily sales value, order counts and delivery measures
- `agg_monthly_sales`: monthly totals and month-over-month changes
- `agg_product_performance`: product revenue, units sold and freight burden
- `agg_top_sellers`: seller revenue ranking and cumulative revenue share
- `agg_customer_lifespan`: historical customer spending, frequency and recency
- `agg_regional_sales`: state-level sales and delivery performance

## SQL Analytics

The SQL notebook contains business-focused analyses covering:

1. Monthly revenue and order growth
2. Top-selling products and freight burden
3. Seller revenue concentration and Pareto analysis
4. Regional sales and delivery-performance gaps
5. Customer lifetime value and repeat purchasing
6. RFM customer segmentation

RFM results are also materialized as a Gold Delta table for reuse in analytics.

## Dashboard

An interactive **Databricks E-Commerce Analytics Dashboard** includes:

- Total Revenue KPI
- Total Orders KPI
- Monthly Revenue Trend
- Top 10 Product Categories by Revenue
- Top 10 States by Revenue
- On-Time Delivery Rate by State

## Workflow Orchestration

The `Olist_Ecommerce_ETL_Pipeline` Databricks Job executes three notebook tasks in sequence:

1. `bronze_ingestion`
2. `silver_transformation`, dependent on Bronze
3. `gold_transformation`, dependent on Silver

The end-to-end three-task workflow was executed successfully in Databricks.

## Data Quality

Validation is incorporated throughout the pipeline, including:

- Record-count reconciliation
- Primary/composite-key uniqueness checks
- Missing-value and domain validation
- Geographic coordinate checks
- Foreign-key integrity across six relationships
- Payment-to-order-item financial reconciliation
- Gold fact and aggregate consistency checks

## Repository Structure

```text
Databricks-Ecommerce-Lakehouse/
├── README.md
├── .gitignore
└── notebooks/
    ├── 01_Bronze_Ingestion.ipynb
    ├── 02_Silver_Transformation.ipynb
    ├── 03_Gold_Transformation.ipynb
    └── 04_SQL_Analytics.ipynb
```

## How to Run

1. Set up a Databricks workspace with Unity Catalog.
2. Download the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).
3. Upload the nine CSV files to a managed Volume at `/Volumes/workspace/olist_ecommerce/raw_data/`, or adjust the notebook source path.
4. Create the `olist_bronze`, `olist_silver` and `olist_gold` schemas in the `workspace` catalog.
5. Import the notebooks into Databricks.
6. Run `01_Bronze_Ingestion`, followed by `02_Silver_Transformation` and `03_Gold_Transformation`.
7. Run `04_SQL_Analytics` to explore the Gold tables.
8. Configure the Databricks Job dependencies and build dashboard visualizations using Gold tables.

## Future Enhancements

- Incremental file ingestion and Delta MERGE
- Slowly Changing Dimensions (SCD Type 1/2)
- Automated quality tests and alerting
- Parameterized deployment and CI/CD
- Streaming ingestion extension

## Acknowledgements

- **Dataset:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- **Learning reference:** [ZacTanner/Olist-E-Commerce-Data-Pipeline](https://github.com/ZacTanner/Olist-E-Commerce-Data-Pipeline)

---

*Data Engineering portfolio project built using public e-commerce data.*
