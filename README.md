# Microsoft Fabric Retail Incremental Data Platform

An end-to-end incremental retail data platform built with **Microsoft Fabric**, demonstrating production-oriented data engineering patterns including watermark-based ingestion, file-level idempotency, Delta Lake MERGE, data quality validation, audit logging, Medallion Architecture, Star Schema modeling, and Power BI reporting.

---

## Project Overview

This project simulates a retail data platform where new sales files arrive daily and must be processed incrementally.

Rather than reprocessing the entire dataset on every pipeline run, the solution identifies new files, loads them into a Lakehouse, validates and merges incoming records, builds analytics-ready Gold tables, and exposes both business and pipeline operational metrics through Power BI.

The project was designed to explore a common real-world data engineering challenge:

> How can an incremental pipeline safely process new and updated data while remaining reliable when a pipeline is rerun or partially fails?

The final solution manages processing state at three different levels:

```text
Pipeline-level state  → Watermark
File-level state      → Ingested-file control
Record-level state    → Delta MERGE
```

---

## Architecture

```text
Synthetic Retail Data Generator
             |
             v
       Daily CSV Files
             |
             v
      Lakehouse Landing
             |
             v
+-----------------------------------+
| Microsoft Fabric Data Pipeline    |
|                                   |
| Lookup Watermark                  |
|       ↓                           |
| Get Landing Files                 |
|       ↓                           |
| Lookup Ingested Files             |
|       ↓                           |
| Filter Files To Process           |
|       ↓                           |
| ForEach New File                  |
|       ↓                           |
| Copy to Bronze                    |
|       ↓                           |
| Register Ingested File            |
+-----------------------------------+
             |
             v
       Bronze Layer
             |
             v
    Bronze → Silver
      PySpark Notebook
             |
      Data Validation
      Deduplication
      Latest Record Logic
      Delta MERGE
      Audit Logging
             |
             v
       Silver Layer
             |
             v
     Silver → Gold
      PySpark Notebook
             |
             v
       Gold Star Schema
             |
             v
       Semantic Model
             |
             v
          Power BI
```

For a detailed architecture description, see:

[`docs/architecture.md`](docs/architecture.md)

---

## Technology Stack

| Technology | Usage |
|---|---|
| Microsoft Fabric | End-to-end data platform |
| Fabric Data Factory | Pipeline orchestration |
| Fabric Lakehouse | Landing, Bronze, Silver, and Gold storage |
| Apache Spark / PySpark | Data transformation and validation |
| Delta Lake | ACID tables and MERGE operations |
| Power BI | Business and operational reporting |
| DAX | Semantic model measures |
| Python | Synthetic retail data generation |
| Git / GitHub | Source control and portfolio documentation |

---

## Data Generation

A Python generator creates daily retail sales files to simulate incremental source-system delivery.

The generated data includes scenarios such as:

- New orders
- Updates to existing orders
- Duplicate records
- Invalid records
- Late-arriving data

Example batches:

```text
sales_20260801.csv
sales_20260802.csv
sales_20260803.csv
...
sales_20260808.csv
```

This allows incremental processing behavior to be tested without waiting for real daily data to arrive.

---

## Incremental Ingestion

The Fabric pipeline identifies files that require processing instead of performing a full reload on every execution.

The pipeline uses two forms of processing state.

### Pipeline Watermark

`control_pipeline_watermark` tracks the latest successfully completed processing position.

Example:

```text
pipeline_name       = retail_sales_incremental
last_processed_date = 2026-08-08
last_processed_file = sales_20260808.csv
status              = SUCCESS
```

The watermark represents **end-to-end processing progress**.

### File-Level Ingestion Control

`control_ingested_files` tracks files that have already been physically loaded into Bronze.

This distinction became important when testing pipeline retry behavior.

A file can successfully reach Bronze even when a downstream transformation fails. In that situation, the pipeline watermark should not advance, but the same physical file should also not be loaded into Bronze again.

The pipeline therefore evaluates:

```text
Should Process File =
    Newer Than Watermark
    AND
    Not Already Ingested
```

---

## Retry-Safe / Idempotent Processing

One of the main engineering improvements made during this project was separating pipeline progress from physical file-ingestion state.

The original watermark-only approach exposed the following failure scenario:

```text
Copy File to Bronze
        ↓
      SUCCESS
        ↓
Bronze → Silver
        ↓
      FAILED
        ↓
Watermark Not Updated
        ↓
Pipeline Rerun
        ↓
Same File Appears New Again
```

To prevent duplicate Bronze ingestion, the `control_ingested_files` table was introduced.

The final architecture protects processing at three levels:

| Level | Mechanism | Responsibility |
|---|---|---|
| Pipeline | `control_pipeline_watermark` | Tracks end-to-end progress |
| File | `control_ingested_files` | Prevents repeated physical ingestion |
| Record | Delta MERGE on `order_id` | Maintains the latest business state |

A rerun test confirmed that executing the pipeline again without new source data did not change Bronze, Silver, file-control, or watermark state.

For the full troubleshooting story, see:

[`docs/troubleshooting.md`](docs/troubleshooting.md)

---

## Medallion Architecture

### Bronze

Table:

```text
bronze_retail_sales
```

Bronze preserves source ingestion history with minimal transformation.

Additional metadata includes:

```text
_source_file
_ingestion_timestamp
_batch_id
```

Multiple versions of the same business order can exist in Bronze.

---

### Silver

Table:

```text
silver_retail_sales
```

Silver represents the latest valid state of each order.

The Bronze-to-Silver process performs:

- Schema normalization
- Data validation
- Invalid-record filtering
- Duplicate detection
- Latest-record selection
- Insert/update classification
- Sales calculations
- Delta Lake MERGE

`order_id` is used as the business key.

Incoming records with newer `updated_at` values can update existing Silver records.

Derived business fields include:

```text
gross_sales
discount_amount
net_sales
```

---

### Gold

The Gold layer uses a Star Schema designed for analytical consumption.

```text
                gold_dim_date
                     |
                     |
gold_dim_product -- gold_fact_sales -- gold_dim_store
                     |
                     |
              gold_dim_customer
```

Tables:

```text
gold_fact_sales
gold_dim_date
gold_dim_product
gold_dim_store
gold_dim_customer
```

Dimension-to-fact relationships use one-to-many cardinality with single-direction filtering.

---

## Data Quality

The pipeline intentionally processes synthetic batches containing problematic records.

Validation scenarios include:

- Missing `order_id`
- Missing `product_id`
- Negative quantity
- Negative unit price
- Duplicate records

Invalid records are prevented from entering the curated Silver layer.

Operational metrics capture:

```text
rows_read
rows_inserted
rows_updated
rows_rejected
rows_duplicates
```

This allows data-quality outcomes to remain observable even when invalid records are excluded from analytical datasets.

---

## Delta MERGE

Silver uses Delta Lake MERGE to support incremental inserts and updates.

Conceptually:

```text
Incoming Valid Records
          |
          v
Compare with Existing Silver
          |
     +----+----+
     |         |
     v         v
 New Order   Existing Order
     |         |
     v         v
  INSERT     UPDATE
          |
          v
     Silver Table
```

This allows Silver to maintain one current record per `order_id` while Bronze retains source ingestion history.

---

## Audit Logging

Pipeline processing metrics are stored in:

```text
audit_pipeline_log
```

The audit table contains information such as:

```text
batch_id
pipeline_name
source_file
start_time
end_time
rows_read
rows_inserted
rows_updated
rows_rejected
rows_duplicates
status
error_message
```

An example incremental batch:

```text
Rows Read       : 520
Rows Inserted   : 500
Rows Updated    : 20
Rows Rejected   : 0
Rows Duplicated : 0
Status          : SUCCESS
```

These metrics are also exposed through the Power BI Pipeline Operations page.

---

## Pipeline

The Microsoft Fabric pipeline orchestrates the complete incremental workflow.

![Fabric Incremental Pipeline](screenshots/pipeline_overview.png)

The pipeline coordinates:

```text
Watermark Lookup
        ↓
Landing File Discovery
        ↓
Previously Ingested File Lookup
        ↓
Incremental File Filtering
        ↓
Bronze Ingestion
        ↓
File Registration
        ↓
Silver Processing
        ↓
Gold Processing
        ↓
Audit / Watermark Management
```

---

## Lakehouse

The Lakehouse contains business data, analytical tables, and operational metadata.

![Fabric Lakehouse Tables](screenshots/lakehouse_tables.png)

The main tables include:

```text
Bronze
└── bronze_retail_sales

Silver
└── silver_retail_sales

Gold
├── gold_fact_sales
├── gold_dim_date
├── gold_dim_product
├── gold_dim_store
└── gold_dim_customer

Control / Operations
├── control_pipeline_watermark
├── control_ingested_files
└── audit_pipeline_log
```

---

# Power BI Report

The Power BI report contains three pages covering both business analytics and pipeline observability.

## 1. Sales Overview

Provides a high-level view of retail performance.

Key metrics include:

- Total Net Sales
- Total Orders
- Average Order Value
- Units Sold
- Sales trends
- Product performance
- Store performance
- Payment method distribution

![Sales Overview](screenshots/powerbi_sales_overview.png)

---

## 2. Order & Customer Analysis

Provides additional analysis of customer and order behavior.

The page includes:

- Cancellation rate
- Cancelled orders
- Discount amounts
- Order status distribution
- Payment method analysis
- Top customers
- Product sales volume

![Order and Customer Analysis](screenshots/powerbi_order_customer_analysis.png)

---

## 3. Pipeline Operations

The Pipeline Operations page exposes the operational behavior of the data platform.

Metrics include:

- Successful runs
- Rows read
- Rows inserted
- Rows updated
- Rows rejected
- Duplicate records
- Batch execution history

![Pipeline Operations](screenshots/powerbi_pipeline_operations.png)

This page was included to demonstrate that the project focuses not only on analytical output but also on pipeline observability and operational data engineering.

---

# Project Structure

```text
microsoft-fabric-retail-incremental-data-platform/
│
├── data/
│
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   └── troubleshooting.md
│
├── generator/
│   └── generate_retail_data.py
│
├── notebooks/
│   ├── 00_setup_control_tables.ipynb
│   ├── 01_bootstrap_ingested_files_control.ipynb
│   ├── 01_update_watermark.ipynb
│   ├── 02_bronze_to_silver.ipynb
│   ├── 02_register_ingested_file.ipynb
│   └── 03_silver_to_gold.ipynb
│
├── screenshots/
│   ├── pipeline_overview.png
│   ├── lakehouse_tables.png
│   ├── powerbi_sales_overview.png
│   ├── powerbi_order_customer_analysis.png
│   └── powerbi_pipeline_operations.png
│
├── sql/
│
├── .gitignore
└── README.md
```

---

# Key Engineering Concepts Demonstrated

This project demonstrates several data engineering concepts within a single end-to-end implementation:

- Incremental batch ingestion
- Watermark-based processing
- File-level idempotency
- Retry-safe pipeline design
- Medallion Architecture
- Bronze ingestion history
- Silver current-state modeling
- Delta Lake MERGE
- Insert/update detection
- Duplicate handling
- Data-quality validation
- Late-arriving data
- Pipeline audit logging
- Operational observability
- Star Schema modeling
- Semantic modeling
- Power BI reporting

---

# What I Learned

Building this project helped me understand that incremental data processing involves much more than simply loading records with a newer date.

One of the most valuable parts of the project was experiencing how different types of processing state need to be managed separately.

Initially, I used a watermark to control incremental ingestion. During testing, however, I encountered a scenario where a source file had already been successfully loaded into Bronze but a downstream process failed before the watermark could be updated. Rerunning the pipeline could therefore cause the same physical file to be ingested again.

Resolving this issue led me to separate pipeline-level, file-level, and record-level state using a watermark table, an ingested-file control table, and Delta MERGE respectively.

I also gained practical experience implementing insert and update detection, handling duplicates and invalid records, processing late-arriving data, and capturing batch-level audit metrics.

While Microsoft Learn exercises and certification preparation helped me understand individual Microsoft Fabric components, building the entire workflow from data generation through ingestion, transformation, modeling, monitoring, and reporting helped me understand how those components work together as a complete data platform.

The project also reinforced the importance of designing pipelines not only for successful execution, but also for **failure, recovery, reruns, observability, and data quality**.

---

# Documentation

Additional technical documentation is available here:

- [`Architecture`](docs/architecture.md)
- [`Data Dictionary`](docs/data_dictionary.md)
- [`Troubleshooting & Engineering Decisions`](docs/troubleshooting.md)

---

## Notes

This project uses synthetically generated retail data and was created for learning and portfolio purposes.
