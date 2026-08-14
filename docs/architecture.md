# Architecture

## Overview

This project implements an incremental retail data platform using Microsoft Fabric.

The architecture simulates a production-style batch ingestion workflow where new retail sales files arrive over time. Instead of reprocessing the entire dataset on every run, the pipeline identifies only new files, processes incremental data, and maintains operational metadata for monitoring and recovery.

The solution follows a Medallion Architecture:

**Landing → Bronze → Silver → Gold → Semantic Model → Power BI**

In addition to the data transformation layers, the platform includes:

- Watermark-based incremental processing
- File-level ingestion tracking
- Retry-safe ingestion
- Delta Lake MERGE operations
- Data quality validation
- Duplicate handling
- Pipeline audit logging
- Operational monitoring

---

## High-Level Architecture

```text
Synthetic Retail Data Generator
             |
             v
     CSV Batch Files
             |
             v
     Lakehouse Landing
             |
             v
+----------------------------------+
| Fabric Data Pipeline             |
|                                  |
|  Lookup Watermark                |
|          |                       |
|  Get Landing Files               |
|          |                       |
|  Lookup Ingested Files           |
|          |                       |
|  Filter Files To Process         |
|          |                       |
|  ForEach New File                |
|          |                       |
|  Copy to Bronze                  |
|          |                       |
|  Register Ingested File          |
+----------------------------------+
             |
             v
      Bronze Delta Table
             |
             v
     Bronze → Silver
        PySpark Notebook
             |
             |-- Validation
             |-- Deduplication
             |-- Data cleansing
             |-- Latest-record logic
             |-- Delta MERGE
             |
             v
      Silver Delta Table
             |
             v
      Silver → Gold
        PySpark Notebook
             |
             v
+----------------------------------+
| Gold Star Schema                 |
|                                  |
|  gold_fact_sales                 |
|  gold_dim_date                   |
|  gold_dim_product                |
|  gold_dim_store                  |
|  gold_dim_customer               |
+----------------------------------+
             |
             v
       Semantic Model
             |
             v
        Power BI Report
```

---

## 1. Synthetic Data Generation

A Python-based data generator creates daily retail sales CSV files.

Each batch represents a new ingestion date and is designed to simulate realistic data engineering scenarios, including:

- New orders
- Updates to previously processed orders
- Duplicate records
- Invalid records
- Late-arriving data

Example files:

```text
sales_20260801.csv
sales_20260802.csv
sales_20260803.csv
...
```

The generated files are uploaded to the Lakehouse landing area and processed incrementally by the Fabric pipeline.

---

## 2. Landing Layer

Incoming CSV files are stored in the Lakehouse landing area.

```text
Files/
└── landing/
    └── retail_sales/
        ├── sales_20260801.csv
        ├── sales_20260802.csv
        ├── sales_20260803.csv
        └── ...
```

The landing layer preserves the source files before transformation.

The pipeline uses file metadata and control tables to determine which files should be processed.

---

## 3. Incremental Ingestion Pipeline

The Fabric Data Pipeline orchestrates incremental ingestion.

The pipeline performs the following steps:

1. Read the current processing watermark.
2. Retrieve files available in the landing directory.
3. Read the list of files already ingested into Bronze.
4. Identify files that still require processing.
5. Iterate through new files.
6. Copy each file into the Bronze table.
7. Register successfully ingested files.
8. Run Bronze-to-Silver transformation.
9. Update the pipeline watermark after successful downstream processing.

This separates two important concepts:

**File ingestion state**

and

**End-to-end pipeline processing state**

This distinction is important for reliable retry behavior.

---

## 4. Watermark Control

The table:

```text
control_pipeline_watermark
```

tracks the latest successfully processed batch.

Key fields include:

```text
pipeline_name
last_processed_date
last_processed_file
last_batch_id
status
updated_at
```

The watermark allows the pipeline to identify data newer than the last successfully completed processing cycle.

For example:

```text
last_processed_date = 2026-08-08
last_processed_file = sales_20260808.csv
status              = SUCCESS
```

Files older than or equal to the completed watermark do not need to be processed again during normal execution.

---

## 5. File-Level Idempotency

Watermark tracking alone is not sufficient for retry-safe ingestion.

Consider the following failure scenario:

```text
Copy file to Bronze
        |
        v
      SUCCESS
        |
        v
Bronze → Silver
        |
        v
      FAILED
```

Because downstream processing failed, the watermark is not advanced.

Without an additional control mechanism, rerunning the pipeline could cause the same source file to be copied into Bronze again.

To prevent this, the project uses:

```text
control_ingested_files
```

This table records files that have already been successfully physically ingested into Bronze.

Key fields include:

```text
pipeline_name
source_file
batch_id
status
ingested_at
```

Before processing a file, the pipeline checks both:

```text
File date > processing watermark
```

and:

```text
File not already registered as successfully ingested
```

Conceptually:

```text
Should Process File =
    Newer Than Watermark
    AND
    Not Already Ingested
```

This provides file-level idempotency and makes pipeline retries safer.

---

## 6. Bronze Layer

The Bronze layer stores source data with minimal transformation.

Table:

```text
bronze_retail_sales
```

In addition to the original source columns, ingestion metadata is maintained, including:

```text
_source_file
_ingestion_timestamp
_batch_id
```

These fields provide lineage between a Bronze record and the pipeline execution that ingested it.

Bronze intentionally preserves ingestion history rather than representing only the latest business state.

---

## 7. Silver Layer

The Silver layer contains validated and deduplicated retail order data.

Table:

```text
silver_retail_sales
```

The Bronze-to-Silver notebook performs:

- Schema and type normalization
- Data validation
- Invalid-record filtering
- Duplicate handling
- Derived sales calculations
- Update detection
- Latest-record selection
- Delta Lake MERGE

Because previously processed orders may arrive again with a newer `updated_at`, Silver represents the latest valid state of each order.

The business key is:

```text
order_id
```

Incoming records are compared with the existing Silver state and processed as inserts or updates.

This allows Silver to maintain one current record per order while Bronze retains ingestion history.

---

## 8. Data Quality

The pipeline includes validation logic for malformed or invalid records.

Examples include:

- Missing `order_id`
- Missing `product_id`
- Invalid quantity
- Invalid unit price
- Duplicate records

Invalid records are excluded from the curated Silver layer.

Processing metrics are captured in the audit log so that rejected and duplicate records remain operationally visible.

---

## 9. Audit Logging

Pipeline execution statistics are stored in:

```text
audit_pipeline_log
```

The audit table captures metrics such as:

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

This provides operational visibility into each incremental processing cycle.

For example, a batch may report:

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

## 10. Gold Layer

The Gold layer provides analytics-ready tables using a Star Schema.

### Fact Table

```text
gold_fact_sales
```

The fact table contains sales transactions and measures such as:

- Quantity
- Unit price
- Discount percentage
- Gross sales
- Discount amount
- Net sales

It also contains foreign keys linking each transaction to the analytical dimensions.

### Dimension Tables

```text
gold_dim_date
gold_dim_product
gold_dim_store
gold_dim_customer
```

The model follows one-to-many relationships:

```text
gold_dim_date
       1
       |
       *
gold_fact_sales


gold_dim_product
       1
       |
       *
gold_fact_sales


gold_dim_store
       1
       |
       *
gold_fact_sales


gold_dim_customer
       1
       |
       *
gold_fact_sales
```

Cross-filter direction is kept from Dimension to Fact.

---

## 11. Semantic Model

The Fabric semantic model contains:

```text
gold_fact_sales
gold_dim_date
gold_dim_product
gold_dim_store
gold_dim_customer
audit_pipeline_log
```

The Gold tables form the analytical Star Schema.

`audit_pipeline_log` remains independent from the sales Star Schema because its grain represents pipeline executions rather than business transactions.

Measures include:

### Business Metrics

- Total Net Sales
- Total Gross Sales
- Total Orders
- Units Sold
- Average Order Value
- Total Discount Amount
- Cancelled Orders
- Cancellation Rate

### Pipeline Metrics

- Successful Runs
- Rows Read
- Rows Inserted
- Rows Updated
- Rows Rejected
- Rows Duplicated

---

## 12. Power BI Reporting

The Power BI report contains three analytical views.

### Sales Overview

Provides high-level business performance metrics including:

- Net Sales
- Total Orders
- Average Order Value
- Units Sold
- Sales trends
- Product performance
- Store performance
- Payment method distribution

### Order & Customer Analysis

Focuses on:

- Cancellation behavior
- Order status
- Discounts
- Payment methods
- Top customers
- Product sales volume

### Pipeline Operations

Provides operational visibility into the data platform itself.

The page includes:

- Successful pipeline runs
- Rows read
- Rows inserted
- Rows updated
- Rows rejected
- Duplicate records
- Batch-level execution history

This allows the project to demonstrate both business analytics and data pipeline observability.

---

## 13. Retry and Idempotency Design

One of the key design goals of the platform is safe pipeline reruns.

The solution uses multiple layers of protection:

```text
Watermark
    |
    +--> Controls end-to-end processing progress

File ingestion control
    |
    +--> Prevents the same physical file from being ingested again

Delta MERGE
    |
    +--> Prevents duplicate business records in Silver
```

Together, these mechanisms address different types of duplication.

The final design therefore separates:

```text
Pipeline-level state  → Watermark
File-level state      → control_ingested_files
Record-level state    → Delta MERGE
```

rather than relying on a single watermark for all three concerns.

---

## Architecture Summary

The project demonstrates an end-to-end incremental data engineering workflow in Microsoft Fabric:

```text
Source Files
    ↓
Landing
    ↓
Incremental File Detection
    ↓
Bronze
    ↓
Data Quality + Deduplication + MERGE
    ↓
Silver
    ↓
Star Schema
    ↓
Gold
    ↓
Semantic Model
    ↓
Power BI

Supporting the pipeline:

Watermark Control
File-Level Idempotency
Batch Audit Logging
Operational Monitoring
```
