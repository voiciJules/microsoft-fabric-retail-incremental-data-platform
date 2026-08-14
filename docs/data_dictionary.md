# Data Dictionary

## Overview

This document describes the main datasets and metadata tables used in the **Microsoft Fabric Retail Incremental Data Platform**.

The platform follows a Medallion Architecture:

```text
Landing
   ↓
Bronze
   ↓
Silver
   ↓
Gold
   ↓
Semantic Model
   ↓
Power BI
```

Supporting control and operational tables are used for incremental processing, file-level idempotency, and pipeline monitoring.

---

# 1. Source Data

Daily retail sales data is generated as CSV files.

Example:

```text
sales_20260801.csv
sales_20260802.csv
sales_20260803.csv
...
```

Each file represents a batch of retail order records arriving on a particular ingestion day.

The synthetic generator also introduces scenarios such as:

- New orders
- Updates to existing orders
- Duplicate records
- Invalid records
- Late-arriving records

---

## Source Schema

| Column | Description |
|---|---|
| `order_id` | Unique business identifier for an order |
| `order_date` | Business date on which the order was placed |
| `customer_id` | Identifier of the customer associated with the order |
| `product_id` | Identifier of the purchased product |
| `store_id` | Identifier of the store associated with the order |
| `quantity` | Number of units ordered |
| `unit_price` | Price per unit |
| `discount_pct` | Discount percentage applied to the order |
| `payment_method` | Payment method used for the order |
| `order_status` | Current order status, such as Completed or Cancelled |
| `updated_at` | Timestamp representing when the source record was created or most recently updated |

---

# 2. Bronze Layer

## `bronze_retail_sales`

### Purpose

Stores ingested source records with minimal transformation.

The Bronze layer preserves source-level history and adds ingestion metadata for traceability.

Unlike Silver, Bronze may contain:

- Multiple versions of the same `order_id`
- Duplicate source records
- Invalid records
- Records from multiple ingestion batches

### Grain

One row per ingested source record.

### Columns

| Column | Description |
|---|---|
| `order_id` | Source order identifier |
| `order_date` | Business date of the order |
| `customer_id` | Source customer identifier |
| `product_id` | Source product identifier |
| `store_id` | Source store identifier |
| `quantity` | Quantity purchased |
| `unit_price` | Unit price |
| `discount_pct` | Discount percentage |
| `payment_method` | Payment method |
| `order_status` | Order status |
| `updated_at` | Source record update timestamp |
| `_source_file` | Name of the CSV file from which the record was ingested |
| `_ingestion_timestamp` | Timestamp when the record was ingested into Bronze |
| `_batch_id` | Identifier of the pipeline execution that ingested the record |

### Key Design Note

`order_id` is **not unique in Bronze**.

An order can appear multiple times when an updated version arrives in a later batch.

Bronze therefore represents ingestion history rather than the latest business state.

---

# 3. Silver Layer

## `silver_retail_sales`

### Purpose

Stores validated, deduplicated, and standardized retail order data.

Silver represents the latest valid state of each order.

The Bronze-to-Silver transformation performs:

- Data type normalization
- Data quality validation
- Invalid-record filtering
- Duplicate handling
- Latest-record selection
- Insert/update detection
- Derived sales calculations
- Delta Lake MERGE

### Grain

One row per unique `order_id`.

### Business Key

```text
order_id
```

### Columns

| Column | Description |
|---|---|
| `order_id` | Unique business identifier for the order |
| `order_date` | Business date of the order |
| `customer_id` | Customer identifier |
| `product_id` | Product identifier |
| `store_id` | Store identifier |
| `quantity` | Validated quantity purchased |
| `unit_price` | Validated unit price |
| `discount_pct` | Discount percentage applied |
| `payment_method` | Payment method used |
| `order_status` | Latest order status |
| `updated_at` | Timestamp of the latest source version of the order |
| `gross_sales` | Sales amount before discount |
| `discount_amount` | Monetary value of the applied discount |
| `net_sales` | Sales amount after discount |
| `_source_file` | Source file containing the latest accepted version |
| `_batch_id` | Batch that processed the latest accepted version |

---

## Derived Sales Columns

### `gross_sales`

Calculated as:

```text
quantity × unit_price
```

Represents sales before discount.

---

### `discount_amount`

Calculated as:

```text
gross_sales × discount_pct
```

Represents the monetary value of the discount.

---

### `net_sales`

Calculated as:

```text
gross_sales - discount_amount
```

Represents sales after applying the discount.

---

# 4. Gold Layer

The Gold layer provides analytics-ready data organized as a Star Schema.

```text
                gold_dim_date
                     |
                     |
gold_dim_product -- gold_fact_sales -- gold_dim_store
                     |
                     |
              gold_dim_customer
```

The Gold layer is used by the Fabric semantic model and Power BI report.

---

# 4.1 `gold_fact_sales`

### Purpose

Primary analytical fact table containing retail sales transactions and measures.

### Grain

One row per unique order.

### Columns

| Column | Description |
|---|---|
| `order_id` | Business identifier of the order |
| `date_key` | Foreign key to `gold_dim_date` |
| `product_key` | Foreign key to `gold_dim_product` |
| `store_key` | Foreign key to `gold_dim_store` |
| `customer_key` | Foreign key to `gold_dim_customer` |
| `quantity` | Quantity purchased |
| `unit_price` | Unit price |
| `discount_pct` | Discount percentage |
| `gross_sales` | Sales before discount |
| `discount_amount` | Monetary discount amount |
| `net_sales` | Sales after discount |
| `payment_method` | Payment method used |
| `order_status` | Current order status |
| `updated_at` | Timestamp of the latest source update |
| `_source_file` | Source file associated with the latest accepted record |
| `_batch_id` | Batch associated with the latest accepted record |

---

# 4.2 `gold_dim_date`

### Purpose

Provides calendar attributes for time-based analysis.

### Grain

One row per calendar date.

### Key

```text
date_key
```

### Columns

| Column | Description |
|---|---|
| `date` | Calendar date |
| `date_key` | Integer date key in `yyyyMMdd` format |
| `year` | Calendar year |
| `quarter` | Calendar quarter |
| `month_number` | Numeric month |
| `month_name` | Name of the month |
| `day_of_month` | Day number within the month |
| `day_name` | Name of the day |
| `week_number` | Week number of the year |
| `year_month` | Year-month value in `yyyy-MM` format |

### Example

```text
date       = 2026-08-08
date_key   = 20260808
year       = 2026
quarter    = 3
month      = August
year_month = 2026-08
```

---

# 4.3 `gold_dim_product`

### Purpose

Provides the product dimension used for product-level analysis.

### Grain

One row per product.

### Key

```text
product_key
```

### Columns

| Column | Description |
|---|---|
| `product_key` | Surrogate key used by the fact table |
| `product_id` | Source-system product identifier |

---

# 4.4 `gold_dim_store`

### Purpose

Provides the store dimension used for store-level analysis.

### Grain

One row per store.

### Key

```text
store_key
```

### Columns

| Column | Description |
|---|---|
| `store_key` | Surrogate key used by the fact table |
| `store_id` | Source-system store identifier |

---

# 4.5 `gold_dim_customer`

### Purpose

Provides the customer dimension used for customer-level analysis.

### Grain

One row per customer.

### Key

```text
customer_key
```

### Columns

| Column | Description |
|---|---|
| `customer_key` | Surrogate key used by the fact table |
| `customer_id` | Source-system customer identifier |

---

# 5. Pipeline Control Tables

The platform maintains separate metadata tables for pipeline-level and file-level processing state.

This allows the architecture to distinguish between:

```text
Pipeline-level state
File-level state
Record-level state
```

---

# 5.1 `control_pipeline_watermark`

### Purpose

Tracks the latest successfully completed processing position for the incremental pipeline.

The watermark represents **end-to-end pipeline progress**.

It is updated only after the required processing for a batch has completed successfully.

### Grain

One row per pipeline.

### Key

```text
pipeline_name
```

### Columns

| Column | Description |
|---|---|
| `pipeline_name` | Unique name of the pipeline |
| `last_processed_date` | Latest successfully processed business/file date |
| `last_processed_file` | Latest successfully processed source file |
| `last_batch_id` | Batch ID associated with the latest successful processing cycle |
| `status` | Current processing status |
| `updated_at` | Timestamp when the watermark was last updated |

### Example

```text
pipeline_name       = retail_sales_incremental
last_processed_date = 2026-08-08
last_processed_file = sales_20260808.csv
status              = SUCCESS
```

---

# 5.2 `control_ingested_files`

### Purpose

Tracks files that have already been successfully ingested into Bronze.

This table provides **file-level idempotency**.

It prevents a source file from being physically copied into Bronze multiple times when a downstream processing step fails before the main watermark is advanced.

### Grain

One row per successfully ingested source file per pipeline.

### Logical Key

```text
pipeline_name + source_file
```

### Columns

| Column | Description |
|---|---|
| `pipeline_name` | Pipeline responsible for ingesting the file |
| `source_file` | Name of the successfully ingested source file |
| `batch_id` | Pipeline run that ingested the file |
| `status` | File ingestion status |
| `ingested_at` | Timestamp when the file was successfully ingested |

### Example

```text
pipeline_name = retail_sales_incremental
source_file   = sales_20260808.csv
status        = SUCCESS
```

---

# 6. Audit Table

## `audit_pipeline_log`

### Purpose

Stores operational metrics produced during incremental processing.

The audit log provides visibility into how each batch was processed and supports pipeline monitoring and troubleshooting.

### Grain

One row per audited pipeline processing cycle.

### Columns

| Column | Description |
|---|---|
| `batch_id` | Unique identifier for the pipeline execution |
| `pipeline_name` | Name of the pipeline |
| `source_file` | Source file associated with the processing cycle |
| `start_time` | Processing start timestamp |
| `end_time` | Processing completion timestamp |
| `rows_read` | Number of source records evaluated |
| `rows_inserted` | Number of new records inserted |
| `rows_updated` | Number of existing records updated |
| `rows_rejected` | Number of records rejected by data-quality rules |
| `rows_duplicates` | Number of duplicate records detected |
| `status` | Processing status |
| `error_message` | Error information when processing fails |

### Example

```text
source_file     = sales_20260806.csv
rows_read       = 520
rows_inserted   = 500
rows_updated    = 20
rows_rejected   = 0
rows_duplicates = 0
status          = SUCCESS
```

---

# 7. Data Quality Rules

The Silver transformation applies validation before records are accepted into the curated dataset.

Examples of invalid conditions include:

| Validation | Description |
|---|---|
| Missing `order_id` | Order cannot be uniquely identified |
| Missing `product_id` | Product reference is unavailable |
| Invalid `quantity` | Quantity must represent a valid positive purchase quantity |
| Invalid `unit_price` | Unit price must represent a valid positive price |
| Duplicate record | Duplicate source records are removed before Silver processing |

Records that fail validation are excluded from the curated Silver layer.

Rejected and duplicate counts are captured in `audit_pipeline_log`.

---

# 8. Incremental Processing Keys

Different identifiers serve different purposes throughout the platform.

| Key | Layer | Purpose |
|---|---|---|
| `source_file` | Landing / Bronze | Identifies the physical input file |
| `_batch_id` | Bronze / Silver | Identifies the ingestion pipeline execution |
| `order_id` | Silver | Business key used for record-level MERGE |
| `date_key` | Gold | Foreign key to Date dimension |
| `product_key` | Gold | Foreign key to Product dimension |
| `store_key` | Gold | Foreign key to Store dimension |
| `customer_key` | Gold | Foreign key to Customer dimension |
| `pipeline_name` | Control | Identifies the incremental pipeline |

---

# 9. State Management

The platform uses three different mechanisms to manage processing state.

| State Level | Mechanism | Purpose |
|---|---|---|
| Pipeline | `control_pipeline_watermark` | Tracks end-to-end processing progress |
| File | `control_ingested_files` | Prevents repeated physical file ingestion |
| Record | Delta MERGE using `order_id` | Maintains the latest valid business record |

This separation is important because each mechanism solves a different problem.

For example, a source file may have been successfully copied to Bronze even if the downstream Silver transformation fails.

In that situation:

```text
File state     = successfully ingested
Pipeline state = not fully completed
```

The file-level control table prevents the Bronze ingestion from being repeated, while the pipeline watermark remains unchanged until downstream processing succeeds.

---

# 10. Analytical Relationships

The Power BI semantic model uses the following Star Schema relationships:

| Dimension | Dimension Key | Fact Key | Cardinality |
|---|---|---|---|
| `gold_dim_date` | `date_key` | `gold_fact_sales.date_key` | 1:* |
| `gold_dim_product` | `product_key` | `gold_fact_sales.product_key` | 1:* |
| `gold_dim_store` | `store_key` | `gold_fact_sales.store_key` | 1:* |
| `gold_dim_customer` | `customer_key` | `gold_fact_sales.customer_key` | 1:* |

Cross-filter direction is:

```text
Dimension → Fact
```

The `audit_pipeline_log` table remains independent because its grain represents pipeline executions rather than retail transactions.

---

# 11. Semantic Model Measures

## Business Measures

The semantic model includes measures such as:

```text
Total Net Sales
Total Gross Sales
Total Orders
Units Sold
Average Order Value
Total Discount Amount
Cancelled Orders
Cancellation Rate %
```

These measures are calculated from `gold_fact_sales`.

---

## Pipeline Measures

Operational measures include:

```text
Successful Runs
Rows Read
Rows Inserted
Rows Updated
Rows Rejected
Rows Duplicated
```

These measures are calculated from `audit_pipeline_log`.

---

# Summary

The data model separates raw ingestion history, curated business state, analytical serving, and operational metadata.

```text
Landing Files
      ↓
bronze_retail_sales
      ↓
silver_retail_sales
      ↓
Gold Star Schema
      ↓
Semantic Model
      ↓
Power BI

Supporting metadata:

control_pipeline_watermark
control_ingested_files
audit_pipeline_log
```

This separation allows the platform to support incremental ingestion, traceability, retry-safe processing, record-level updates, data-quality monitoring, and business analytics within the same Microsoft Fabric solution.