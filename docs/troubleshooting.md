# Troubleshooting & Engineering Decisions

## Overview

While building this project, several issues appeared that required changes not only to the code but also to the pipeline design.

This document records the most important problems encountered, their root causes, the solutions implemented, and the engineering lessons learned.

The most significant issue involved retry behavior after a partial pipeline failure. Resolving that issue led to the introduction of file-level ingestion tracking in addition to the existing watermark mechanism.

---

# 1. Duplicate Bronze Ingestion After a Downstream Failure

## Problem

During incremental processing, a source file was successfully copied into the Bronze table.

However, a downstream Bronze-to-Silver notebook subsequently failed.

The execution flow was effectively:

```text
New Source File
      ↓
Copy to Bronze
      ↓
SUCCESS
      ↓
Bronze → Silver
      ↓
FAILED
      ↓
Watermark was NOT updated
```

Because the pipeline watermark was designed to advance only after successful downstream processing, it correctly remained at the previous successful date.

However, this created an unexpected retry problem.

When the pipeline was executed again, the same file still appeared to be newer than the watermark.

As a result, the file could be copied into Bronze again.

Conceptually:

```text
Watermark = Day 5

Day 6 file
    ↓
Copied to Bronze successfully
    ↓
Silver processing fails
    ↓
Watermark remains Day 5
    ↓
Pipeline rerun
    ↓
Day 6 > Day 5
    ↓
Day 6 appears NEW again
    ↓
Duplicate Bronze ingestion
```

---

## Root Cause

The original architecture relied on a single watermark to represent processing state.

The watermark answered the question:

> What is the latest batch that completed the end-to-end processing successfully?

It did **not** answer a different question:

> Has this physical source file already been successfully copied into Bronze?

Those are two separate states.

A source file can be successfully ingested even when the complete pipeline run has not yet succeeded.

Therefore, using only the pipeline watermark could not guarantee file-level idempotency.

---

## Solution

A second control table was introduced:

```text
control_ingested_files
```

This table tracks source files that have already been successfully copied into Bronze.

Example:

```text
pipeline_name
source_file
batch_id
status
ingested_at
```

After a Bronze copy succeeds, the pipeline registers the file in this table.

The pipeline now evaluates two conditions before ingesting a source file:

```text
File date > pipeline watermark
```

AND

```text
File has not already been successfully ingested
```

Conceptually:

```text
Should Process File =
    Newer Than Watermark
    AND
    Not Already Ingested
```

The revised pipeline flow became:

```text
Lookup Watermark
        ↓
Get Landing Files
        ↓
Lookup Ingested Files
        ↓
Filter Files To Process
        ↓
ForEach New File
        ↓
Copy to Bronze
        ↓
Register Ingested File
        ↓
Bronze → Silver
        ↓
Update Watermark
```

---

## Validation

The solution was tested by rerunning the pipeline without adding a new source file.

Before rerun:

```text
Bronze rows        = 5969
Silver rows        = 5370
Ingested files     = 8
Watermark           = 2026-08-08
```

After rerun:

```text
Bronze rows        = 5969
Silver rows        = 5370
Ingested files     = 8
Watermark           = 2026-08-08
```

No additional records were inserted.

This confirmed that repeated pipeline execution did not change the processed state when no new data was available.

---

## Engineering Lesson

This issue demonstrated that **watermarking and idempotency are related but different concerns**.

The final design separates three processing states:

```text
Pipeline-level state
        ↓
control_pipeline_watermark


File-level state
        ↓
control_ingested_files


Record-level state
        ↓
Delta MERGE using order_id
```

Each mechanism solves a different problem.

The watermark tracks end-to-end progress.

The file control table prevents repeated physical ingestion.

Delta MERGE prevents duplicate business records and maintains the latest state in Silver.

---

# 2. Retrieving the Last File from a Filter Result

## Problem

The pipeline needed to determine the last successfully processed file after processing multiple incremental files.

An initial approach attempted to use a pipeline expression based on:

```text
last(...)
```

and then directly access a property from the returned object.

However, the Fabric expression editor did not reliably process the object/property access pattern in this context.

---

## Initial Design

The intended logic was conceptually similar to:

```text
last(FilterOutput).name
```

The goal was to obtain the filename of the final item processed by the `ForEach`.

This became difficult to maintain and produced expression errors.

---

## Solution

Instead of trying to derive the final file from the complete Filter output, the pipeline was changed to explicitly track the currently processed file.

A pipeline variable was introduced:

```text
var_last_processed_file
```

Inside the sequential `ForEach`, the variable is updated using:

```text
@item().name
```

Because the `ForEach` runs sequentially, the value remaining after the final iteration represents the last processed file.

The resulting pattern is:

```text
ForEach New Sales File
        ↓
Process current file
        ↓
Set Last Processed File
        ↓
@item().name
```

After the loop completes, the variable is passed to the watermark update process.

---

## Engineering Lesson

Explicit state tracking was easier to understand and troubleshoot than a complex expression attempting to derive state from a nested activity output.

This also made the pipeline visually clearer.

---

# 3. PySpark Could Not Infer the Audit DataFrame Schema

## Problem

While creating an audit record using:

```python
spark.createDataFrame(
    audit_record,
    audit_columns
)
```

PySpark returned:

```text
PySparkValueError:
[CANNOT_DETERMINE_TYPE]
Some of types cannot be determined after inferring.
```

The audit record contained fields such as:

```python
None
```

including nullable fields such as `source_file` or `error_message`.

---

## Root Cause

When a DataFrame is created from Python values without an explicit schema, Spark attempts to infer the datatype of each column.

If a column contains only:

```python
None
```

Spark does not have enough information to determine the intended datatype.

For example, Spark cannot know whether:

```text
None
```

should represent:

```text
StringType
TimestampType
IntegerType
```

or another datatype.

---

## Solution

Instead of relying on schema inference, the audit record was created using an explicit schema compatible with the target audit table.

This ensures that nullable fields have known datatypes even when their current value is `None`.

The same pattern was later used when creating records for control tables.

---

## Engineering Lesson

For operational metadata and control tables, explicit schemas are preferable to automatic schema inference.

These tables often contain nullable fields, and their structure should remain predictable across pipeline executions.

---

# 4. Incorrect Insert and Update Metrics During Reruns

## Problem

During testing, an audit record returned:

```text
rows_read       = 520
rows_inserted   = 0
rows_updated    = 0
rows_rejected   = 0
rows_duplicates = 0
status          = SUCCESS
```

However, the expected behavior for the batch was:

```text
rows_read       = 520
rows_inserted   = 500
rows_updated    = 20
```

The Silver table itself contained the expected records, indicating that the transformation worked but the audit calculations did not correctly represent the operation.

---

## Root Cause

Insert/update metrics were being calculated using the Silver table after the MERGE had already completed.

At that point, the target table already contained the newly inserted and updated records.

Therefore, comparing the incoming batch against the post-MERGE state could no longer determine which records had originally been inserts and which had been updates.

Conceptually:

```text
Incoming Batch
      ↓
MERGE into Silver
      ↓
Silver now contains incoming state
      ↓
Calculate insert/update classification
      ↓
Too late to identify original differences
```

---

## Solution

Insert and update classification was moved **before the MERGE operation**.

The incoming valid dataset is compared against the current Silver state before any modifications occur.

Conceptually:

```text
Existing Silver State
        +
Incoming Valid Batch
        ↓
Compare BEFORE MERGE
        ↓
Determine:
    rows_inserted
    rows_updated
        ↓
MERGE
        ↓
Write audit metrics
```

This allows the audit log to correctly capture the effect of each incremental batch.

---

## Engineering Lesson

Operational metrics must be calculated at the correct point in the processing lifecycle.

Once the target state has been modified, information about the original difference between source and target may be lost.

---

# 5. Handling Updates to Existing Orders

## Problem

The synthetic dataset intentionally includes updates to previously processed orders.

For example, an order originally ingested on Day 1 or Day 2 may appear again on Day 3 with:

```text
Same order_id
Different quantity or status
Newer updated_at
```

Simply appending all records into Silver would therefore create multiple business records for the same order.

---

## Solution

The Silver layer uses:

```text
order_id
```

as the business key.

Incoming records are deduplicated and compared using `updated_at`.

The latest valid version of an order is then applied using Delta Lake MERGE.

Conceptually:

```text
Bronze History

ORD000100 - updated_at Day 1
ORD000100 - updated_at Day 3
        ↓
Select latest valid version
        ↓
Delta MERGE
        ↓
Silver

ORD000100 - latest state only
```

This creates a clear separation between the two layers:

```text
Bronze
→ ingestion history

Silver
→ latest curated business state
```

---

## Engineering Lesson

Duplicate ingestion records and business-record updates are different problems.

A repeated `order_id` does not automatically represent a duplicate.

It may represent a legitimate update.

Therefore, the pipeline considers both:

```text
Business key
+
Update timestamp
```

when determining the current state.

---

# 6. Duplicate and Invalid Records in the Source

## Problem

The synthetic generator intentionally created problematic records to test the pipeline.

These included:

```text
Duplicate rows
Missing order_id
Missing product_id
Negative quantity
Negative unit price
```

Allowing these records directly into Silver would reduce the reliability of downstream analytics.

---

## Solution

Data-quality validation was applied during Bronze-to-Silver transformation.

Records that fail required business rules are excluded from the curated Silver dataset.

Duplicate records are also identified before applying the final Silver MERGE.

The pipeline records the results through audit metrics:

```text
rows_read
rows_inserted
rows_updated
rows_rejected
rows_duplicates
```

This means problematic records are removed from the curated analytical dataset while remaining visible from an operational monitoring perspective.

---

## Engineering Lesson

Data quality should not only remove invalid data.

It should also provide visibility into **how much data was rejected and why processing outcomes changed**.

For that reason, validation and audit logging were designed together.

---

# 7. Late-Arriving Data

## Scenario

The generated dataset includes late-arriving records.

For example, a file ingested on Day 5 may contain an order whose:

```text
order_date = Day 1
```

while:

```text
updated_at / ingestion date = Day 5
```

Filtering incremental data only by `order_date` could incorrectly exclude this record.

---

## Design

The architecture distinguishes between:

```text
Business event date
```

and:

```text
Ingestion / processing state
```

The pipeline determines which files need processing using file-level ingestion metadata and control state rather than assuming that every record's business date matches its arrival date.

This allows older business events arriving in newer batches to still be processed.

---

## Engineering Lesson

Business dates and ingestion dates serve different purposes.

Incremental ingestion should not automatically assume:

```text
event date = arrival date
```

especially when late-arriving data is possible.

---

# 8. Why the Pipeline Uses Both Watermark and File Tracking

During the initial design, the watermark appeared sufficient for incremental ingestion.

After testing partial failure scenarios, the architecture evolved.

The final responsibilities are:

| Mechanism | Responsibility |
|---|---|
| `control_pipeline_watermark` | Tracks latest successful end-to-end processing position |
| `control_ingested_files` | Tracks physical files already loaded into Bronze |
| Delta MERGE | Maintains record-level idempotency/current state in Silver |
| `audit_pipeline_log` | Records operational processing metrics |

This results in a more robust state-management model:

```text
                Incremental Platform
                       |
        +--------------+--------------+
        |              |              |
        v              v              v
 Pipeline State    File State     Record State
        |              |              |
        v              v              v
   Watermark      Ingested File    Delta MERGE
                    Control
```

---

# 9. Final Retry-Safe Processing Pattern

The final pipeline design can be summarized as:

```text
Landing Files
      ↓
Lookup Watermark
      ↓
Get Landing Files
      ↓
Lookup Already Ingested Files
      ↓
Filter Files To Process
      ↓
ForEach File
      ↓
Copy to Bronze
      ↓
Register Successful File Ingestion
      ↓
Bronze → Silver
      ↓
Data Quality
      ↓
Deduplication
      ↓
Insert / Update Detection
      ↓
Delta MERGE
      ↓
Audit Logging
      ↓
Update Pipeline Watermark
```

The design provides protection at multiple levels:

```text
File rerun
    → control_ingested_files

Record rerun
    → Delta MERGE

Pipeline progress
    → control_pipeline_watermark

Operational visibility
    → audit_pipeline_log
```

---

# Key Takeaways

The most important lesson from this project was that building an incremental pipeline involves more than filtering data based on a date.

A reliable incremental architecture needs to consider:

- What happens when only part of a pipeline succeeds?
- How should reruns behave?
- How can physical file ingestion be distinguished from end-to-end processing?
- How should existing business records be updated?
- How should duplicate and invalid records be handled?
- How can processing outcomes be monitored?
- How should late-arriving records be handled?

The project initially used a simpler watermark-based approach, but testing exposed a retry scenario that could duplicate Bronze ingestion.

Instead of treating the issue only as a one-time error, the pipeline architecture was changed to introduce explicit file-level state tracking.

That evolution resulted in a clearer separation between:

```text
Pipeline-level state
File-level state
Record-level state
```

and made the final solution more resilient, observable, and easier to reason about.