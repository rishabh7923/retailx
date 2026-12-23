# RETAILX — Enterprise Data Engineering Challenge
**Six-hour industry simulation | Teams of 3–4 | 100 marks | Extreme difficulty**

## Business brief
RetailX operates 30 stores across six Indian cities and sells through physical stores, web and mobile channels. Its operational systems export daily transaction files, master data, inventory movements and nested customer-activity events. Executives report inconsistent revenue, inventory mismatches, delayed reporting and unreliable customer metrics. Your team has been engaged as a data engineering squad to deliver a trustworthy, repeatable data platform.

## Your mission
Build a working end-to-end pipeline that ingests the supplied source data, profiles and validates it, loads Oracle staging and warehouse structures, processes semi-structured events, publishes curated data to AWS, orchestrates a repeatable daily run and proves that reruns and failures do not corrupt prior results.

## Rules
1. Oracle SQL and PL/SQL are mandatory for relational ingestion, validation, warehouse loading and database-side automation.
2. Python/Pandas may be used for profiling, file orchestration and permitted transformations. PySpark must be used for at least one meaningful transformation.
3. AWS must be used for cloud storage and at least one working automated processing/orchestration path.
4. Do not edit raw source files manually.
5. Keep credentials out of source code and Git history.
6. Every source row must be accounted for as accepted, rejected, or explicitly quarantined with a reason. No silent drops.
7. Your solution must be rerunnable. Reprocessing a source file must not duplicate business facts.
8. GenAI/Bedrock and Redshift are optional extensions, not prerequisites for the core score.
9. Choose either one AWS account per team or individual AWS accounts per student. Document the choice, ownership, IAM design, least-privilege controls, billing alerts and cleanup plan. Either choice is acceptable if implemented safely.

## Data supplied
- Daily sales CSV files for October 2026 (approximately 300,500 source rows including deliberate duplicates).
- customers.csv, products.csv, stores.csv, suppliers.csv.
- products_update_20261016.csv with product attribute changes effective 16 October.
- inventory_movements.csv (50,000 rows).
- customer_activity.jsonl (20,000 nested JSON events).
- A data dictionary is provided separately. It intentionally does not identify every defect.

## Work packages and acceptance criteria

### WP1 — Data investigation (15 marks)
- Inventory all source files; record size, row count, columns, inferred types and null rates.
- Identify at least eight distinct quality issues with examples and impact.
- Define business keys, event grain and source-to-target lineage.
- Produce a data-quality report; do not modify source files.

### WP2 — Oracle ingestion and quality controls (15 marks)
- Create immutable raw landing tables with source filename, ingestion timestamp and batch ID.
- Create typed staging tables.
- Validate date, numeric, domain and referential integrity rules.
- Route invalid rows to reject tables with reason codes and original payload.
- Demonstrate source_count = accepted_count + rejected_count + duplicate_quarantined_count (explain any mutually exclusive classification).
- Use SQL/PLSQL for database-side processing.

### WP3 — Warehouse and historical correctness (15 marks)
- Define grain in one sentence.
- Build a star schema with fact_sales and conformed dimensions for date, customer, product, store and channel/payment where appropriate.
- Implement product history using SCD Type 2 for the 16 October update. Preserve historical category/price.
- Handle unknown dimension members explicitly.
- Reconcile fact revenue to accepted staging revenue within a documented tolerance (prefer exact decimal arithmetic).

### WP4 — Advanced SQL analytics (10 marks)
Write and validate queries for:
1. Revenue by city and month.
2. Top three products per store by net revenue.
3. Month/day revenue trend and running totals.
4. Customers above their city average spend.
5. Repeat customers with more than five bills.
6. Revenue by quarter and city with subtotals and grand total.
7. Product-category revenue pivoted by city.
8. Stores with no sales on one or more dates in the supplied calendar.
9. Inventory on-hand by store/product and negative-stock exceptions.
10. Identify the second-highest revenue product without FETCH FIRST or ROWNUM.
Tune one slow query and submit before/after execution plans.

### WP5 — Python and PySpark engineering (15 marks)
- Build a parameterized ingestion/validation runner with structured logging.
- Use Pandas for profiling or controlled small-data validation, not as a substitute for Oracle quality rules.
- Use PySpark for nested JSON flattening and/or large-file transformation.
- Make processing idempotent using batch/file identity and deterministic keys.
- Include unit tests for at least five validation rules.

### WP6 — AWS deployment and orchestration (15 marks)
- Upload raw data to S3 using a clear partitioned prefix convention.
- Create a Glue Catalog database/table or equivalent catalog metadata.
- Run an Athena query against a curated dataset.
- Implement a Lambda-triggered workflow or a documented executable Step Functions state machine.
- Capture execution status and errors in CloudWatch.
- Demonstrate a successful run and a controlled failure/recovery.
- Submit an IAM policy rationale and cost-control/cleanup evidence.

### WP7 — Reliability, reconciliation and incident response (10 marks)
At the incident checkpoint, the evaluator will issue a new source file with a schema variation or a duplicate batch. Your pipeline must:
- detect and log the change;
- avoid silently corrupting the target;
- preserve already committed data;
- support safe retry or quarantine;
- produce a reconciliation report.

### WP8 — Documentation and viva (5 marks)
- README with architecture, grain, setup, assumptions and run instructions.
- SQL/Python/AWS scripts in execution order.
- Screenshots or logs showing ingestion, rerun, reconciliation and cloud execution.
- Every team member must explain their contribution and one design trade-off.

## Six-hour event schedule
09:00–09:20 briefing and architecture
09:20–10:10 profiling and quality investigation
10:10–11:00 Oracle raw/staging/reject implementation
11:00–12:00 dimensional warehouse and SCD2
12:00–12:40 Python/PySpark
12:40–13:20 AWS deployment and orchestration
13:20–13:40 injected incident and recovery
13:40–14:00 final validation and submission

The schedule includes a 20-minute break; actual engineering time is approximately 5h40m.

## Submission
One GitHub repository per team, plus a 5-minute technical demo and panel viva. The evaluator may run hidden tests. A visually polished dashboard cannot compensate for lost records, incorrect historical facts, unsafe credentials or non-idempotent loads.
