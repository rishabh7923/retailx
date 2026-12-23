# RetailX Data Engineering Pipeline

End-to-end retail data platform on AWS (**S3 + Glue PySpark + RDS PostgreSQL + Step Functions + Athena + SNS**). Start with [CHALLENGE.md](CHALLENGE.md), [DATA_DICTIONARY.md](DATA_DICTIONARY.md), [docs/architecture.md](docs/architecture.md), and [docs/submission.md](docs/submission.md).

> **Compliance note:** Uses **PostgreSQL 17.12 / PL/pgSQL** instead of the challenge's mandatory **Oracle SQL / PL/SQL** requirement per project decision.

## Architecture Overview

A single Step Functions workflow (**`retailx-daily`**) handles **both** ingestion paths via an optional `mode` parameter (`"daily"` default, or `"initial"`), reusing the same 4 Glue jobs, `retailx-control` Lambda (no business queries), PostgreSQL warehouse (`audit`, `raw`, `stage`, `quality`, `dw`), single Glue Catalog database (**`retailx_curated`**), and Athena workgroup (**`retailx-analytics`**). **No `manifest.json` and no separate Glue profiling job are used.**

- **Initial bootstrap:** `{"delivery": "YYYY-MM-DD", "mode": "initial"}` — discovers all 38 historical files under `raw/source=*/date=YYYY-MM-DD/`.
- **Daily incremental:** `{"delivery": "YYYY-MM-DD"}` (or `"mode": "daily"`) — discovers daily files under `raw/incremental/date=YYYY-MM-DD/`:

```text
DiscoverFiles (Lambda: retailx-control — lists S3 folder, requires sales.csv, pins VersionIds, acquires lease)
  → ActivityPresent? (Choice)
       ├─ Yes → FlattenActivity (Glue PySpark: retailx-customer-activity-transform) → IncrementalLoad
       └─ No  → IncrementalLoad (Glue JDBC: retailx-validate — CSV contract check + PostgreSQL deltas/validation)
  → Warehouse (Glue: retailx-warehouse — SCD Type 1 + SCD Type 2 refresh)
  → Export (Glue: retailx-export — full curated Parquet snapshot)
  → VerifyAndPublish (Lambda: retailx-control — update retailx_curated, 1-row Athena control check, prune old snapshot)
  → Unlock → SuccessNotice (SNS email)
```

[Direct raw ingestion](docs/architecture.md#direct-raw-ingestion) applies to both modes. Existing installations should pause ingestion, run `.venv/bin/python aws/db/deploy.py --migrate`, then deploy the updated validate job before resuming. The migration checks the direct path in a savepoint and only removes an empty, unused `stage.incoming`. No raw records are backfilled or deleted.

## Setup & Prerequisites

```sh
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
export AWS_DEFAULT_REGION=ap-southeast-2
```

Requires an authenticated AWS profile for account `730986603226` in Sydney (`ap-southeast-2`). Do **not** commit credentials or modify `data/raw/`.

## Running the Daily Incremental Pipeline

1. **Upload all files for the day** to `s3://retailx-landing-730986603226-ap-southeast-2/raw/incremental/date=YYYY-MM-DD/` *(0-byte S3 Console folder markers are ignored)*:

   | Filename | Required | Handling |
   |---|---|---|
   | `sales.csv` | **Yes** *(header-only OK)* | Validate & insert new `transaction_id`; blanks map to `UNKNOWN` |
   | `customers_delta.csv` | Optional | SCD Type 1 upsert on `customer_id` |
   | `stores_delta.csv` | Optional | SCD Type 1 upsert on `store_id` |
   | `suppliers_delta.csv` | Optional | SCD Type 1 upsert on `supplier_id` |
   | `products_delta.csv` | Optional | SCD Type 2 insert on `(product_id, effective_from)` |
   | `inventory_movements.csv` | Optional | Validate & insert new `movement_id` |
   | `customer_activity.jsonl` | Optional | Triggers PySpark flatten/quarantine before load |

   Unexpected filenames fail at `DiscoverFiles`; mismatched CSV headers fail at `IncrementalLoad` before any DB writes.

2. **Start & monitor the workflow** *(wait until uploads finish)*:

   ```sh
   .venv/bin/python aws/workflow/run.py YYYY-MM-DD
   .venv/bin/python aws/workflow/verify.py <execution-arn>
   ```

   If the local monitor disconnects, pass the printed execution ARN to `run.py` to resume without starting a second run.

3. **Run business queries manually in Athena:**
   Open Athena (Sydney), choose workgroup `retailx-analytics` and database **`retailx_curated`**, and run the 10 queries from [reports/analytics/athena.sql](reports/analytics/athena.sql). *(Lambda contains zero business-query code.)*

## Fresh Account Deployment Order

```sh
# 1. Local WP1 profiling
.venv/bin/python python/profile_data.py

# 2. S3 bucket & historical raw data (once per fresh account)
bash aws/setup.sh
.venv/bin/python aws/land.py 2026-12-23

# 3. RDS PostgreSQL stack & additive schema migration (schema, validation, warehouse, export grants)
.venv/bin/python aws/db/stack.py
.venv/bin/python aws/db/deploy.py --migrate

# 4. Deploy Glue jobs (activity, validate, warehouse, export)
.venv/bin/python aws/workflow/deploy_jobs.py
.venv/bin/python aws/db/run_warehouse.py
.venv/bin/python aws/analytics/run_export.py

# 5. Deploy Lambda (control.py only) & single Step Functions workflow (retailx-daily)
.venv/bin/python aws/workflow/deploy.py

# 6. Bootstrap historical data on a fresh DB (passes mode='initial')
.venv/bin/python aws/workflow/run.py --initial 2026-12-23

# 7. Run offline unit tests (22/22 passing)
.venv/bin/python -m unittest discover -s tests -v
```

*(Note: `aws/land.py` is kept for fresh historical upload; `aws/db/deploy.py --migrate` temporarily grants the RDS admin secret during migration and restores loader-only access in its `finally` block.)*

## Key Design Details

- **Warehouse grain:** One row per accepted `transaction_id` (`dw.fact_sales`), `movement_id` (`dw.fact_inventory_movement`), and `event_id` (`dw.fact_activity`).
- **Reconciliation:** Every source row keeps one disposition in `audit.outcomes`: `source_count = accepted + rejected + duplicates` (SCD1 updates are logged in `audit.delta_outcome` as `accepted`/`updated` or `duplicate`/`unchanged`).
- **Single Athena catalog & auto-prune:** `retailx-control` always updates **`retailx_curated`**, verifies the 1-row `control` check in Athena (rolling back table locations on failure), updates `curated/published.json`, and permanently deletes the previous S3 snapshot versions.
- **Notifications:** Formatted `SUCCEEDED`/`FAILED` emails are sent via SNS topic `retailx-pipeline-status` to `rishabhyadav7923@gmail.com`. No CloudWatch alarms are configured; CloudWatch execution log groups retain logs for 14 days. EventBridge Scheduler `retailx-daily` remains `DISABLED`.
- **SQL tuning (WP4):** Query 10 reduced from `1,418.929 ms` to `406.962 ms` (71.3%) — see [before.json](reports/analytics/before.json) and [after.json](reports/analytics/after.json).

## Verified Evidence

- **WP1 Investigation:** [data_quality_report.md](reports/data_quality_report.md) · [inventory.csv](reports/inventory.csv)
- **Initial Load Reconciliation:** [step4.json](reports/step4.json) · [reconciliation.csv](reports/reconciliation.csv) (`384,160 = 382,716 + 944 + 500`, net `2,141,355,216.98`)
- **Warehouse & SCD Type 2:** [warehouse.json](reports/warehouse.json) (`P00387` split Oct 16, replay changes `[0,0,0,0,0]`)
- **Analytics Results (October snapshot):** [reports/analytics/README.md](reports/analytics/README.md) · [athena.sql](reports/analytics/athena.sql) · [postgresql.sql](reports/analytics/postgresql.sql)
- **Zero-sales incremental run (`2099-02-01`):** [33160734….json](reports/workflow/33160734-a39c-44b5-aa4e-bfe008754831.json) (`SUCCEEDED`, 5m 57s, skipped PySpark)
- **Incremental sales delta (`2026-12-24`):** [2d95133d….json](reports/workflow/2d95133d-9c33-46b5-8e20-fa839d0874c1.json) (`SUCCEEDED`, 5m 07s, `10 = 4 + 4 + 2`, warehouse now `299,060` sales / `2,141,368,745.58` net, snapshot `4f6bfa0906874424`)
- **Submission & teardown guide:** [docs/submission.md](docs/submission.md)
