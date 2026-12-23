# RetailX Hackathon Submission Guide (WP1–WP8)

> **Compliance note:** Per team architecture decision, this implementation uses **Amazon RDS PostgreSQL 17.12 and PL/pgSQL** instead of the challenge's mandatory **Oracle SQL and PL/SQL** requirement. Confirm evaluator acceptance before scoring.

## 1. Work Package Summary

| Work Package | Status | Evidence |
|---|---|---|
| WP1 — Data investigation | Complete | [profile_data.py](../python/profile_data.py), [inventory.csv](../reports/inventory.csv), [data_quality_report.md](../reports/data_quality_report.md) (38 files, 384,160 rows, 10 overlapping issues) |
| WP2 — Ingestion & validation | Complete | [schema.sql](../aws/db/schema.sql), [validation.sql](../aws/db/validation.sql), [step4.json](../reports/step4.json), [reconciliation.csv](../reports/reconciliation.csv) — initial batch `384,160 = 382,716 accepted + 944 rejected + 500 duplicates` |
| WP3 — Warehouse & SCD Type 1/2 | Complete | [warehouse.sql](../aws/db/warehouse.sql), [warehouse.json](../reports/warehouse.json) — 7 dims, 3 facts, SCD Type 1 upserts (`customers`, `stores`, `suppliers`), SCD Type 2 product history (`P00387`, 180 updates / 1,380 versions), `0.00` net diff |
| WP4 — Advanced SQL analytics | Complete | [athena.sql](../reports/analytics/athena.sql), [postgresql.sql](../reports/analytics/postgresql.sql), [analytics README](../reports/analytics/README.md), [before.json](../reports/analytics/before.json) → [after.json](../reports/analytics/after.json) (Q10: `1,418.929 ms → 406.962 ms`, 71.3% faster) |
| WP5 — Python & PySpark engineering | Complete | [ingest.py](../aws/db/ingest.py), [activity.py](../aws/glue/activity.py), [test_workflow.py](../tests/test_workflow.py) (17 tests), [test_validation.py](../tests/test_validation.py) (5 tests) — **22/22 passing** |
| WP6 — AWS deployment & orchestration | Complete | Single Step Functions **`retailx-daily`** with `mode` parameter (`"daily"` default for `raw/incremental/date=.../`, `"initial"` for `raw/source=*/date=.../`), no manifest, no profiling job, conditional PySpark `Choice` state, Lambda `retailx-control` (no business queries), single Glue DB `retailx_curated`, auto-prune old snapshot, SNS email `rishabhyadav7923@gmail.com` |
| WP7 — Reliability & incident response | Complete | Idempotent replays, schema contract checks, missing-folder failure (`274cbacb-4c63-457f-971c-c55fbc710fbc`), header-only zero-sales test (`33160734-a39c-44b5-aa4e-bfe008754831`), synthetic sales delta test (`2d95133d-9c33-46b5-8e20-fa839d0874c1`) |
| WP8 — Documentation & viva | Complete | [README.md](../README.md), [architecture.md](architecture.md), this guide, PNG/SVG diagrams |

## 2. Verified Live AWS Execution Evidence

Account: `730986603226` | Region: `ap-southeast-2` (Sydney) | Bucket: `retailx-landing-730986603226-ap-southeast-2`

| Scenario | Identifier | Outcome | Evidence |
|---|---|---|---|
| Missing incremental folder (`2000-01-01`) | `retailx-daily:274cbacb-4c63-457f-971c-c55fbc710fbc` | `FAILED` cleanly at `DiscoverFiles` — 0 Glue jobs started, SNS email sent | Live AWS run |
| Zero-sales day (`2099-02-01`, header-only `sales.csv`, no activity) | `retailx-daily:33160734-a39c-44b5-aa4e-bfe008754831` | `SUCCEEDED` (**5m 57s**) — 3 Glue jobs (`validate` 55s, `warehouse` 84s, `export` 92s), skipped PySpark, 44 CloudWatch events, SNS sent, `retailx_curated` updated, 17 old snapshot versions auto-pruned, historical net unchanged (`2,141,355,216.98`) | [33160734….json](../reports/workflow/33160734-a39c-44b5-aa4e-bfe008754831.json) |
| Incremental sales delta (`2026-12-24`, 10 synthetic rows) | `retailx-daily:2d95133d-9c33-46b5-8e20-fa839d0874c1` | `SUCCEEDED` (**5m 07s**) — `10 = 4 accepted + 4 rejected + 2 duplicates`, sales `299,056 → 299,060`, unknown-customer sales `249 → 250`, net `2,141,355,216.98 → 2,141,368,745.58`, snapshot `4f6bfa0906874424`, 17 old snapshot versions auto-pruned, 44 CloudWatch events, SNS sent | [2d95133d….json](../reports/workflow/2d95133d-9c33-46b5-8e20-fa839d0874c1.json) |
| Historical mode missing-date (`2000-01-01`, `mode: "initial"`) | `retailx-daily:be7dc492-61fa-4b1b-8a18-2dd4060240f0` | `FAILED` cleanly at `DiscoverFiles` (`No historical files found for date=2000-01-01 under raw/source=*/`) — 0 Glue jobs started, SNS email sent; read-only discovery verified all 38 historical files for `2026-12-23` | Live AWS run |
| SNS email notifications | `retailx-pipeline-status` | Confirmed subscription for `rishabhyadav7923@gmail.com`; formatted `SUCCEEDED`/`FAILED` messages with `Mode` field | AWS Console / SNS |

## 3. Execution Order

Run from the repository root with Python 3.11 (`.venv`) and authenticated AWS CLI (`ap-southeast-2`):

1. **Local WP1 investigation:** `.venv/bin/python python/profile_data.py`
2. **S3 bucket & historical raw upload (fresh account only):** `bash aws/setup.sh`, then `.venv/bin/python aws/land.py 2026-12-23`
3. **RDS infrastructure & schema migration:** `.venv/bin/python aws/db/stack.py`, then `.venv/bin/python aws/db/deploy.py --migrate` (applies `schema.sql`, `validation.sql`, `warehouse.sql`, `export_access.sql` and restores loader-only IAM on exit)
4. **Deploy Glue jobs (incremental, no manifest):** `.venv/bin/python aws/workflow/deploy_jobs.py` (updates `retailx-customer-activity-transform` and `retailx-validate`), `.venv/bin/python aws/db/run_warehouse.py` (warehouse job), `.venv/bin/python aws/analytics/run_export.py` (export job)
5. **Deploy Lambda & Step Functions:** `.venv/bin/python aws/workflow/deploy.py` (`retailx-daily`, supports `mode: "daily" | "initial"`)
6. **Fresh historical bootstrap (only on empty DB):** `.venv/bin/python aws/workflow/run.py --initial 2026-12-23`
7. **Upload a daily batch:** place files under `s3://retailx-landing-730986603226-ap-southeast-2/raw/incremental/date=YYYY-MM-DD/` (`sales.csv` required; `customers_delta.csv`, `stores_delta.csv`, `suppliers_delta.csv`, `products_delta.csv`, `inventory_movements.csv`, `customer_activity.jsonl` optional)
8. **Run daily workflow:** `.venv/bin/python aws/workflow/run.py YYYY-MM-DD`, then `.venv/bin/python aws/workflow/verify.py <execution-arn>`
9. **Run business analytics manually:** execute [reports/analytics/athena.sql](../reports/analytics/athena.sql) in Athena against **`retailx_curated`** (workgroup `retailx-analytics`)
10. **Offline unit tests:** `.venv/bin/python -m unittest discover -s tests -v` (22/22 passing)

## 4. IAM Least-Privilege Rationale & Security

| Role | Scope | Policy Artifact |
|---|---|---|
| `AWSGlueServiceRole-retailx-activity` | Reads `scripts/activity.py`, `raw/source=customer_activity/*`, `raw/incremental/*`; writes only `processed/customer_activity/*`, `quarantine/customer_activity/*` (plus `$folder$` markers), `activity_reconciliation.json`, `tmp/activity/*` | Inline policy `RetailXJob` |
| `AWSGlueServiceRole-retailx-validate` | Reads `raw/*`, `workflow/runs/*`, activity Parquet, `reports/date=*/*`; writes only `reports/date=*/database/*`; loader secret only | Inline policy `RetailXLoad` |
| `AWSGlueServiceRole-retailx-db` | VPC-bound migration/probe role; loader secret only normally (master secret granted only during `--migrate`) | Inline policy `RetailXDatabase` |
| `retailx-control` (Lambda) | Deploys **only `control.py`** (no `publish.py`, no `queries.sql`, no business queries). Reads/writes `workflow/lease.json`, `workflow/runs/*`, `curated/published.json`, `athena/results/*`; deletes only old `curated/snapshot=*` versions after publish; Glue catalog scoped strictly to `retailx_curated`; Athena scoped to `retailx-analytics`; KMS scoped to bucket key; **no DB password access** | [control.json](../aws/workflow/control.json) |
| `retailx-workflow` (Step Functions) | Invokes only `retailx-control`, publishes only to `retailx-pipeline-status`, runs only the 4 workflow Glue jobs (`activity`, `validate`, `warehouse`, `export`) | [workflow.json](../aws/workflow/workflow.json) |
| `retailx-timer` (EventBridge Scheduler) | `states:StartExecution` on `retailx-daily` only (schedule currently `DISABLED`) | [timer.json](../aws/workflow/timer.json) |

**Known security & isolation notes:**
- `retailx-postgres` currently has `PubliclyAccessible: true` (changed outside the original private CloudFormation template); Glue still connects via the private VPC subnet with TLS verification. Disable public access when not needed to stop the hourly public IPv4 charge.
- `retailx-export` currently reuses the `retailx_loader` DB login with column-level `SELECT` grants; a dedicated read-only login is recommended for production.

## 5. Cost Controls, Budgets & Teardown Checklist

- **Active cost controls:** EventBridge Scheduler `DISABLED`; zero automatic retries on billable Glue jobs; 10-min Glue timeouts (15-min for `retailx-validate`); conditional PySpark (skipped when no activity file); single Glue DB `retailx_curated` + auto-prune previous S3 snapshot; 100 MiB Athena per-query scan limit; 14-day CloudWatch log retention on Lambda/Step Functions; `db.t4g.micro` Single-AZ RDS; no NAT gateway; no CloudWatch alarms.
- **Idle cost drivers:** RDS `retailx-postgres` (compute + storage + public IPv4) and Secrets Manager VPC interface endpoint (`vpce-01d90e07e5f0b6e71`).
- **AWS Budget alert (manual, optional):**
  ```sh
  aws budgets create-budget --account-id 730986603226 \
    --budget '{"BudgetName":"retailx-monthly","BudgetLimit":{"Amount":"20","Unit":"USD"},"TimeUnit":"MONTHLY","BudgetType":"COST"}' \
    --notifications-with-subscribers '[{"Notification":{"NotificationType":"ACTUAL","ComparisonOperator":"GREATER_THAN","Threshold":80,"ThresholdType":"PERCENTAGE"},"Subscribers":[{"SubscriptionType":"EMAIL","Address":"rishabhyadav7923@gmail.com"}]}]'
  ```
- **Teardown order (after demo):**
  1. Delete EventBridge schedule `retailx-daily`.
  2. Delete Step Functions state machine `retailx-daily`, Lambda `retailx-control`, SNS topic `retailx-pipeline-status`, and RetailX log groups.
  3. Delete Glue jobs (`retailx-customer-activity-transform`, `retailx-db-check`, `retailx-validate`, `retailx-warehouse`, `retailx-export`), network connection `retailx-private`, and Athena workgroup `retailx-analytics`.
  4. Drop Glue Catalog database `retailx_curated`.
  5. Delete CloudFormation stack `retailx-db` (removes RDS, VPC, endpoints, security groups, loader secret; review final snapshot retention).
  6. Remove RetailX IAM role policies and roles (`AWSGlueServiceRole-retailx-*`, `retailx-control`, `retailx-workflow`, `retailx-timer`).
  7. Empty all S3 object versions/delete markers and delete bucket `retailx-landing-730986603226-ap-southeast-2`.

## 6. Five-Minute Demo Flow

1. **Problem & WP1 data quality (45s):** Show [data_quality_report.md](../reports/data_quality_report.md) — 38 files, 384,160 rows, 10 overlapping defects including `sales_31-31-2026.csv`, 493 exact + 7 conflicting duplicates.
2. **DB reconciliation & SCD1/SCD2 (60s):** Show [step4.json](../reports/step4.json) (`384,160 = 382,716 + 944 + 500`) and [warehouse.json](../reports/warehouse.json) (`P00387` Electronics → Personal Care on Oct 16, replay changes `[0,0,0,0,0]`). Explain SCD1 on customers/stores/suppliers vs SCD2 on products.
3. **Athena live query & tuning (60s):** Run Q1 or Q10 in Athena (`retailx-analytics` / **`retailx_curated`**), highlight Q10 speedup (`1,418.929 ms → 406.962 ms`).
4. **Daily incremental Step Functions run (75s):** Show `retailx-daily:2d95133d-9c33-46b5-8e20-fa839d0874c1` (`10 = 4 + 4 + 2`, net `2,141,355,216.98 → 2,141,368,745.58`, skipped PySpark, auto-pruned old snapshot, SNS email delivered).
5. **Tests, trade-offs & caveats (60s):** Show 22/22 unit tests passing, IAM least-privilege roles, why manifest + daily profiling were replaced by S3 discovery + manual trigger, cost/teardown plan, and note PostgreSQL vs mandatory Oracle + missing Oct 31 source delivery.
