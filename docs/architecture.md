# RetailX on AWS

Sydney (`ap-southeast-2`) · One team account (`730986603226`) · Two ingestion paths (historical bootstrap + daily incremental)

![RetailX AWS data flow](retailx-aws.png)

PostgreSQL 17.12 on Amazon RDS owns validation, business keys, SCD Type 1/2 history, reconciliation, and reporting facts. Glue handles PySpark JSON flattening, JDBC movement, and Parquet export. Athena queries the single **`retailx_curated`** Glue Catalog database independently of the database load. This design deliberately replaces Oracle SQL and PL/SQL with PostgreSQL SQL and PL/pgSQL, a deviation from rule 1 in [CHALLENGE.md](../CHALLENGE.md).

## Single Step Functions Workflow (`mode` Parameter)

One state machine (**`retailx-daily`**) handles both ingestion paths via `mode` (`"daily"` default, or `"initial"`), reusing the same 4 Glue jobs and `retailx-control` Lambda (no `manifest.json`, no separate Glue profiling job):

- **`mode: "initial"` (historical bootstrap / fresh DB rebuild):** Discovers `raw/source=*/date=YYYY-MM-DD/` (38 original October files, `384,160` rows; `products_update` optional, all other 7 sources required). WP1 profiling artifacts stay in the repo ([profile_data.py](../python/profile_data.py), [inventory.csv](../reports/inventory.csv), [data_quality_report.md](../reports/data_quality_report.md)).
- **`mode: "daily"` (default — daily incremental workflow):** Discovers `raw/incremental/date=YYYY-MM-DD/` after manual upload completes. Never reloads or truncates historical data.

### Daily Step Functions Flow

```text
Manual Start {"delivery": "YYYY-MM-DD"}
  → DiscoverFiles (Lambda: retailx-control — lists S3 folder, requires sales.csv, pins VersionIds, ignores 0-byte console markers, acquires lease)
  → ActivityPresent? (Choice)
       ├─ Yes → FlattenActivity (Glue PySpark: retailx-customer-activity-transform) → IncrementalLoad
       └─ No  → IncrementalLoad (Glue JDBC: retailx-validate — CSV contract check + direct raw writes + PL/pgSQL validation)
  → Warehouse (Glue: retailx-warehouse — SCD1 + SCD2 refresh & exact revenue reconciliation)
  → Export (Glue: retailx-export — full curated Parquet snapshot to curated/snapshot=<id>/)
  → VerifyAndPublish (Lambda: retailx-control — updates retailx_curated, 1-row Athena control check, rollback on failure, prunes old S3 snapshot)
  → Unlock (releases lease)
  → SuccessNotice (SNS email to rishabhyadav7923@gmail.com)
```

### Accepted Daily Filenames (`raw/incremental/date=YYYY-MM-DD/`)

| Filename | Source type | Required | Database handling |
|---|---|---|---|
| `sales.csv` | `sales` | **Yes** *(header-only OK for zero-sales day)* | Validate & insert new `transaction_id`; exact/conflict duplicates recorded |
| `customers_delta.csv` | `customers` | Optional | **SCD Type 1** (`customer_id`: insert new, update changed, skip unchanged) |
| `stores_delta.csv` | `stores` | Optional | **SCD Type 1** (`store_id`: insert new, update changed, skip unchanged) |
| `suppliers_delta.csv` | `suppliers` | Optional | **SCD Type 1** (`supplier_id`: insert new, update changed, skip unchanged) |
| `products_delta.csv` | `products_update` | Optional | **SCD Type 2** (`product_id` + `effective_from`: new products & dated updates) |
| `inventory_movements.csv` | `inventory_movements` | Optional | Validate & insert new `movement_id` |
| `customer_activity.jsonl` | `customer_activity` | Optional | Triggers PySpark flatten/quarantine, then loads new `event_id` |

Unexpected filenames fail immediately at `DiscoverFiles`. Wrong CSV headers fail at `IncrementalLoad` before any PostgreSQL writes.

## Direct raw ingestion

The loader checks source contracts and prepares row counts and SHA-256 hashes. After recording the attempt, it calls `stage.prepare_raw` to register file metadata under the ingestion lock. PostgreSQL returns IDs only for files without completed reconciliation. The loader sends those rows in chunks of up to 2,000 to `stage.append_raw`, which inserts directly into `raw.record`. The loader has no general raw write grant.

The original source line remains in `payload`. New rows also store `parsed_fields` as JSONB so validation can read the exact decoded CSV fields or flattened activity values. This increases raw storage. Historical rows retain their original payloads with null parsed fields. Replays reuse their outcomes. Temporary SQL tables hold registration metadata and validation results.

`stage.load_batch` checks row coverage, applies the typed staging rules and reconciles the delivery. Registration, raw inserts and classification commit together. On error, Glue rolls back the transaction and records the failed attempt separately.

## PostgreSQL Data Model

| Schema | Tables / purpose |
|---|---|
| `audit` | `batch`, `file`, `attempt`, `reconciliation`, `delta_outcome` (tracks SCD1 `updated`/`unchanged` rows), `warehouse_run`, `outcomes` view |
| `raw` | Append-only `record` payloads keyed by `(file_id, source_row)` |
| `stage` | Typed `sales`, `customers`, `products`, `suppliers`, `stores`, `inventory_movements`, `customer_activity` |
| `quality` | `exception` — rejected and duplicate rows with reason codes and source lineage |
| `dw` | `dim_date`, `dim_customer`, `dim_product` (SCD2), `dim_store`, `dim_supplier`, `dim_channel`, `dim_payment` |
| `dw` | `fact_sales`, `fact_inventory_movement`, `fact_activity` |

- **Load ordering:** `suppliers` → `stores` → `customers` → `products` → `products_update` → `inventory_movements` → `customer_activity` → `sales`, so new master rows are available to dependent facts in the same batch.
- **Reconciliation:** Every source row has exactly one disposition in `audit.outcomes`: **`source_count = accepted + rejected + duplicates`**.
- **SCD Type 1 vs Type 2:** Customers, stores, and suppliers overwrite attributes in place (including `dw.dim_*`, so historical reports reflect the latest customer/store attributes). Products preserve non-overlapping `[valid_from, valid_to)` intervals (e.g., `P00387`: Electronics until Oct 16, Personal Care from Oct 16 onward); revenue always uses the actual transaction `net_amount`.
- **Unknown customer:** Blank `customer_id` maps to `UNKNOWN` (`customer_key = 0`) to preserve legitimate sales.
- **Curated layer:** Full Parquet snapshot per successful run under `curated/snapshot=<id>/`. `retailx-control` Lambda updates the single **`retailx_curated`** Glue database, runs only the 1-row Athena `control` check (rolling back table locations on failure), updates `curated/published.json`, and permanently deletes the previous S3 snapshot. **Business SQL queries are executed manually in Athena** (no business-query code inside Lambda).

## Network, Access & Operating Costs

- Dedicated VPC with two private subnets, S3 gateway endpoint (free), Secrets Manager interface endpoint (billed hourly), security groups, KMS encryption, TLS JDBC verification, and S3 Block Public Access.
- Note: `retailx-postgres` (`db.t4g.micro`, Single-AZ) currently has `PubliclyAccessible: true` (outside the original private CloudFormation template); disabling it removes the hourly public IPv4 charge.
- Separate IAM roles for `retailx-activity`, `retailx-validate`, `retailx-db`, `retailx-control` (no DB password access), `retailx-workflow`, and `retailx-timer` (EventBridge Scheduler `DISABLED`).
- CloudWatch log groups retain Lambda/Step Functions logs for 14 days. No CloudWatch alarms are configured; Step Functions sends formatted `SUCCEEDED`/`FAILED` emails to `rishabhyadav7923@gmail.com` via SNS `retailx-pipeline-status`.
- Idle cost drivers: RDS `retailx-postgres` and the Secrets Manager VPC interface endpoint. Athena continues working even when RDS is stopped.
