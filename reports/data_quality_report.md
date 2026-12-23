# RetailX source investigation

38 files contain 384,160 records including 300,500 sales. See [inventory](inventory.csv) for each column. File sizes and counts repeat per column. Nested JSON fields use dotted names.

Sales checks overlap. Repeats count occurrences after the first in filename and row order. Amount comparisons allow half a cent for rounding plus floating-point tolerance. These are investigation counts before classification.

| Finding | Rows | Transaction and observed value | Impact |
|---|---:|---|---|
| Exact replay | 493 | T00022577 (T00022577) | Double-counts revenue |
| Additional distinct payload for a key | 7 | T00174499 (T00174499) | Requires conflict resolution before loading |
| Invalid date | 150 | T00000657 (31/31/2026) | Cannot assign reporting day |
| Blank customer | 250 | T00001436 (blank) | Map to unknown to preserve sales |
| Nonpositive units | 200 | T00036009 (-3) | Distorts volume |
| Negative price | 200 | T00064840 (-4326.12) | Understates revenue |
| Discount outside 0–1 | 200 | T00061672 (1.25) | Invalid net calculation |
| Gross mismatch | 400 | T00036009 (1192.95) | Breaks gross reconciliation |
| Net mismatch | 200 | T00061672 (12676.69) | Breaks net reconciliation |
| Unknown product | 200 | T00103265 (P99999) | Unmatched dimension key |

The 150 rows in sales_31-31-2026.csv have an impossible filename date. Keep them in the delivery and investigate timestamps individually. October 31 coverage is unconfirmed.

## Planned lineage

Each object version and row position identifies a raw record. Stage by source before applying business keys.

| Source | Grain and key | Destination |
|---|---|---|
| sales_* | One transaction per transaction_id | dw.fact_sales |
| inventory_movements | One movement per movement_id | dw.fact_inventory_movement |
| customer_activity | One event per event_id | dw.fact_activity |
| customers, stores, suppliers | One entity per customer_id, store_id or supplier_id respectively | dw.dim_customer, dw.dim_store, dw.dim_supplier |
| products, products_update_* | One version per product_id and effective start | dw.dim_product |
