"""Local, read-only profiling of the initial RetailX package."""
import json
from pathlib import Path

import pandas as pd

root = Path(__file__).resolve().parents[1]
out = root / 'reports'
out.mkdir(exist_ok=True)
frames = {}
inventory = []
for path in sorted((root / 'data/raw').iterdir()):
    if path.suffix == '.jsonl':
        with path.open() as lines:
            frame = pd.json_normalize([json.loads(line) for line in lines])
    elif path.suffix == '.csv':
        frame = pd.read_csv(path, keep_default_na=False, na_values=[''])
    else:
        continue
    for name, col in frame.items():
        kind = str(col.dtype)
        if name.endswith(('_date', '_ts', '_from')):
            kind = 'datetime' if pd.to_datetime(col, errors='coerce').notna().all() else 'invalid or mixed date'
        inventory.append([path.name, path.stat().st_size, len(frame), name, kind,
                          col.isna().sum(), round(col.isna().mean()*100, 6)])
    frames[path.stem] = frame
pd.DataFrame(inventory, columns='file bytes rows column inferred_type nulls null_pct'.split()).to_csv(
    out/'inventory.csv', index=False)

s = pd.concat([v for k, v in frames.items() if k.startswith('sales_')], ignore_index=True)
checks = [
    ('Exact replay', s.duplicated(), 'transaction_id', 'Double-counts revenue'),
    ('Additional distinct payload for a key', s.transaction_id.duplicated() & ~s.duplicated(),
     'transaction_id', 'Requires conflict resolution before loading'),
    ('Invalid date', pd.to_datetime(s.transaction_ts, errors='coerce').isna(), 'transaction_ts', 'Cannot assign reporting day'),
    ('Blank customer', s.customer_id.isna(), 'customer_id', 'Map to unknown to preserve sales'),
    ('Nonpositive units', s.quantity.le(0), 'quantity', 'Distorts volume'),
    ('Negative price', s.unit_price.lt(0), 'unit_price', 'Understates revenue'),
    ('Discount outside 0–1', ~s.discount_pct.between(0, 1), 'discount_pct', 'Invalid net calculation'),
    ('Gross mismatch', (s.quantity*s.unit_price-s.gross_amount).abs().gt(.005001), 'gross_amount', 'Breaks gross reconciliation'),
    ('Net mismatch', (s.gross_amount*(1-s.discount_pct)-s.net_amount).abs().gt(.005001), 'net_amount', 'Breaks net reconciliation'),
]
for key in ['store', 'product', 'customer']:
    col = key + '_id'
    checks.append(('Unknown '+key, s[col].notna() & ~s[col].isin(frames[key+'s'][col]),
                   col, 'Unmatched dimension key'))

report = ['# RetailX source investigation', '',
          f'{len(frames)} files contain {sum(map(len,frames.values())):,} records including {len(s):,} sales. '
          'See [inventory](inventory.csv) for each column. File sizes and counts repeat per column. '
          'Nested JSON fields use dotted names.', '',
          'Sales checks overlap. Repeats count occurrences after the first in filename and row order. '
          'Amount comparisons allow half a cent for rounding plus floating-point tolerance. '
          'These are investigation counts before classification.', '',
          '| Finding | Rows | Transaction and observed value | Impact |',
          '|---|---:|---|---|']
for label, mask, col, impact in checks:
    if mask.any():
        row = s.loc[mask].iloc[0]
        value = 'blank' if pd.isna(row[col]) else row[col]
        report.append(f'| {label} | {mask.sum()} | {row.transaction_id} ({value}) | {impact} |')
report.append("""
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
""")
(out/'data_quality_report.md').write_text('\n'.join(report))
