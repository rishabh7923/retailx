"""Appended to the shared Glue JDBC connection helpers at deployment.

Incremental loader without manifest.json or separate profiling job:
- Reads the pinned S3 file list written by retailx-control (--batch_key).
- Performs basic CSV header/readability contract checks before any DB writes.
- Verifies SHA-256 and activity Parquet lineage.
- Handles header-only sales.csv (zero-sales day) and SCD1/SCD2 deltas in PostgreSQL.
"""
import csv
import hashlib
import io
from datetime import date
import pyarrow.parquet as pq

EXPECTED_HEADERS = {
    'customers': 'customer_id customer_name city segment signup_date email'.split(),
    'products': 'product_id product_name category unit_cost list_price supplier_id'.split(),
    'products_update': 'product_id product_name category unit_cost list_price supplier_id effective_from'.split(),
    'stores': 'store_id store_name city region open_date'.split(),
    'suppliers': 'supplier_id supplier_name supplier_city risk_tier'.split(),
    'inventory_movements': 'movement_id movement_ts store_id product_id movement_type quantity_delta reference_id'.split(),
    'sales': 'transaction_id transaction_ts store_id customer_id product_id quantity unit_price discount_pct payment_method channel gross_amount net_amount'.split(),
}

parser.add_argument('--delivery', required=True)
parser.add_argument('--batch_key', required=True)
args, _ = parser.parse_known_args()
day = date.fromisoformat(args.delivery).isoformat()
attempt = str(uuid.uuid4())


def fetch(key, version=None):
    params = {'VersionId': version} if version else {}
    return s3.get_object(Bucket=args.bucket, Key=key, **params)['Body'].read()


def validate_csv_contract(source, lines):
    reader = csv.reader(lines, strict=True)
    try:
        header = next(reader)
    except StopIteration:
        raise ValueError(f'Empty CSV file (missing header): {source}') from None
    expected = EXPECTED_HEADERS[source]
    if header != expected:
        raise ValueError(f'Schema contract mismatch for {source}: got {header}, expected {expected}')
    rows = []
    pos = reader.line_num
    for row in reader:
        if len(row) != len(header):
            raise ValueError(f'CSV width mismatch for {source} at line {pos + 1}')
        rows.append((''.join(lines[pos:reader.line_num]), dict(zip(header, row))))
        pos = reader.line_num
    return rows


def load_activity_parquet(item, expected_sha, expected_rows):
    recon = json.loads(fetch(f'reports/date={day}/activity_reconciliation.json'))
    if (recon.get('source_key') != item['key']
            or recon.get('source_version') != item['version']
            or recon.get('sha256') != expected_sha
            or recon.get('input') != expected_rows
            or recon.get('processed', -1) + recon.get('quarantine', -1) != expected_rows):
        raise ValueError('Activity reconciliation mismatch')
    result = {}
    for prefix in ('processed', 'quarantine'):
        path = f'{prefix}/customer_activity/date={day}/'
        objs = s3.list_objects_v2(Bucket=args.bucket, Prefix=path).get('Contents', [])
        for obj in objs:
            if not obj['Key'].endswith('.parquet'):
                continue
            for row in pq.read_table(io.BytesIO(fetch(obj['Key']))).to_pylist():
                idx = row.pop('source_row')
                if (idx in result or row.pop('source_key') != item['key']
                        or row.pop('source_version') != item['version']):
                    raise ValueError('Parquet lineage mismatch')
                if 'event_ts' in row and row['event_ts'] is not None:
                    row['event_ts'] = row['event_ts'].isoformat() + '+00:00'
                row.pop('payload', None)
                result[idx] = row
    if len(result) != expected_rows:
        raise ValueError('Parquet coverage mismatch')
    return result


def prepare_file(item):
    """Fetch pinned object, run contract check, compute SHA-256 and row count before opening DB writes."""
    body = fetch(item['key'], item['version'])
    sha256 = hashlib.sha256(body).hexdigest()
    source = item['source']
    lines = body.decode('utf-8-sig').splitlines(keepends=True)
    if source == 'customer_activity':
        flat = load_activity_parquet(item, sha256, len(lines))
        rows = [(line, flat[n]) for n, line in enumerate(lines, 1)]
    else:
        rows = validate_csv_contract(source, lines)
    meta = dict(
        source=source,
        key=item['key'],
        version=item['version'],
        sha256=sha256,
        rows=len(rows),
    )
    return meta, rows


def write_raw(prepared, batch_doc, attempt, call, chunk_size=2000):
    """Only send fresh rows. Registration, inserts and validation share one transaction."""
    descriptor = json.dumps(batch_doc)
    fresh = json.loads(call('select stage.prepare_raw(?::uuid,?::jsonb)', attempt, descriptor))
    pending = {(f['key'], f['version']): f['file_id'] for f in fresh}
    for meta, rows in prepared:
        fid = pending.pop((meta['key'], meta['version']), None)
        if fid is None:
            continue
        if len(rows) != meta['rows']:
            raise ValueError('Raw file count mismatch')
        for start in range(0, len(rows), chunk_size):
            records = [dict(line=line.rstrip('\r\n'), fields=fields)
                       for line, fields in rows[start:start+chunk_size]]
            written = call('select stage.append_raw(?::uuid,?::bigint,?::bigint,?::jsonb)',
                           attempt, str(fid), str(start+1), json.dumps(records, separators=(',', ':')))
            if int(written) != len(records):
                raise ValueError('Raw insert count mismatch')
    if pending:
        raise ValueError('Missing registered file')
    return json.loads(call('select stage.load_batch(?::uuid,?::jsonb)', attempt, descriptor))


def call(sql, *params):
    ps = db.prepareStatement(sql)
    try:
        for index, value in enumerate(params, 1):
            ps.setString(index, value)
        rs = ps.executeQuery()
        rs.next()
        return rs.getString(1)
    finally:
        ps.close()


descriptor = json.loads(fetch(args.batch_key))
if descriptor['delivery_date'] != day or not descriptor.get('files'):
    raise ValueError('Invalid batch descriptor')

# Run all S3 reads and CSV/Parquet contract checks BEFORE touching PostgreSQL.
prepared = [prepare_file(item) for item in descriptor['files']]
batch_doc = {
    'delivery_date': day,
    'rows': sum(meta['rows'] for meta, _ in prepared),
    'files': [meta for meta, _ in prepared],
}
print('Contract checks passed:', [(m['source'], m['rows']) for m, _ in prepared], flush=True)

db = connect(credentials(args.loader))
try:
    call(
        'select stage.start_attempt(?::uuid,?,?,?::date)',
        attempt, descriptor['prefix'], descriptor['batch_version'], day,
    )
    db.commit()
    try:
        result = write_raw(prepared, batch_doc, attempt, call)
        for col in ('rows', 'accepted', 'rejected', 'duplicates'):
            result[col] = sum(f[col] for f in result['files'])
        if (result['raw'] != batch_doc['rows'] or result['rows'] != result['raw']
                or result['sales'] != result['unique_sales']
                or result['rows'] != result['accepted'] + result['rejected'] + result['duplicates']):
            raise ValueError('Reconciliation failed')
        db.commit()
    except Exception:
        db.rollback()
        call('select stage.fail_attempt(?::uuid)', attempt)
        db.commit()
        raise
finally:
    db.close()

result['batch_key'] = args.batch_key
result['batch_version'] = descriptor['batch_version']
s3.put_object(
    Bucket=args.bucket,
    Key=f'reports/date={day}/database/{attempt}.json',
    Body=json.dumps(result, indent=2).encode(),
)
print('RetailX committed', {k: v for k, v in result.items() if k != 'files'})
