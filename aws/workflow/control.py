"""Step Functions control tasks. Never receive source payloads in state input.

- prepare: discovers files under raw/incremental/date=YYYY-MM-DD/ (no manifest.json),
           requires sales.csv, pins each object's latest S3 VersionId, writes the
           run descriptor to workflow/runs/<id>.json, and acquires the S3 lease.
- publish: updates the single fixed Glue Catalog database (retailx_curated),
           verifies the 1-row control check in Athena (rolling back table locations
           on failure), advances curated/published.json, and deletes the previous
           S3 snapshot. Business SQL queries are intentionally absent here.
- release: releases the S3 lease owned by this execution.
"""
import csv
import hashlib
import io
import json
import os
import re
import time
import uuid
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import boto3
from botocore.exceptions import ClientError

REGION = os.environ.get('AWS_REGION', 'ap-southeast-2')
s3 = boto3.client('s3', region_name=REGION)
glue = boto3.client('glue', region_name=REGION)
athena = boto3.client('athena', region_name=REGION)
kms = boto3.client('kms', region_name=REGION)
bucket = os.environ['BUCKET']
lock = 'workflow/lease.json'
WORKGROUP = 'retailx-analytics'
DATABASE = 'retailx_curated'
POINTER = 'curated/published.json'

INCREMENTAL_FILES = {
    'sales.csv': 'sales',
    'customers_delta.csv': 'customers',
    'stores_delta.csv': 'stores',
    'suppliers_delta.csv': 'suppliers',
    'products_delta.csv': 'products_update',
    'inventory_movements.csv': 'inventory_movements',
    'customer_activity.jsonl': 'customer_activity',
}
INITIAL_SOURCES = {
    'suppliers', 'stores', 'customers', 'products', 'products_update',
    'inventory_movements', 'customer_activity', 'sales',
}
REQUIRED_INITIAL = INITIAL_SOURCES - {'products_update'}


def lease():
    try:
        obj = s3.get_object(Bucket=bucket, Key=lock)
        return json.loads(obj['Body'].read()), {'IfMatch': obj['ETag']}
    except s3.exceptions.NoSuchKey:
        return {}, {'IfNoneMatch': '*'}


def discover_incremental_files(day):
    """List raw/incremental/date=<day>/ and pin the latest VersionId of every file."""
    prefix = f'raw/incremental/date={day}/'
    found = []
    for page in s3.get_paginator('list_object_versions').paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get('Versions', []):
            if not obj.get('IsLatest'):
                continue
            key = obj['Key']
            filename = key[len(prefix):]
            if not filename and obj['Size'] == 0:
                continue  # Ignore S3 Console folder marker objects
            if not filename or '/' in filename:
                raise ValueError(f'Unexpected nested object in incremental delivery: {key}')
            if filename not in INCREMENTAL_FILES:
                raise ValueError(f'Unexpected file in incremental delivery: {filename}')
            found.append({
                'source': INCREMENTAL_FILES[filename],
                'filename': filename,
                'key': key,
                'version': obj['VersionId'],
                'bytes': obj['Size'],
            })
    found.sort(key=lambda item: item['filename'])
    if not found:
        raise ValueError(f'No files found under {prefix}')
    sources = {item['source'] for item in found}
    if 'sales' not in sources:
        raise ValueError(f'Required file sales.csv missing under {prefix}')
    batch_version = hashlib.sha256(
        json.dumps([(f['key'], f['version']) for f in found], separators=(',', ':')).encode()
    ).hexdigest()
    return prefix, batch_version, found


def discover_historical_files(day):
    """List raw/source=*/date=<day>/ across historical sources and pin latest VersionIds."""
    found = []
    date_seg = f'/date={day}/'
    for page in s3.get_paginator('list_object_versions').paginate(Bucket=bucket, Prefix='raw/source='):
        for obj in page.get('Versions', []):
            if not obj.get('IsLatest'):
                continue
            key = obj['Key']
            if date_seg not in key:
                continue
            head, filename = key.split(date_seg, 1)
            if not filename and obj['Size'] == 0:
                continue  # Ignore S3 Console folder marker objects
            if not filename or '/' in filename:
                raise ValueError(f'Unexpected nested object in historical delivery: {key}')
            source = head.removeprefix('raw/source=')
            if source not in INITIAL_SOURCES:
                raise ValueError(f'Unexpected source in historical delivery: {source}')
            found.append({
                'source': source,
                'filename': filename,
                'key': key,
                'version': obj['VersionId'],
                'bytes': obj['Size'],
            })
    found.sort(key=lambda item: (item['source'], item['filename']))
    if not found:
        raise ValueError(f'No historical files found for date={day} under raw/source=*/')
    missing = sorted(REQUIRED_INITIAL - {item['source'] for item in found})
    if missing:
        raise ValueError(f'Required historical source(s) missing for {day}: {", ".join(missing)}')
    batch_version = hashlib.sha256(
        json.dumps([(f['key'], f['version']) for f in found], separators=(',', ':')).encode()
    ).hexdigest()
    return f'raw/historical/date={day}', batch_version, found


def _table_input(name, columns, location):
    return dict(
        Name=name,
        TableType='EXTERNAL_TABLE',
        Parameters={'classification': 'parquet'},
        StorageDescriptor=dict(
            Columns=columns,
            Location=location,
            InputFormat='org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat',
            OutputFormat='org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat',
            SerdeInfo=dict(SerializationLibrary='org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'),
        ),
        PartitionKeys=[],
    )


def _upsert_table(db, name, columns, location):
    table_input = _table_input(name, columns, location)
    try:
        existing = glue.get_table(DatabaseName=db, Name=name)['Table']
        prev = _table_input(name, existing['StorageDescriptor']['Columns'], existing['StorageDescriptor']['Location'])
        glue.update_table(DatabaseName=db, TableInput=table_input)
        return prev
    except glue.exceptions.EntityNotFoundException:
        glue.create_table(DatabaseName=db, TableInput=table_input)
        return None


def _rollback_tables(db, previous_tables):
    for name, prev in previous_tables.items():
        try:
            if prev is None:
                glue.delete_table(DatabaseName=db, Name=name)
            else:
                glue.update_table(DatabaseName=db, TableInput=prev)
        except Exception as err:
            print('rollback warning', name, err)


def _delete_snapshot(snapshot):
    if not re.fullmatch('[a-f0-9]{16}', snapshot):
        return 0
    prefix = f'curated/snapshot={snapshot}/'
    items = []
    for page in s3.get_paginator('list_object_versions').paginate(Bucket=bucket, Prefix=prefix):
        for entry_type in ('Versions', 'DeleteMarkers'):
            for obj in page.get(entry_type, []):
                if obj['Key'].startswith(prefix):
                    items.append({'Key': obj['Key'], 'VersionId': obj['VersionId']})
    for i in range(0, len(items), 1000):
        s3.delete_objects(Bucket=bucket, Delete={'Objects': items[i:i + 1000], 'Quiet': True})
    return len(items)


def register_and_publish(snapshot):
    if not re.fullmatch('[a-f0-9]{16}', snapshot):
        raise ValueError('Invalid snapshot ID')
    prefix = f'curated/snapshot={snapshot}/'
    old_snapshot = None
    try:
        previous = s3.get_object(Bucket=bucket, Key=POINTER)
        condition = {'IfMatch': previous['ETag']}
        prev_doc = json.loads(previous['Body'].read())
        old_snapshot = prev_doc.get('snapshot')
        if old_snapshot == snapshot and prev_doc.get('database') == DATABASE:
            condition = None
    except s3.exceptions.NoSuchKey:
        condition = {'IfNoneMatch': '*'}

    manifest = json.loads(s3.get_object(Bucket=bucket, Key=prefix + 'manifest.json')['Body'].read())
    if manifest['snapshot'] != snapshot:
        raise ValueError('Manifest mismatch')

    try:
        glue.create_database(DatabaseInput=dict(Name=DATABASE, Description='RetailX curated analytics (latest snapshot)'))
    except glue.exceptions.AlreadyExistsException:
        pass

    previous_tables = {}
    try:
        for name, info in manifest['tables'].items():
            location = f's3://{bucket}/{prefix}{name}/'
            previous_tables[name] = _upsert_table(DATABASE, name, info['columns'], location)

        results = dict(
            OutputLocation=f's3://{bucket}/athena/results/',
            EncryptionConfiguration=dict(
                EncryptionOption='SSE_KMS',
                KmsKey=kms.describe_key(KeyId='alias/aws/s3')['KeyMetadata']['Arn'],
            ),
        )
        control_sql = (
            f'SELECT count(*) AS sales_count, sum(net_amount) AS sales_net, '
            f'(SELECT count(*) FROM {DATABASE}.inventory) AS inventory_count, '
            f'(SELECT count(*) FROM {DATABASE}.activity) AS activity_count, '
            f'(SELECT count(*) FROM {DATABASE}.store_calendar) AS calendar_count '
            f'FROM {DATABASE}.sales'
        )
        qid = athena.start_query_execution(
            QueryString=control_sql,
            QueryExecutionContext={'Database': DATABASE},
            WorkGroup=WORKGROUP,
            ResultConfiguration=results,
        )['QueryExecutionId']
        while True:
            job = athena.get_query_execution(QueryExecutionId=qid)['QueryExecution']
            status = job['Status']
            if status['State'] == 'SUCCEEDED':
                break
            if status['State'] in ('CANCELLED', 'FAILED'):
                raise RuntimeError(('control', qid, status.get('StateChangeReason')))
            time.sleep(2)

        key = job['ResultConfiguration']['OutputLocation'].split('/', 3)[3]
        data = s3.get_object(Bucket=bucket, Key=key)['Body'].read()
        actual = list(csv.reader(io.StringIO(data.decode('utf-8-sig'))))
        c = manifest['control']
        expected = [c['sales'], c['net'], c['inventory'], c['activity'], manifest['tables']['store_calendar']['rows']]
        if list(map(Decimal, actual[1])) != list(map(Decimal, expected)):
            raise ValueError('Control totals differ')
    except Exception:
        _rollback_tables(DATABASE, previous_tables)
        raise

    manifest['athena'] = {
        'control': dict(id=qid, rows=len(actual) - 1, bytes=job['Statistics']['DataScannedInBytes'])
    }
    manifest.update(database=DATABASE, workgroup=WORKGROUP, business_queries_executed=False)
    if condition:
        s3.put_object(Bucket=bucket, Key=POINTER, Body=json.dumps(manifest, indent=2).encode(), **condition)

    pruned_versions = 0
    if old_snapshot and old_snapshot != snapshot:
        pruned_versions = _delete_snapshot(old_snapshot)
        print('pruned old snapshot', old_snapshot, pruned_versions)
    manifest['pruned_old_versions'] = pruned_versions
    return manifest


def handler(event, context):
    owner = event['owner']
    action = event['action']
    print(action, owner)
    current, condition = lease()
    if action == 'prepare':
        day = event['input'].get('delivery') or datetime.now(ZoneInfo('Asia/Kolkata')).date().isoformat()
        day = date.fromisoformat(day).isoformat()
        mode = event.get('mode') or event['input'].get('mode') or 'daily'
        if mode == 'initial':
            prefix, batch_version, files = discover_historical_files(day)
        elif mode == 'daily':
            prefix, batch_version, files = discover_incremental_files(day)
        else:
            raise ValueError(f'Unknown discovery mode: {mode}')
        if current.get('expires', 0) > time.time():
            raise RuntimeError('Another RetailX batch holds the lease')
        snapshot = uuid.uuid4().hex[:16]
        run_tag = hashlib.sha256(owner.encode()).hexdigest()[:16]
        batch_key = f'workflow/runs/{day}-{run_tag}.json'
        descriptor = dict(
            mode=mode,
            delivery_date=day,
            prefix=prefix,
            batch_version=batch_version,
            snapshot=snapshot,
            files=files,
        )
        s3.put_object(
            Bucket=bucket,
            Key=batch_key,
            Body=json.dumps(descriptor, indent=2).encode(),
            ServerSideEncryption='aws:kms',
        )
        s3.put_object(
            Bucket=bucket,
            Key=lock,
            Body=json.dumps(dict(owner=owner, expires=time.time() + 9000)),
            **condition,
        )
        activity = next((f for f in files if f['source'] == 'customer_activity'), None)
        return dict(
            mode=mode,
            delivery=day,
            batch_key=batch_key,
            batch_version=batch_version,
            snapshot=snapshot,
            file_count=len(files),
            has_activity=activity is not None,
            activity_key=activity['key'] if activity else '',
            activity_version=activity['version'] if activity else '',
        )
    if current.get('owner') != owner:
        raise RuntimeError('Lease owner mismatch')
    if action == 'release':
        s3.put_object(Bucket=bucket, Key=lock, Body=b'{}', **condition)
        return {'released': True}
    if action == 'publish':
        if current['expires'] < time.time() + 600:
            raise RuntimeError('Lease expiring')
        manifest = register_and_publish(event['snapshot'])
        return dict(
            database=manifest['database'],
            control=manifest['control'],
            checks=len(manifest['athena']),
            business_queries_executed=False,
            pruned_old_versions=manifest['pruned_old_versions'],
        )
    raise ValueError('Unknown operation')
