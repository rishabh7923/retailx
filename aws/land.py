"""Upload RetailX source files and publish their delivery manifest last."""
import argparse
import base64
import csv
import hashlib
import io
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1]
REGION = 'ap-southeast-2'
SOURCE_FILES = {
    f'{source}.csv': source
    for source in ('customers', 'products', 'stores', 'suppliers', 'inventory_movements')
}
SOURCE_FILES.update({'sales.csv': 'sales', 'customer_activity.jsonl': 'customer_activity'})


def source_for(path):
    if path.name in SOURCE_FILES:
        return SOURCE_FILES[path.name]
    if path.suffix == '.csv':
        for prefix in ('sales', 'products_update'):
            if path.name.startswith(prefix + '_'):
                return prefix
    raise ValueError(f'Unsupported RetailX source filename: {path.name}')


def delivery_files(inputs):
    paths = []
    for path in inputs:
        if path.is_dir():
            paths.extend(child for child in path.iterdir()
                         if child.is_file() and child.suffix in ('.csv', '.jsonl'))
        elif path.is_file():
            paths.append(path)
        else:
            raise ValueError(f'Input does not exist: {path}')
    if not paths:
        raise ValueError('No CSV or JSONL files found')
    files = []
    names = set()
    for path in sorted(paths, key=lambda item: item.name):
        source = source_for(path)
        if path.name in names:
            raise ValueError(f'Duplicate destination filename: {path.name}')
        names.add(path.name)
        files.append((path, source))
    return files


def publish(day, inputs=None):
    paths = delivery_files(inputs if inputs is not None else [ROOT / 'data/raw'])
    account = boto3.client('sts', region_name=REGION).get_caller_identity()['Account']
    bucket = f'retailx-landing-{account}-{REGION}'
    s3 = boto3.client('s3', region_name=REGION)
    scope = dict(Bucket=bucket, ExpectedBucketOwner=account)
    if (s3.get_bucket_versioning(**scope).get('Status') != 'Enabled'
            or not all(s3.get_public_access_block(**scope)['PublicAccessBlockConfiguration'].values())):
        raise RuntimeError('Check versioning and public access settings')

    def put(key, body):
        digest = hashlib.sha256(body).digest()
        checksum = base64.b64encode(digest).decode()
        args = dict(scope, Key=key)
        try:
            head = s3.head_object(**args, ChecksumMode='ENABLED')
        except ClientError as error:
            if error.response['ResponseMetadata']['HTTPStatusCode'] != 404:
                raise
            try:
                s3.put_object(**args, Body=body, ChecksumSHA256=checksum, IfNoneMatch='*',
                              ServerSideEncryption='aws:kms', BucketKeyEnabled=True)
            except ClientError as race:
                if race.response['ResponseMetadata']['HTTPStatusCode'] != 412:
                    raise
            head = s3.head_object(**args, ChecksumMode='ENABLED')
        if (head.get('ChecksumSHA256') != checksum or head.get('VersionId') in (None, 'null')
                or head.get('ServerSideEncryption') != 'aws:kms'):
            raise ValueError(f'Conflict or failed verification for {key}')
        print('Verified', key, flush=True)
        return dict(key=key, version=head['VersionId'], sha256=digest.hex(), bytes=len(body))

    def upload(item):
        path, source = item
        body = path.read_bytes()
        if path.suffix == '.jsonl':
            rows = len(body.splitlines())
        else:
            records = csv.reader(io.StringIO(body.decode('utf-8-sig'), newline=''), strict=True)
            if not next(records, None):
                raise ValueError(f'Missing CSV header: {path}')
            rows = sum(1 for _ in records)
        obj = put(f'raw/source={source}/date={day}/{path.name}', body)
        return dict(obj, source=source, schema_version=1, rows=rows)

    with ThreadPoolExecutor(6) as pool:
        files = list(pool.map(upload, paths))
    total = sum(f['rows'] for f in files)
    manifest = json.dumps(dict(delivery_date=day, rows=total, files=files), indent=2).encode()
    print(put(f'manifests/date={day}/manifest.json', manifest), total)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('delivery', type=date.fromisoformat, help='Delivery date in YYYY-MM-DD format')
    parser.add_argument('--input', type=Path, nargs='+', metavar='PATH',
                        help='CSV or JSONL files or directories. Defaults to data/raw.')
    args = parser.parse_args()
    publish(args.delivery.isoformat(), args.input)
