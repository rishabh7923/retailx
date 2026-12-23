"""Glue PySpark job to flatten nested customer_activity JSONL and quarantine malformed rows.

Reads the exact pinned S3 object version passed by Step Functions (--activity_key, --activity_version).
No manifest.json is required.
"""
import argparse
import hashlib
import json
from datetime import date

import boto3
from pyspark.sql import SparkSession, functions as F

parser = argparse.ArgumentParser()
for name in ('bucket', 'delivery', 'activity_key', 'activity_version'):
    parser.add_argument('--' + name, required=True)
args, _ = parser.parse_known_args()

bucket = args.bucket
day = date.fromisoformat(args.delivery).isoformat()
activity_key = args.activity_key
activity_version = args.activity_version
s3 = boto3.client('s3')

body = s3.get_object(Bucket=bucket, Key=activity_key, VersionId=activity_version)['Body'].read()
sha256 = hashlib.sha256(body).hexdigest()
lines = body.decode('utf-8-sig').splitlines()

spark = SparkSession.builder.getOrCreate()
spark.conf.set('spark.sql.session.timeZone', 'Asia/Kolkata')

schema = """event_id string, event_ts string, customer_id string, event_type string,
device struct<type:string,os:string>, context struct<campaign:string,source:string>,
_corrupt_record string"""

if lines:
    raw_df = spark.createDataFrame(list(enumerate(lines, 1)), 'source_row long, payload string')
else:
    raw_df = spark.createDataFrame([], 'source_row long, payload string')

events = (
    raw_df
    .withColumn('source_key', F.lit(activity_key))
    .withColumn('source_version', F.lit(activity_version))
    .withColumn('e', F.from_json('payload', schema))
    .withColumn('event_ts', F.expr("try_to_timestamp(e.event_ts, 'yyyy-MM-dd HH:mm:ss')"))
    .withColumn(
        'reason',
        F.when(F.col('e').isNull() | F.col('e._corrupt_record').isNotNull(), 'INVALID_JSON')
         .when(F.coalesce(F.trim('e.event_id'), F.lit('')) == '', 'MISSING_EVENT_ID')
         .when(F.col('event_ts').isNull(), 'INVALID_TIMESTAMP')
         .when(F.col('e.device').isNull() | F.col('e.context').isNull(), 'MISSING_NESTED_OBJECT'),
    )
    .cache()
)

lineage = ['source_key', 'source_version', 'source_row']
good = events.where('reason is null').select(
    *lineage, 'e.event_id', 'event_ts', 'e.customer_id', 'e.event_type',
    F.col('e.device.type').alias('device_type'),
    F.col('e.device.os').alias('device_os'),
    F.col('e.context.campaign').alias('campaign'),
    F.col('e.context.source').alias('source'),
)
bad = events.where('reason is not null').select(*lineage, 'reason', 'payload')

counts = {
    'source_key': activity_key,
    'source_version': activity_version,
    'sha256': sha256,
    'input': len(lines),
}
for prefix, frame in [('processed', good), ('quarantine', bad)]:
    path = f's3://{bucket}/{prefix}/customer_activity/date={day}/'
    frame.coalesce(1).write.mode('overwrite').parquet(path)
    saved = spark.read.parquet(path)
    counts[prefix] = saved.count()
    if saved.columns != frame.columns or counts[prefix] != frame.count():
        raise ValueError('Parquet verification failed')

if counts['processed'] + counts['quarantine'] != counts['input']:
    raise ValueError('Unreconciled activity')

s3.put_object(
    Bucket=bucket,
    Key=f'reports/date={day}/activity_reconciliation.json',
    Body=json.dumps(counts, indent=2, allow_nan=False).encode(),
)
print('RetailX activity', counts)
