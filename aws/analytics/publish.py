"""Catalog a candidate, reconcile both engines, then advance the publication pointer."""
import csv
import io
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
import boto3
from botocore.config import Config

def publish(snapshot, output=None, run_business_queries=True):
    if not re.fullmatch('[a-f0-9]{16}',snapshot):
        raise ValueError('Invalid snapshot ID')
    root = Path(__file__).resolve().parent
    out = Path(output) if output else root.parents[1]/'reports/analytics'
    out.mkdir(parents=True,exist_ok=True)
    session = boto3.Session(region_name='ap-southeast-2')
    glue,s3,athena,kms,sts = [session.client(n,config=Config(retries=dict(mode='standard',total_max_attempts=10)))
                             for n in ('glue','s3','athena','kms','sts')]
    bucket = 'retailx-landing-'+sts.get_caller_identity()['Account']+'-ap-southeast-2'
    prefix = 'curated/snapshot='+snapshot+'/'
    db = 'retailx_'+snapshot
    group = 'retailx-analytics'
    pointer = 'curated/published.json'
    try:
        previous = s3.get_object(Bucket=bucket,Key=pointer)
        condition = {'IfMatch':previous['ETag']}
        if json.loads(previous['Body'].read())['snapshot']==snapshot:
            condition = None
    except s3.exceptions.NoSuchKey:
        condition = {'IfNoneMatch':'*'}


    def read(key):
        return s3.get_object(Bucket=bucket,Key=prefix+key)['Body'].read()


    manifest = json.loads(read('manifest.json'))
    if manifest['snapshot']!=snapshot:
        raise ValueError('Manifest mismatch')
    try:
        glue.create_database(DatabaseInput=dict(Name=db,Description='RetailX curated '+snapshot))
    except glue.exceptions.AlreadyExistsException:
        pass
    for name,info in manifest['tables'].items():
        location = f's3://{bucket}/{prefix}{name}/'
        descriptor = dict(Columns=info['columns'],Location=location,
            InputFormat='org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat',
            OutputFormat='org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat',
            SerdeInfo=dict(SerializationLibrary='org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'))
        try:
            glue.create_table(DatabaseName=db,TableInput=dict(Name=name,TableType='EXTERNAL_TABLE',
                              Parameters={'classification':'parquet'},StorageDescriptor=descriptor,PartitionKeys=[]))
        except glue.exceptions.AlreadyExistsException:
            if glue.get_table(DatabaseName=db,Name=name)['Table']['StorageDescriptor']['Location']!=location:
                raise ValueError('Unexpected catalog location')
    results = dict(OutputLocation=f's3://{bucket}/athena/results/',
                   EncryptionConfiguration=dict(EncryptionOption='SSE_KMS',KmsKey=kms.describe_key(KeyId='alias/aws/s3')['KeyMetadata']['Arn']))
    if not output and not any(w['Name']==group for w in athena.list_work_groups()['WorkGroups']):
        athena.create_work_group(Name=group,Configuration=dict(ResultConfiguration=results,
            EnforceWorkGroupConfiguration=True,BytesScannedCutoffPerQuery=100*1024**2))

    queries = {}
    if run_business_queries:
        for part in (root/'queries.sql').read_text().split('-- ')[1:]:
            label,sql = part.strip().split('\n',1)
            queries[label] = re.sub(r'\b(FROM|JOIN) (sales|inventory|store_calendar|activity)\b',
                                    rf'\1 {db}.\2',sql)
    queries['control'] = f"""SELECT count(*) AS sales_count,sum(net_amount) AS sales_net,
     (SELECT count(*) FROM {db}.inventory) AS inventory_count,
     (SELECT count(*) FROM {db}.activity) AS activity_count,
     (SELECT count(*) FROM {db}.store_calendar) AS calendar_count FROM {db}.sales"""


    def rows(data):
        return list(csv.reader(io.StringIO(data.decode('utf-8-sig'))))


    def validate(label):
        sql = queries[label]
        qid = athena.start_query_execution(QueryString=sql,QueryExecutionContext={'Database':db},
                                           WorkGroup=group,ResultConfiguration=results)['QueryExecutionId']
        while True:
            job = athena.get_query_execution(QueryExecutionId=qid)['QueryExecution']
            status = job['Status']
            if status['State']=='SUCCEEDED':
                break
            if status['State'] in ('CANCELLED','FAILED'):
                raise RuntimeError((label,qid,status.get('StateChangeReason')))
            time.sleep(2)
        key = job['ResultConfiguration']['OutputLocation'].split('/',3)[3]
        data = s3.get_object(Bucket=bucket,Key=key)['Body'].read()
        actual = rows(data)
        if label=='control':
            c = manifest['control']
            if list(map(Decimal,actual[1]))!=list(map(Decimal,[c['sales'],c['net'],c['inventory'],c['activity'],
                                                              manifest['tables']['store_calendar']['rows']])):
                raise ValueError('Control totals differ')
        else:
            expected = rows(read('evidence/'+label+'.csv'))
            if actual[0]!=expected[0] or sorted(actual[1:])!=sorted(expected[1:]):
                raise ValueError((label,'PostgreSQL/Athena mismatch',len(expected),len(actual)))
        print(label,qid,len(actual)-1,flush=True)
        return label,dict(id=qid,rows=len(actual)-1,bytes=job['Statistics']['DataScannedInBytes']),data


    with ThreadPoolExecutor(4) as pool:
        verified = list(pool.map(validate,queries))
    expected_checks = 11 if run_business_queries else 1
    if len(verified)!=expected_checks:
        raise ValueError('Incomplete check set')
    manifest['athena']={name:stats for name,stats,_ in verified}
    manifest.update(database=db,workgroup=group,business_queries_executed=run_business_queries)
    for label,_,data in verified:
        (out/(label+'.csv')).write_bytes(data)
    if run_business_queries:
        for label in ['before','after']:
            (out/(label+'.json')).write_bytes(read('evidence/'+label+'.json'))
        (out/'athena.sql').write_text('\n\n'.join('-- '+label+'\n'+sql for label,sql in queries.items()))
    payload = json.dumps(manifest,indent=2).encode()
    if condition:
        s3.put_object(Bucket=bucket,Key=pointer,Body=payload,**condition)
    (out/'published.json').write_bytes(payload)
    print('Verified',db,manifest['before_ms'],manifest['after_ms'])

    return manifest


if __name__ == '__main__':
    publish(sys.argv[1])
