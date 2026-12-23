"""Read execution evidence and verify a completed incremental Step Functions run."""
import json
import sys
from pathlib import Path

import boto3

folder = Path(__file__).resolve().parents[2] / 'reports/workflow'
folder.mkdir(parents=True, exist_ok=True)
session = boto3.Session(region_name='ap-southeast-2')
sfn, glue, s3, logs = [session.client(n) for n in ('stepfunctions', 'glue', 's3', 'logs')]
arn = sys.argv[1]
run = sfn.describe_execution(executionArn=arn)
bucket = 'retailx-landing-' + arn.split(':')[4] + '-ap-southeast-2'


def require(ok, label):
    if not ok:
        raise ValueError(label)


def get(key, **kwargs):
    return json.loads(s3.get_object(Bucket=bucket, Key=key, **kwargs)['Body'].read())


events = [e for p in sfn.get_paginator('get_execution_history').paginate(executionArn=arn) for e in p['events']]
states = [e['stateEnteredEventDetails']['name'] for e in events if 'stateEnteredEventDetails' in e]
submitted = [json.loads(e['taskSubmittedEventDetails']['output']) for e in events if e['type'] == 'TaskSubmitted']
jobs = {}
for task in submitted:
    name = task['JobName']
    job = glue.get_job_run(JobName=name, RunId=task['JobRunId'])['JobRun']
    jobs[name] = dict(id=job['Id'], state=job['JobRunState'], seconds=job['ExecutionTime'])
    require(job['JobRunState'] == 'SUCCEEDED', name)

log_events = [e for p in logs.get_paginator('filter_log_events').paginate(
    logGroupName='/aws/vendedlogs/states/retailx-daily',
    filterPattern='"' + arn + '"',
    startTime=int(run['startDate'].timestamp() * 1000) - 5000,
) for e in p['events']]
require(log_events, 'Missing execution logs')

evidence = dict(
    execution=arn,
    status=run['status'],
    states=states,
    cloudwatch_events=len(log_events),
    start=run['startDate'].isoformat(),
    stop=run['stopDate'].isoformat(),
    jobs=jobs,
)
if '--missing' in sys.argv:
    require(run['status'] == 'FAILED' and states == ['DiscoverFiles', 'FailureNotice', 'Failed'] and not jobs,
            'Unexpected failure path')
else:
    require(run['status'] == 'SUCCEEDED', 'Run did not succeed')
    output = json.loads(run['output'])
    batch = output['batch']
    expected_jobs = 4 if batch['has_activity'] else 3
    require(len(jobs) == expected_jobs, f'Expected {expected_jobs} Glue jobs, got {len(jobs)}')
    require(('FlattenActivity' in states) == batch['has_activity'], 'Choice routing mismatch')
    descriptor = get(batch['batch_key'])
    require(descriptor['batch_version'] == batch['batch_version'], 'Batch descriptor mismatch')
    manifest = get('curated/published.json')
    require(manifest['snapshot'] == batch['snapshot']
            and manifest['database'] == 'retailx_curated'
            and manifest['business_queries_executed'] is False
            and len(manifest['athena']) == 1
            and manifest['control'] == output['publication']['control'], 'Publication mismatch')
    tables = session.client('glue').get_tables(DatabaseName='retailx_curated')['TableList']
    require({t['Name'] for t in tables} == set(manifest['tables']), 'Missing catalog tables')
    require(not get('workflow/lease.json').get('owner'), 'Lease still held')
    evidence.update(output=output, athena=manifest['athena'])
    (folder / 'published.json').write_text(json.dumps(manifest, indent=2) + '\n')

require(any(e['type'] == 'TaskSucceeded' and e['taskSucceededEventDetails']['resourceType'] == 'sns' for e in events),
        'Status publication failed')
evidence['sns_publish'] = 'SUCCEEDED'
(folder / (run['name'] + '.json')).write_text(json.dumps(evidence, indent=2) + '\n')
print(run['status'], len(jobs), 'Glue jobs,', len(log_events), 'CloudWatch events. Verified.')
