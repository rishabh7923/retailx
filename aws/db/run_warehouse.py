"""Deploy the private warehouse job and save its committed run summaries."""
import json
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

root = Path(__file__).resolve().parent
session = boto3.Session(region_name='ap-southeast-2')
glue, logs, s3 = [session.client(service,config=Config(retries={'mode':'standard','total_max_attempts':10}))
                  for service in ('glue','logs','s3')]
name = 'retailx-warehouse'
passes = 2 if '--twice' in sys.argv else 1
if '--collect' in sys.argv:
    run = sys.argv[sys.argv.index('--collect')+1]
else:
    base = glue.get_job(JobName='retailx-db-check')['Job']
    role = glue.get_job(JobName='retailx-validate')['Job']['Role']
    params = base['DefaultArguments']
    bucket = params['--bucket']
    shared, marker, _ = (root/'job.py').read_text().partition('loader = credentials(args.loader)')
    if not marker:
        raise ValueError('Cannot locate JDBC helpers')
    body = shared.replace("socketTimeout='45'","socketTimeout='540'")+(root/'refresh.py').read_text()
    compile(body,'refresh.py','exec')
    key = 'scripts/db/refresh.py'
    s3.put_object(Bucket=bucket,Key=key,Body=body.encode())
    config = dict(Role=role,GlueVersion='5.0',WorkerType='G.1X',NumberOfWorkers=2,Timeout=18,MaxRetries=0,
                  Connections=base['Connections'],ExecutionProperty=dict(MaxConcurrentRuns=1),
                  Command=dict(Name='glueetl',PythonVersion='3',ScriptLocation=f's3://{bucket}/{key}'),
                  DefaultArguments=params)
    try:
        glue.create_job(Name=name,**config)
    except glue.exceptions.AlreadyExistsException:
        glue.update_job(JobName=name,JobUpdate=config)
    run = glue.start_job_run(JobName=name,Arguments={'--passes':str(passes)})['JobRunId']
print(run,flush=True)
while True:
    state = glue.get_job_run(JobName=name,RunId=run)['JobRun']
    if state['JobRunState']=='SUCCEEDED':
        break
    if state['JobRunState'] not in ('RUNNING','STARTING','WAITING','STOPPING'):
        raise RuntimeError(state.get('ErrorMessage',state['JobRunState']))
    time.sleep(12)
for _ in range(8):
    pages = logs.get_paginator('filter_log_events').paginate(logGroupName='/aws-glue/jobs/output',
                                                            logStreamNamePrefix=run)
    results = [json.loads(line.split('RetailXWarehouse ',1)[1])
               for page in pages for event in page['events'] for line in event['message'].splitlines()
               if line.startswith('RetailXWarehouse ')]
    if len(results)==passes:
        break
    time.sleep(5)
else:
    raise ValueError('Missing warehouse output in CloudWatch')
summary = dict(glue_run=run,seconds=state['ExecutionTime'],commits=results)
print(summary)
(root.parents[1]/'reports'/'warehouse.json').write_text(json.dumps(summary,indent=2)+'\n')
