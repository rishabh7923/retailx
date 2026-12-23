"""Start the RetailX Step Functions pipeline (daily or initial mode) or resume an ARN.

Usage:
  .venv/bin/python aws/workflow/run.py YYYY-MM-DD            # mode='daily'
  .venv/bin/python aws/workflow/run.py --initial YYYY-MM-DD  # mode='initial'
  .venv/bin/python aws/workflow/run.py <execution-arn>       # resume monitoring
"""
import json
import sys
import time
from datetime import date
from pathlib import Path
import boto3
from botocore.config import Config

session = boto3.Session(region_name='ap-southeast-2')
sfn = session.client('stepfunctions', config=Config(retries=dict(mode='standard', total_max_attempts=12)))
account = session.client('sts').get_caller_identity()['Account']
machine = f'arn:aws:states:ap-southeast-2:{account}:stateMachine:retailx-daily'

args = sys.argv[1:]
mode = 'daily'
if args and args[0] == '--initial':
    mode = 'initial'
    args = args[1:]
target = args[0]
if target.startswith('arn:'):
    arn = target
else:
    day = date.fromisoformat(target).isoformat()
    payload = {'delivery': day, 'mode': mode}
    arn = sfn.start_execution(stateMachineArn=machine, input=json.dumps(payload))['executionArn']

print(arn, flush=True)
last = None
while True:
    run = sfn.describe_execution(executionArn=arn)
    events = sfn.get_execution_history(executionArn=arn, maxResults=250)['events']
    entered = [e['stateEnteredEventDetails']['name'] for e in events if 'stateEnteredEventDetails' in e]
    if entered != last:
        print(entered, flush=True)
        last = entered
    if run['status'] != 'RUNNING':
        break
    time.sleep(25)

evidence = dict(
    execution=arn,
    status=run['status'],
    states=entered,
    start=run['startDate'].isoformat(),
    stop=run['stopDate'].isoformat(),
    output=json.loads(run.get('output', '{}')),
)
print(evidence)
folder = Path(__file__).resolve().parents[2] / 'reports/workflow'
folder.mkdir(parents=True, exist_ok=True)
(folder / (run['name'] + '.json')).write_text(json.dumps(evidence, indent=2) + '\n')
if run['status'] != 'SUCCEEDED':
    for event in events:
        for key in ('taskFailedEventDetails', 'lambdaFunctionFailedEventDetails'):
            if key in event:
                print(str(event[key])[:700])
    sys.exit(1)
