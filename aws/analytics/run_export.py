"""Create an isolated candidate snapshot from a consistent warehouse read."""
import json
import time
import uuid
from pathlib import Path
import boto3

root = Path(__file__).resolve().parent
session = boto3.Session(region_name='ap-southeast-2')
glue,iam,s3 = [session.client(n) for n in ('glue','iam','s3')]
base = glue.get_job(JobName='retailx-db-check')['Job']
params = base['DefaultArguments']
bucket = params['--bucket']
role = 'AWSGlueServiceRole-retailx-export'
trust = dict(Version='2012-10-17',Statement=[dict(Effect='Allow',Principal={'Service':'glue.amazonaws.com'},
                                                Action='sts:AssumeRole')])
try:
    arn = iam.create_role(RoleName=role,AssumeRolePolicyDocument=json.dumps(trust))['Role']['Arn']
except iam.exceptions.EntityAlreadyExistsException:
    arn = iam.get_role(RoleName=role)['Role']['Arn']
policy = iam.get_role_policy(RoleName='AWSGlueServiceRole-retailx-db',PolicyName='RetailXDatabase')['PolicyDocument']
for stmt in policy['Statement']:
    if 'secretsmanager:GetSecretValue' in stmt['Action']:
        stmt['Resource']=[params['--loader']]
policy['Statement'].append(dict(Effect='Allow',Action='s3:PutObject',Resource=f'arn:aws:s3:::{bucket}/curated/snapshot=*/*'))
iam.put_role_policy(RoleName=role,PolicyName='RetailXExport',PolicyDocument=json.dumps(policy))
shared = (root.parent/'db/job.py').read_text().split('loader = credentials(args.loader)')[0]
body = shared.replace("socketTimeout='45'","socketTimeout='540'")+(root/'export.py').read_text()
compile(body,'export.py','exec')
for key,code in [('export.py',body),('datasets.sql',(root/'datasets.sql').read_text()),('queries.sql',(root/'queries.sql').read_text()),('before.sql',(root/'before.sql').read_text())]:
    s3.put_object(Bucket=bucket,Key='scripts/db/'+key,Body=code.encode())
job = 'retailx-export'
config = dict(Role=arn,GlueVersion='5.0',WorkerType='G.1X',NumberOfWorkers=2,Timeout=12,MaxRetries=0,
              Connections=base['Connections'],ExecutionProperty=dict(MaxConcurrentRuns=1),
              Command=dict(Name='glueetl',PythonVersion='3',ScriptLocation=f's3://{bucket}/scripts/db/export.py'),
              DefaultArguments=params)
time.sleep(8)
try:
    glue.create_job(Name=job,**config)
except glue.exceptions.AlreadyExistsException:
    glue.update_job(JobName=job,JobUpdate=config)
snapshot = uuid.uuid4().hex[:16]
run = glue.start_job_run(JobName=job,Arguments={'--snapshot':snapshot})['JobRunId']
print(snapshot,run,flush=True)
while True:
    state = glue.get_job_run(JobName=job,RunId=run)['JobRun']
    if state['JobRunState']=='SUCCEEDED':
        break
    if state['JobRunState'] not in ('RUNNING','STARTING','WAITING','STOPPING'):
        raise RuntimeError(state.get('ErrorMessage',state['JobRunState']))
    time.sleep(12)
print('Ready for Athena',snapshot)
