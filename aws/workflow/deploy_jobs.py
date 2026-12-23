"""Deploy updated Glue scripts & IAM policies for the incremental workflow (no manifest required).

Updates:
  - retailx-customer-activity-transform (reads raw/incremental/* and raw/source=customer_activity/*)
  - retailx-validate (reads workflow/runs/*, raw/*, activity parquet, writes reports/date=*/database/*)
"""
import json
import time
from pathlib import Path

import boto3

REGION = 'ap-southeast-2'
ROOT = Path(__file__).resolve().parents[1]
session = boto3.Session(region_name=REGION)
account = session.client('sts').get_caller_identity()['Account']
bucket = f'retailx-landing-{account}-{REGION}'
base = f'arn:aws:s3:::{bucket}'
s3, iam, glue = [session.client(n) for n in ('s3', 'iam', 'glue')]


def allow(actions, resources):
    return dict(Effect='Allow', Action=actions.split(), Resource=resources)


def deploy_activity():
    role_name = 'AWSGlueServiceRole-retailx-activity'
    role_arn = iam.get_role(RoleName=role_name)['Role']['Arn']
    script_key = 'scripts/activity.py'
    policy = dict(Version='2012-10-17', Statement=[
        allow('s3:ListBucket s3:GetBucketLocation s3:ListBucketMultipartUploads', base),
        allow('s3:GetObject s3:GetObjectVersion', [
            f'{base}/{script_key}',
            f'{base}/raw/source=customer_activity/*',
            f'{base}/raw/incremental/*',
        ]),
        allow('s3:PutObject', [f'{base}/reports/date=*/activity_reconciliation.json']),
        allow('s3:GetObject s3:PutObject s3:DeleteObject s3:AbortMultipartUpload s3:ListMultipartUploadParts', [
            f'{base}/tmp/activity/*',
            f'{base}/processed/customer_activity/*',
            f'{base}/quarantine/customer_activity/*',
            f'{base}/processed/customer_activity_$folder$',
            f'{base}/quarantine/customer_activity_$folder$',
        ]),
        allow('logs:CreateLogGroup logs:CreateLogStream logs:PutLogEvents logs:AssociateKmsKey',
              f'arn:aws:logs:{REGION}:{account}:log-group:/aws-glue/*'),
    ])
    iam.put_role_policy(RoleName=role_name, PolicyName='RetailXJob', PolicyDocument=json.dumps(policy))
    body = (ROOT / 'glue/activity.py').read_bytes()
    compile(body, script_key, 'exec')
    s3.put_object(Bucket=bucket, Key=script_key, Body=body)
    config = dict(
        Role=role_arn,
        GlueVersion='5.0',
        WorkerType='G.1X',
        NumberOfWorkers=2,
        Timeout=10,
        MaxRetries=0,
        ExecutionProperty={'MaxConcurrentRuns': 1},
        Command=dict(Name='glueetl', PythonVersion='3', ScriptLocation=f's3://{bucket}/{script_key}'),
        DefaultArguments={'--bucket': bucket, '--TempDir': f's3://{bucket}/tmp/activity/'},
    )
    glue.update_job(JobName='retailx-customer-activity-transform', JobUpdate=config)
    print('Updated retailx-customer-activity-transform')


def deploy_validate():
    role_name = 'AWSGlueServiceRole-retailx-validate'
    role_arn = iam.get_role(RoleName=role_name)['Role']['Arn']
    base_job = glue.get_job(JobName='retailx-db-check')['Job']
    base_args = base_job['DefaultArguments']
    policy = iam.get_role_policy(RoleName='AWSGlueServiceRole-retailx-db', PolicyName='RetailXDatabase')['PolicyDocument']
    for stmt in policy['Statement']:
        if 'secretsmanager:GetSecretValue' in stmt['Action']:
            stmt['Resource'] = [base_args['--loader']]
    policy['Statement'] += [
        dict(Effect='Allow', Action=['s3:GetObjectVersion', 's3:GetObject'],
             Resource=[f'{base}/{p}' for p in (
                 'raw/*', 'workflow/runs/*', 'processed/customer_activity/*',
                 'quarantine/customer_activity/*', 'reports/date=*/*',
             )]),
        dict(Effect='Allow', Action='s3:PutObject', Resource=f'{base}/reports/date=*/database/*'),
    ]
    iam.put_role_policy(RoleName=role_name, PolicyName='RetailXLoad', PolicyDocument=json.dumps(policy))
    db_dir = ROOT / 'db'
    body = (db_dir / 'job.py').read_text().split('loader = credentials(args.loader)')[0].replace(
        "socketTimeout='45'", "socketTimeout='540'"
    )
    body += (db_dir / 'ingest.py').read_text()
    compile(body, 'ingest.py', 'exec')
    s3.put_object(Bucket=bucket, Key='scripts/db/ingest.py', Body=body.encode())
    params = {
        '--bucket': bucket,
        '--host': base_args['--host'],
        '--loader': base_args['--loader'],
        '--TempDir': f's3://{bucket}/tmp/db/',
    }
    config = dict(
        Role=role_arn,
        GlueVersion='5.0',
        WorkerType='G.1X',
        NumberOfWorkers=2,
        Timeout=15,
        MaxRetries=0,
        Connections=base_job['Connections'],
        ExecutionProperty=dict(MaxConcurrentRuns=1),
        Command=dict(Name='glueetl', PythonVersion='3', ScriptLocation=f's3://{bucket}/scripts/db/ingest.py'),
        DefaultArguments=params,
    )
    glue.update_job(JobName='retailx-validate', JobUpdate=config)
    print('Updated retailx-validate')


if __name__ == '__main__':
    deploy_activity()
    deploy_validate()
    time.sleep(2)
