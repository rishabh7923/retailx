"""Provision the single RetailX Step Functions state machine in Sydney.

Supports both ingestion paths via input parameter `mode` (default: 'daily'):
  - {"delivery": "YYYY-MM-DD"}                     -> daily (raw/incremental/date=...)
  - {"delivery": "YYYY-MM-DD", "mode": "daily"}    -> daily (raw/incremental/date=...)
  - {"delivery": "YYYY-MM-DD", "mode": "initial"}  -> initial (raw/source=*/date=...)
"""
import io
import json
import time
import zipfile
from pathlib import Path
import boto3

root = Path(__file__).resolve().parent
region = 'ap-southeast-2'
session = boto3.Session(region_name=region)
iam, fn, sfn, sns, logs, scheduler, kms, sts = [
    session.client(n) for n in ('iam', 'lambda', 'stepfunctions', 'sns', 'logs', 'scheduler', 'kms', 'sts')
]
account = sts.get_caller_identity()['Account']
bucket = f'retailx-landing-{account}-{region}'
base = 'arn:aws:s3:::' + bucket
name = 'retailx-daily'
machine = f'arn:aws:states:{region}:{account}:stateMachine:{name}'
function = 'retailx-control'
function_arn = f'arn:aws:lambda:{region}:{account}:function:{function}'
topic = sns.create_topic(Name='retailx-pipeline-status')['TopicArn']
group = '/aws/vendedlogs/states/' + name
for g in (group, '/aws/lambda/' + function):
    try:
        logs.create_log_group(logGroupName=g)
    except logs.exceptions.ResourceAlreadyExistsException:
        pass
    logs.put_retention_policy(logGroupName=g, retentionInDays=14)


def allow(actions, resources):
    return dict(Effect='Allow', Action=actions.split(), Resource=resources)


def role(label, service, statements):
    title = 'retailx-' + label
    trust = dict(
        Version='2012-10-17',
        Statement=[dict(Effect='Allow', Principal={'Service': service + '.amazonaws.com'}, Action='sts:AssumeRole')],
    )
    try:
        arn = iam.create_role(RoleName=title, AssumeRolePolicyDocument=json.dumps(trust))['Role']['Arn']
    except iam.exceptions.EntityAlreadyExistsException:
        arn = iam.get_role(RoleName=title)['Role']['Arn']
    policy = dict(Version='2012-10-17', Statement=statements)
    iam.put_role_policy(RoleName=title, PolicyName='RetailX', PolicyDocument=json.dumps(policy))
    (root / (label + '.json')).write_text(json.dumps(policy, indent=2) + '\n')
    return arn


catalog = f'arn:aws:glue:{region}:{account}:'
logbase = f'arn:aws:logs:{region}:{account}:log-group:'
key = kms.describe_key(KeyId='alias/aws/s3')['KeyMetadata']['Arn']

control = role('control', 'lambda', [
    allow('logs:CreateLogStream logs:PutLogEvents', logbase + '/aws/lambda/' + function + ':*'),
    allow('s3:GetBucketLocation s3:ListBucket s3:ListBucketVersions', base),
    allow('s3:GetObject', [base + '/' + k for k in ('workflow/lease.json', 'workflow/runs/*', 'curated/*', 'athena/results/*')]),
    allow('s3:PutObject', [base + '/' + k for k in ('workflow/lease.json', 'workflow/runs/*', 'curated/published.json', 'athena/results/*')]),
    allow('s3:DeleteObject s3:DeleteObjectVersion', base + '/curated/snapshot=*'),
    allow('glue:CreateDatabase glue:GetDatabase glue:CreateTable glue:GetTable glue:UpdateTable glue:DeleteTable glue:GetPartitions',
          [catalog + k for k in ('catalog', 'database/retailx_curated', 'table/retailx_curated/*')]),
    allow('athena:StartQueryExecution athena:GetQueryExecution athena:GetWorkGroup',
          f'arn:aws:athena:{region}:{account}:workgroup/retailx-analytics'),
    allow('kms:DescribeKey kms:Decrypt kms:GenerateDataKey', key),
])

jobs = ['retailx-customer-activity-transform', 'retailx-validate', 'retailx-warehouse', 'retailx-export']
execution = role('workflow', 'states', [
    allow('lambda:InvokeFunction', function_arn),
    allow('sns:Publish', topic),
    allow('glue:StartJobRun glue:GetJobRun glue:GetJobRuns glue:BatchStopJobRun', [catalog + 'job/' + j for j in jobs]),
    allow('logs:CreateLogDelivery logs:GetLogDelivery logs:UpdateLogDelivery logs:DeleteLogDelivery '
          'logs:ListLogDeliveries logs:PutResourcePolicy logs:DescribeResourcePolicies logs:DescribeLogGroups', '*'),
])
timer = role('timer', 'scheduler', [allow('states:StartExecution', machine)])

buf = io.BytesIO()
with zipfile.ZipFile(buf, 'w', zipfile.ZIP_DEFLATED) as z:
    z.write(root / 'control.py', 'control.py')

time.sleep(10)
config = dict(
    FunctionName=function,
    Role=control,
    Runtime='python3.13',
    Handler='control.handler',
    Timeout=180,
    MemorySize=1024,
    Environment={'Variables': {'BUCKET': bucket}},
)
try:
    fn.create_function(Code={'ZipFile': buf.getvalue()}, **config)
except fn.exceptions.ResourceConflictException:
    fn.update_function_code(FunctionName=function, ZipFile=buf.getvalue())
    fn.get_waiter('function_updated_v2').wait(FunctionName=function)
    fn.update_function_configuration(**config)
    fn.get_waiter('function_updated_v2').wait(FunctionName=function)
fn.get_waiter('function_active_v2').wait(FunctionName=function)


def catch(target):
    return [dict(ErrorEquals=['States.ALL'], ResultPath='$.error', Next=target)]


def task(action, path, target, failure, **extra):
    params = {'action': action, 'owner.$': '$$.Execution.Id', **extra}
    return dict(Type='Task', Resource=function_arn, Parameters=params, ResultPath=path, Next=target, Catch=catch(failure))


def glue_task(job_name, arguments, target):
    return dict(
        Type='Task',
        Resource='arn:aws:states:::glue:startJobRun.sync',
        Parameters=dict(JobName=job_name, Arguments=arguments),
        ResultPath=None,
        Next=target,
        Catch=catch('UnlockFailedRun'),
    )


def notify(outcome, target, message_expr):
    return dict(
        Type='Task',
        Resource='arn:aws:states:::sns:publish',
        Parameters={'TopicArn': topic, 'Subject': f'RetailX pipeline {outcome.upper()}', 'Message.$': message_expr},
        Next=target,
        ResultPath=None,
        Catch=catch(target),
    )


success_message = (
    "States.Format('RetailX pipeline SUCCEEDED | Mode: {} | Execution: {} | Delivery: {} | "
    "Database: {} | Sales rows: {} | Net revenue: {} | "
    "Business queries skipped in Lambda; run manually in Athena.', "
    "$.batch.mode, $$.Execution.Id, $.batch.delivery, $.publication.database, "
    "$.publication.control.sales, $.publication.control.net)"
)
failure_message = (
    "States.Format('RetailX pipeline FAILED | Execution: {} | Input: {} | Error: {} | "
    "Inspect Step Functions execution history for full details.', "
    "$$.Execution.Id, States.JsonToString($$.Execution.Input), States.JsonToString($.error))"
)

states = dict(
    DiscoverFiles=task('prepare', '$.batch', 'ActivityPresent', 'FailureNotice', **{'input.$': '$'}),
    ActivityPresent=dict(
        Type='Choice',
        Choices=[dict(Variable='$.batch.has_activity', BooleanEquals=True, Next='FlattenActivity')],
        Default='LoadDatabase',
    ),
    FlattenActivity=glue_task(
        'retailx-customer-activity-transform',
        {
            '--delivery.$': '$.batch.delivery',
            '--activity_key.$': '$.batch.activity_key',
            '--activity_version.$': '$.batch.activity_version',
        },
        'LoadDatabase',
    ),
    LoadDatabase=glue_task(
        'retailx-validate',
        {
            '--delivery.$': '$.batch.delivery',
            '--batch_key.$': '$.batch.batch_key',
        },
        'Warehouse',
    ),
    Warehouse=glue_task('retailx-warehouse', {}, 'Export'),
    Export=glue_task('retailx-export', {'--snapshot.$': '$.batch.snapshot'}, 'VerifyAndPublish'),
    VerifyAndPublish=task('publish', '$.publication', 'Unlock', 'UnlockFailedRun', **{'snapshot.$': '$.batch.snapshot'}),
    Unlock=task('release', None, 'SuccessNotice', 'FailureNotice'),
    UnlockFailedRun=task('release', None, 'FailureNotice', 'FailureNotice'),
    SuccessNotice=notify('succeeded', 'Complete', success_message),
    FailureNotice=notify('failed', 'Failed', failure_message),
    Complete={'Type': 'Succeed'},
    Failed=dict(Type='Fail', Error='RetailXBatchFailed', Cause='Inspect execution history for the failing state'),
)

definition = dict(StartAt='DiscoverFiles', TimeoutSeconds=7200, States=states)
(root / 'state_machine.json').write_text(json.dumps(definition, indent=2) + '\n')
params = dict(
    definition=json.dumps(definition),
    roleArn=execution,
    loggingConfiguration=dict(
        level='ALL',
        includeExecutionData=False,
        destinations=[{'cloudWatchLogsLogGroup': {'logGroupArn': logbase + group + ':*'}}],
    ),
)
if any(m['stateMachineArn'] == machine for m in sfn.list_state_machines()['stateMachines']):
    sfn.update_state_machine(stateMachineArn=machine, **params)
else:
    sfn.create_state_machine(name=name, type='STANDARD', **params)

try:
    scheduler.create_schedule(
        Name=name,
        State='DISABLED',
        ScheduleExpression='cron(0 23 * * ? *)',
        ScheduleExpressionTimezone='Asia/Kolkata',
        FlexibleTimeWindow={'Mode': 'OFF'},
        Target=dict(Arn=machine, RoleArn=timer, Input='{}', RetryPolicy={'MaximumRetryAttempts': 0}),
    )
except scheduler.exceptions.ConflictException:
    pass
print(machine)
