"""Deploy a VPC-bound Glue job, temporarily enabling owner access for migration."""
import json
import sys
import time
from pathlib import Path
from urllib.request import urlopen

import boto3

region = 'ap-southeast-2'
session = boto3.Session(region_name=region)
cf, glue, iam, s3, ec2 = [session.client(x) for x in ('cloudformation','glue','iam','s3','ec2')]
account = session.client('sts').get_caller_identity()['Account']
bucket = f'retailx-landing-{account}-{region}'
folder = Path(__file__).parent
role = 'AWSGlueServiceRole-retailx-db'
job = 'retailx-db-check'
name = 'retailx-private'
migrate = '--migrate' in sys.argv
while True:
    stack = cf.describe_stacks(StackName='retailx-db')['Stacks'][0]
    if stack['StackStatus'] in ('CREATE_COMPLETE','UPDATE_COMPLETE'):
        break
    if stack['StackStatus'] not in ('CREATE_IN_PROGRESS','UPDATE_IN_PROGRESS','UPDATE_COMPLETE_CLEANUP_IN_PROGRESS'):
        raise RuntimeError(stack['StackStatus'])
    time.sleep(15)
out = {x['OutputKey']:x['OutputValue'] for x in stack['Outputs']}
subnet = ec2.describe_subnets(SubnetIds=[out['Subnet']])['Subnets'][0]
network = dict(SubnetId=out['Subnet'],SecurityGroupIdList=[out['Worker']],
               AvailabilityZone=subnet['AvailabilityZone'])
connection = dict(Name=name, ConnectionType='NETWORK',PhysicalConnectionRequirements=network,
                  ConnectionProperties={})
try:
    glue.create_connection(ConnectionInput=connection)
except glue.exceptions.AlreadyExistsException:
    glue.update_connection(Name=name, ConnectionInput=connection)
trust = dict(Version='2012-10-17',Statement=[dict(Effect='Allow',Principal={'Service':'glue.amazonaws.com'},
                                                Action='sts:AssumeRole')])
try:
    arn = iam.create_role(RoleName=role,AssumeRolePolicyDocument=json.dumps(trust))['Role']['Arn']
except iam.exceptions.EntityAlreadyExistsException:
    arn = iam.get_role(RoleName=role)['Role']['Arn']
base = 'arn:aws:s3:::'+bucket


def allow(actions, resources):
    return dict(Effect='Allow', Action=actions.split(), Resource=resources)


def permissions(owner):
    statements = [
        allow('s3:GetObject',base+'/scripts/db/*'),
        allow('s3:GetBucketLocation s3:ListBucket',base),
        allow('s3:PutObject s3:GetObject s3:DeleteObject',base+'/tmp/db/*'),
        allow('secretsmanager:GetSecretValue',[out['Loader']]+([out['Admin']] if owner else [])),
        allow('logs:CreateLogGroup logs:CreateLogStream logs:PutLogEvents',
              f'arn:aws:logs:{region}:{account}:log-group:/aws-glue/*'),
        allow('glue:GetConnection',[f'arn:aws:glue:{region}:{account}:{p}' for p in ('catalog','connection/'+name)]),
        allow('ec2:DescribeNetworkInterfaces ec2:DescribeVpcEndpoints ec2:DescribeVpcAttribute '
              'ec2:DescribeSubnets ec2:DescribeSecurityGroups ec2:DescribeRouteTables '
              'ec2:DescribeAvailabilityZones ec2:DescribeVpcs','*'),
        allow('ec2:CreateNetworkInterface',[f'arn:aws:ec2:{region}:{account}:'+v for v in
             ('network-interface/*','subnet/'+out['Subnet'],'security-group/'+out['Worker'])]),
        allow('ec2:DeleteNetworkInterface ec2:CreateTags ec2:DeleteTags',
              f'arn:aws:ec2:{region}:{account}:network-interface/*'),
    ]
    iam.put_role_policy(RoleName=role,PolicyName='RetailXDatabase',
                        PolicyDocument=json.dumps(dict(Version='2012-10-17',Statement=statements)))


with urlopen(f'https://truststore.pki.rds.amazonaws.com/{region}/{region}-bundle.pem',timeout=30) as response:
    pem = response.read()
if b'BEGIN CERTIFICATE' not in pem:
    raise ValueError('Missing CA certificates')
migration = b'\n'.join((folder/f).read_bytes() for f in
                         ('schema.sql','validation.sql','warehouse.sql','export_access.sql'))
for key, body in [('ca.pem',pem),('job.py',(folder/'job.py').read_bytes()),
                  ('schema.sql',migration),
                  ('raw_probe.sql',(folder/'raw_probe.sql').read_bytes()),
                  ('retire_incoming.sql',(folder/'retire_incoming.sql').read_bytes())]:
    s3.put_object(Bucket=bucket,Key='scripts/db/'+key,Body=body)
config = dict(Role=arn,GlueVersion='5.0',WorkerType='G.1X',NumberOfWorkers=2,Timeout=8,MaxRetries=0,
              Connections=dict(Connections=[name]), ExecutionProperty=dict(MaxConcurrentRuns=1),
              Command=dict(Name='glueetl',PythonVersion='3',ScriptLocation=f's3://{bucket}/scripts/db/job.py'),
              DefaultArguments={'--bucket':bucket,'--host':out['Host'],'--loader':out['Loader'],
                                '--TempDir':f's3://{bucket}/tmp/db/'})
retire = '--retire-reporting' in sys.argv
if retire:
    if not migrate:
        raise ValueError('Retirement requires --migrate')
    s3.put_object(Bucket=bucket,Key='scripts/db/retire_reporting.sql',
                  Body=(folder/'retire_reporting.sql').read_bytes())
permissions(False)
time.sleep(10)
try:
    glue.create_job(Name=job,**config)
except glue.exceptions.AlreadyExistsException:
    glue.update_job(JobName=job,JobUpdate=config)
try:
    if migrate:
        permissions(True)
        time.sleep(8)
    arguments = {'--admin':out['Admin']} if migrate else {}
    if retire:
        arguments['--retire_reporting']='yes'
    run = glue.start_job_run(JobName=job,Arguments=arguments)['JobRunId']
    print(run,flush=True)
    while True:
        status = glue.get_job_run(JobName=job,RunId=run)['JobRun']
        if status['JobRunState'] not in ('STARTING','RUNNING','WAITING','STOPPING'):
            print(status['JobRunState'],status.get('ErrorMessage',''),status.get('ExecutionTime'))
            sys.exit(int(status['JobRunState'] != 'SUCCEEDED'))
        time.sleep(12)
finally:
    if migrate:
        permissions(False)
