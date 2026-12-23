"""Read-only checks for the live RetailX database and latest Glue probe."""
import boto3

session = boto3.Session(region_name='ap-southeast-2')
rds, ec2, iam, glue, logs, cf = [session.client(x) for x in
                                ('rds','ec2','iam','glue','logs','cloudformation')]


def check(condition, message):
    if not condition:
        raise RuntimeError(message)
    print('PASS', message)


stack = cf.describe_stacks(StackName='retailx-db')['Stacks'][0]
out = {x['OutputKey']:x['OutputValue'] for x in stack['Outputs']}
db = rds.describe_db_instances(DBInstanceIdentifier='retailx-postgres')['DBInstances'][0]
check(db['DBInstanceStatus']=='available' and db['StorageEncrypted'] and not db['PubliclyAccessible']
      and db['Endpoint']['Address']==out['Host'], 'Private encrypted PostgreSQL '+db['EngineVersion'])
check(db['MasterUserSecret']['SecretStatus']=='active','RDS managed password active')
subnets = db['DBSubnetGroup']['Subnets']
check(len({s['SubnetAvailabilityZone']['Name'] for s in subnets})==2,'Two subnet availability zones')
groups = [x['VpcSecurityGroupId'] for x in db['VpcSecurityGroups']]
sg, = ec2.describe_security_groups(GroupIds=groups)['SecurityGroups']
rule, = sg['IpPermissions']
check(rule['FromPort']==rule['ToPort']==5432 and rule['IpProtocol']=='tcp' and
      not any(rule[k] for k in ('IpRanges','Ipv6Ranges','PrefixListIds')) and
      [g['GroupId'] for g in rule['UserIdGroupPairs']]==[out['Worker']], 'Only Glue SG on TCP 5432')
policy = iam.get_role_policy(RoleName='AWSGlueServiceRole-retailx-db',PolicyName='RetailXDatabase')
secret, = [s for s in policy['PolicyDocument']['Statement'] if 'secretsmanager:GetSecretValue' in s['Action']]
check(secret['Resource']==[out['Loader']], 'Job policy limited to loader secret')
run = glue.get_job_runs(JobName='retailx-db-check', MaxResults=1)['JobRuns'][0]
check(run['JobRunState']=='SUCCEEDED', 'Glue '+run['Id'])
pages = logs.get_paginator('filter_log_events').paginate(logGroupName='/aws-glue/jobs/output',
                                                         logStreamNamePrefix=run['Id'])
lines = [e['message'] for p in pages for e in p['events'] if 'RetailX' in e['message']]
check(any('RetailX JDBC verified' in line for line in lines), 'JDBC test logged')
for line in lines:
    print(line.strip())
