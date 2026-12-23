"""Create the dedicated Sydney network and PostgreSQL database."""
import json
import boto3

resources = {}
def add(name, service, **props):
    resources[name] = {'Type':'AWS::'+service,'Properties':props}
    return {'Ref':name}

vpc = add('Network','EC2::VPC',CidrBlock='10.72.0.0/16',EnableDnsSupport=True,EnableDnsHostnames=True,
          Tags=[dict(Key='Name',Value='retailx-private')])
routes = add('Routes','EC2::RouteTable',VpcId=vpc)
subnets = []
for i in range(2):
    subnet = add('Subnet'+str(i),'EC2::Subnet',VpcId=vpc,CidrBlock=f'10.72.{i}.0/24',
                 AvailabilityZone={'Fn::Select':[i,{'Fn::GetAZs':''}]},MapPublicIpOnLaunch=False)
    add('RouteLink'+str(i),'EC2::SubnetRouteTableAssociation',SubnetId=subnet,RouteTableId=routes)
    subnets.append(subnet)

def group(name):
    return add(name,'EC2::SecurityGroup',VpcId=vpc,GroupDescription='RetailX '+name)

worker, db, endpoint = map(group,['GlueWorkers','DatabaseAccess','SecretAccess'])
for name,target,port in [('WorkerTraffic',worker,None),('Postgres',db,5432),('HTTPS',endpoint,443)]:
    ports = dict(FromPort=port,ToPort=port) if port else {}
    add(name,'EC2::SecurityGroupIngress',GroupId=target,SourceSecurityGroupId=worker,
        IpProtocol='tcp' if port else '-1',**ports)
add('Storage','EC2::VPCEndpoint',VpcId=vpc,ServiceName='com.amazonaws.ap-southeast-2.s3',
    RouteTableIds=[routes],VpcEndpointType='Gateway')
add('Secrets','EC2::VPCEndpoint',VpcId=vpc,ServiceName='com.amazonaws.ap-southeast-2.secretsmanager',
    VpcEndpointType='Interface',SubnetIds=subnets[:1],SecurityGroupIds=[endpoint],PrivateDnsEnabled=True)
groupname = add('DatabaseSubnets','RDS::DBSubnetGroup',DBSubnetGroupDescription='RetailX private',SubnetIds=subnets)
add('Database','RDS::DBInstance',DBInstanceIdentifier='retailx-postgres',DBName='retailx',
    Engine='postgres',EngineVersion='17.12',DBInstanceClass='db.t4g.micro',AllocatedStorage='20',
    StorageType='gp3',StorageEncrypted=True,PubliclyAccessible=False,MultiAZ=False,
    MasterUsername='retailx_admin',ManageMasterUserPassword=True,BackupRetentionPeriod=1,
    DBSubnetGroupName=groupname,VPCSecurityGroups=[db],CopyTagsToSnapshot=True)
resources['Database']['DeletionPolicy']='Snapshot'
loader = add('Loader','SecretsManager::Secret',Name='retailx/postgres/loader',
    GenerateSecretString=dict(SecretStringTemplate='{"username":"retailx_loader"}',
                              GenerateStringKey='password',PasswordLength=36,ExcludePunctuation=True))
outputs = dict(Subnet=subnets[0],Worker=worker,Loader=loader,
               Host={'Fn::GetAtt':['Database','Endpoint.Address']},
               Admin={'Fn::GetAtt':['Database','MasterUserSecret.SecretArn']})
template = dict(Resources=resources,Outputs={k:{'Value':v} for k,v in outputs.items()})
if __name__ == '__main__':
    client = boto3.client('cloudformation',region_name='ap-southeast-2')
    print(client.create_stack(StackName='retailx-db',TemplateBody=json.dumps(template),
                              Tags=[dict(Key='Project',Value='RetailX')])['StackId'])
