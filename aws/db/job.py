"""Private Glue JDBC bootstrap and repeatable loader smoke test."""
import argparse
import json
import uuid
import boto3
from pyspark.sql import SparkSession

parser = argparse.ArgumentParser()
for arg in ('host','loader','admin','bucket','retire_reporting'):
    parser.add_argument('--'+arg)
args, _ = parser.parse_known_args()
jvm = SparkSession.builder.getOrCreate().sparkContext._jvm
secrets = boto3.client('secretsmanager', region_name='ap-southeast-2')
s3 = boto3.client('s3', region_name='ap-southeast-2')


def read(name):
    return s3.get_object(Bucket=args.bucket, Key='scripts/db/'+name)['Body'].read()


def credentials(arn):
    return json.loads(secrets.get_secret_value(SecretId=arn)['SecretString'])


with open('/tmp/retailx-ca.pem','wb') as cert:
    cert.write(read('ca.pem'))


def connect(secret):
    props = jvm.java.util.Properties()
    for key, value in dict(user=secret['username'], password=secret['password'],
                           sslmode='verify-full', sslrootcert='/tmp/retailx-ca.pem',
                           connectTimeout='15',socketTimeout='45').items():
        props.setProperty(key, value)
    db = jvm.org.postgresql.Driver().connect('jdbc:postgresql://'+args.host+':5432/retailx',props)
    db.setAutoCommit(False)
    return db


def scalar(stmt, sql):
    result = stmt.executeQuery(sql)
    if not result.next():
        raise ValueError('Expected one row')
    return result.getString(1)


def probe(db, stmt):
    point = db.setSavepoint()
    stmt.execute(read('raw_probe.sql').decode())
    db.rollback(point)
    db.releaseSavepoint(point)


loader = credentials(args.loader)
if args.admin:
    db = connect(credentials(args.admin))
    try:
        stmt = db.createStatement()
        if scalar(stmt,"SELECT count(*) FROM pg_roles WHERE rolname='retailx_loader'") == '0':
            bind = db.prepareStatement("SELECT set_config('retailx.initial_password', ?, true)")
            bind.setString(1, loader['password'])
            bind.execute()
            bind.close()
            stmt.execute("""DO $$ BEGIN
                EXECUTE format('CREATE ROLE retailx_loader LOGIN PASSWORD %L',
                               current_setting('retailx.initial_password'));
                END $$""")
        stmt.execute("SET LOCAL lock_timeout='10s'")
        stmt.execute(read('schema.sql').decode())
        raw_count = scalar(stmt,'SELECT count(*) FROM raw.record')
        probe(db, stmt)
        stmt.execute(read('retire_incoming.sql').decode())
        if scalar(stmt,'SELECT count(*) FROM raw.record') != raw_count:
            raise ValueError('Migration changed raw count')
        print('RetailX raw rows preserved:',raw_count)
        schemas = "('raw','audit','stage','quality','dw')"
        if scalar(stmt, 'SELECT count(*) FROM pg_namespace WHERE nspname IN '+schemas) != '5':
            raise ValueError('Missing schemas')
        tables = scalar(stmt, "SELECT count(*) FROM pg_tables WHERE schemaname IN "+schemas)
        if int(tables) < 14:
            raise ValueError('Incomplete migration')
        if args.retire_reporting == 'yes':
            stmt.execute(read('retire_reporting.sql').decode())
        db.commit()
        print('RetailX schema commit:',tables,'tables in five schemas')
    finally:
        db.close()

db = connect(loader)
try:
    stmt = db.createStatement()
    if args.retire_reporting == 'yes':
        if scalar(stmt, "SELECT count(*) FROM pg_namespace WHERE nspname='reporting'") != '0':
            raise ValueError('Retirement failed')
        print('RetailX verified reporting schema absent after commit')
    tls = scalar(stmt, 'SELECT version FROM pg_stat_ssl WHERE pid=pg_backend_pid() AND ssl')
    if scalar(stmt,"SELECT current_user") != 'retailx_loader' or not tls:
        raise ValueError('Unexpected identity or transport')
    if scalar(stmt,"SELECT to_regclass('stage.incoming') IS NULL") != 't':
        raise ValueError('Incoming table still present')
    if scalar(stmt,"SELECT has_schema_privilege('raw','USAGE')") != 'f':
        raise ValueError('Loader permissions too broad')
    probe(db, stmt)
    db.rollback()
    print('RetailX JDBC verified:',tls,'direct raw, incomplete batch, classification, replay and rollback passed')
finally:
    db.close()
