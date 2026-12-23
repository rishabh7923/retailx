"""Glue driver, prefixed with the common JDBC connection code."""
import io
import re
import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as pq

parser.add_argument('--snapshot',required=True)
args, _ = parser.parse_known_args()
snapshot = args.snapshot
prefix = 'curated/snapshot='+snapshot+'/'
db = connect(credentials(args.loader))


# Glue 5.0 bundles a client that predates the IfNoneMatch argument.
def create_only(request, **kwargs):
    request.headers['If-None-Match'] = '*'


s3.meta.events.register('before-sign.s3.PutObject',create_only)


def put(key,body):
    s3.put_object(Bucket=args.bucket,Key=prefix+key,Body=body)


def copy(sql):
    buf = jvm.java.io.ByteArrayOutputStream()
    db.getCopyAPI().copyOut('COPY ('+sql+') TO STDOUT WITH (FORMAT CSV,HEADER)',buf)
    return bytes(buf.toByteArray())


def plan(sql,label):
    rs = db.createStatement().executeQuery('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql)
    rs.next()
    data = rs.getString(1)
    put('evidence/'+label+'.json',data.encode())
    return json.loads(data)[0]['Execution Time']


datasets = {}
for block in read('datasets.sql').decode().split('-- ')[1:]:
    dataset, query = block.strip().split('\n',1)
    datasets[dataset] = query.rstrip(';')


def warehouse_query(sql):
    # The shared business SQL uses Athena table names. Define them locally for PostgreSQL.
    sources = [name+' AS ('+query+')' for name,query in datasets.items()
               if re.search(r'\b(?:FROM|JOIN) '+name+r'\b',sql)]
    if not sources:
        raise ValueError('Query has no dataset')
    sql = sql.strip().rstrip(';')
    if sql.startswith('WITH '):
        return 'WITH '+', '.join(sources)+', '+sql[5:]
    return 'WITH '+', '.join(sources)+' '+sql


try:
    stmt = db.createStatement()
    stmt.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
    control = json.loads(scalar(stmt,'SELECT row_to_json(c)::text FROM ('+datasets['control']+') c'))
    result = dict(snapshot=snapshot,control=control,tables={},reports={})
    for name in ['sales','inventory','activity','store_calendar']:
        body = copy(datasets[name])
        types = {'net_amount':pa.decimal128(20,2)} if name=='sales' else {}
        table = csv.read_csv(io.BytesIO(body),convert_options=csv.ConvertOptions(column_types=types))
        if name in control and table.num_rows!=int(control[name]):
            raise ValueError('Count mismatch '+name)
        columns = []
        for field in table.schema:
            kind = {'int64':'bigint','date32[day]':'date','string':'string',
                    'decimal128(20, 2)':'decimal(20,2)'}[str(field.type)]
            columns.append(dict(Name=field.name,Type=kind))
        dest = io.BytesIO()
        pq.write_table(table,dest,compression='snappy')
        put(name+'/part.parquet',dest.getvalue())
        result['tables'][name]=dict(columns=columns,rows=table.num_rows)
        print('Exported',name,table.num_rows,flush=True)
    queries = read('queries.sql').decode().split('-- ')[1:]
    for part in queries:
        label, sql = part.strip().split('\n',1)
        sql = warehouse_query(sql)
        data = copy(sql)
        put('evidence/'+label+'.csv',data)
        result['reports'][label]=data.count(b'\n')-1
        if label=='10_second_product':
            before = warehouse_query(read('before.sql').decode())
            if copy(before)!=data:
                raise ValueError('Tuned query changed results')
            result['before_ms']=plan(before,'before')
            result['after_ms']=plan(sql.rstrip(';'),'after')
    db.commit()
    put('manifest.json',json.dumps(result).encode())
    print('RetailX exported',snapshot,flush=True)
finally:
    db.close()
