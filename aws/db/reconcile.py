"""Compare database outcomes with local immutable inputs and a second committed run."""
import csv
import hashlib
import json
from decimal import Decimal
from pathlib import Path
import sys
import boto3
import pandas as pd

root = Path(__file__).resolve().parents[2]
day = sys.argv[1]
session = boto3.Session(region_name='ap-southeast-2')
bucket = 'retailx-landing-'+session.client('sts').get_caller_identity()['Account']+'-ap-southeast-2'
s3 = session.client('s3')


def read(key):
    response = s3.get_object(Bucket=bucket,Key=key)
    return json.loads(response['Body'].read()), response['VersionId']


def require(ok, message):
    if not ok:
        raise ValueError(message)


manifest, version = read(f'manifests/date={day}/manifest.json')
files = {f['key']:f for f in manifest['files']}
sales = []
for key,f in files.items():
    path = root/'data/raw'/Path(key).name
    require(hashlib.sha256(path.read_bytes()).hexdigest()==f['sha256'],key)
    if f['source']=='sales':
        df = pd.read_csv(path,keep_default_na=False)
        df['key'] = key
        sales.append(df)
s = pd.concat(sales,ignore_index=True)
valid = (pd.to_datetime(s.transaction_ts,errors='coerce').notna() & s.quantity.gt(0)
         & s.unit_price.ge(0) & s.discount_pct.between(0,1)
         & s.product_id.isin(pd.read_csv(root/'data/raw/products.csv').product_id)
         & s.store_id.isin(pd.read_csv(root/'data/raw/stores.csv').store_id)
         & s.payment_method.isin(['UPI','NetBanking','Card','Cash'])
         & s.channel.isin(['Web','Mobile','Store'])
         & (s.gross_amount-s.quantity*s.unit_price).abs().le(.005001)
         & (s.net_amount-s.gross_amount*(1-s.discount_pct)).abs().le(.005001))
ranked = s.assign(invalid=~valid,blank=s.customer_id.eq('')).sort_values(['invalid','blank'],kind='stable')
dups = ranked.transaction_id.duplicated()
accepted = ranked[~dups & ~ranked.invalid]
net = sum(Decimal(str(v)) for v in accepted.net_amount)
print('Local accepted sales',len(accepted),'net',net,'duplicates',dups.sum(),flush=True)
objects = s3.list_objects_v2(Bucket=bucket,Prefix=f'reports/date={day}/database/').get('Contents',[])
runs = [read(o['Key'])[0] for o in sorted(objects,key=lambda x:x['LastModified'])]
runs = [r for r in runs if r['manifest_version']==version]
require(len(runs)>=2,'Need two completed attempts')
first,latest = runs[0],runs[-1]
require(latest['replay'] and first['attempt']!=latest['attempt'],'Replay missing')
require(all(first[k]==latest[k] for k in first if k not in ('attempt','replay')),'Replay changed results')
require(latest['sales']==latest['unique_sales']==len(accepted) and Decimal(latest['net'])==net,'Sales totals')
require(latest['unknown_customers']==int(accepted.blank.sum()),'Unknown mapping')
require({f['key'] for f in latest['files']}==set(files),'File coverage')
for f in latest['files']:
    key = f['key']
    require(f['rows']==files[key]['rows']==f['accepted']+f['rejected']+f['duplicates'],key)
    if f['source']=='sales':
        require(f['accepted']==(accepted.key==key).sum() and f['duplicates']==(ranked[dups].key==key).sum(),key)
out = root/'reports'
with (out/'reconciliation.csv').open('w') as stream:
    writer = csv.DictWriter(stream,fieldnames=['source','key','rows','accepted','rejected','duplicates'])
    writer.writeheader()
    writer.writerows(latest['files'])
summary = {k:v for k,v in latest.items() if k!='files'}
summary['initial_attempt']=first['attempt']
summary['local_sales_match']=True
(out/'step4.json').write_text(json.dumps(summary,indent=2)+'\n')
print(summary)
