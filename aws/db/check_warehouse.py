"""Compare the two Glue commits with the reconciled October source package."""
import json
from decimal import Decimal
from pathlib import Path

import pandas as pd

root = Path(__file__).resolve().parents[2]
reports = root/'reports'
stage = json.loads((reports/'step4.json').read_text())
first, replay = json.loads((reports/'warehouse.json').read_text())['commits']
counts = pd.read_csv(reports/'reconciliation.csv').groupby('source').accepted.sum()
raw = root/'data/raw'


def check(label, condition):
    if not condition:
        raise ValueError(label)
    print('PASS', label)


check('Two distinct commits and zero replay writes to products and facts',
      first['run_id'] != replay['run_id'] and replay['changes']==[0]*5)
check('Stable totals, history and product keys',
      all(first[k]==replay[k] for k in first if k not in ('changes','run_id')))
check('Accepted source counts', first['sales']==counts.sales and
      first['inventory']==counts.inventory_movements and first['activity']==counts.customer_activity)
check('Exact revenue',Decimal(first['fact_net'])==Decimal(first['stage_net'])==Decimal(stage['net']))
check('Product versions',first['versions']==counts.products+counts.products_update
      and first['current_products']==counts.products)
check('Unknown member',first['customers']==counts.customers+1 and first['unknown_sales']==stage['unknown_customers'])
check('Remaining dimensions',first['suppliers']==counts.suppliers and first['stores']==counts.stores
      and first['channels']==3 and first['payments']==4 and first['dates']==31)
old,new = first['example']
check('P00387 effective boundary',old['valid_to']==new['valid_from']=='2026-10-16'
      and old['product_key']!=new['product_key'] and old['sales']>0 and new['sales']>0)
for record,filename in [(old,'products.csv'),(new,'products_update_20261016.csv')]:
    item = pd.read_csv(raw/filename).set_index('product_id').loc['P00387']
    check(filename+' category and price',record['category']==item.category and
          Decimal(str(record['list_price']))==Decimal(str(item.list_price)))
