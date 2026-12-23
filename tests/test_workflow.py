"""Offline guard and contract tests (no AWS credentials or network calls)."""
import csv
import importlib.util
import json
import os
from pathlib import Path
import time
import unittest
from unittest.mock import Mock, patch

root = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('control', root / 'aws/workflow/control.py')
control = importlib.util.module_from_spec(spec)
with patch.dict(os.environ, BUCKET='test', AWS_REGION='ap-southeast-2'), patch('boto3.client'):
    spec.loader.exec_module(control)


def extract_csv_validator():
    src = (root / 'aws/db/ingest.py').read_text()
    head = src.split('parser.add_argument')[0].replace('import pyarrow.parquet as pq', '')
    fn_block = src[src.index('def validate_csv_contract'):src.index('def load_activity_parquet')]
    ns = {'csv': csv}
    exec(compile(head + '\n' + fn_block, 'ingest_contract', 'exec'), ns)
    return ns['validate_csv_contract'], ns['EXPECTED_HEADERS']


validate_csv_contract, EXPECTED_HEADERS = extract_csv_validator()


def make_pages(entries):
    paginator = Mock()
    paginator.paginate.return_value = [{'Versions': entries}]
    return paginator


class Workflow(unittest.TestCase):
    def setUp(self):
        control.s3 = Mock()
        self.event = dict(action='prepare', owner='run1', input={'delivery': '2026-12-24'})
        self.prefix = 'raw/incremental/date=2026-12-24/'

    def prepare(self, entries, lease=None):
        control.s3.get_paginator.return_value = make_pages(entries)
        with patch.object(control, 'lease', return_value=(lease or {}, {'IfMatch': 'etag'})):
            return control.handler(self.event, None)

    def test_discover_sales_only_skips_activity(self):
        entries = [
            {'Key': self.prefix, 'VersionId': 'dir0', 'Size': 0, 'IsLatest': True},
            {'Key': self.prefix + 'sales.csv', 'VersionId': 'v1', 'Size': 120, 'IsLatest': True},
            {'Key': self.prefix + 'sales.csv', 'VersionId': 'v0', 'Size': 90, 'IsLatest': False},
        ]
        res = self.prepare(entries)
        self.assertFalse(res['has_activity'])
        self.assertEqual(res['file_count'], 1)
        self.assertEqual(res['activity_key'], '')
        descriptor = json.loads(control.s3.put_object.call_args_list[0].kwargs['Body'].decode())
        self.assertEqual(descriptor['files'][0]['version'], 'v1')

    def test_discover_with_activity_and_deltas(self):
        entries = [
            {'Key': self.prefix + 'sales.csv', 'VersionId': 'v1', 'Size': 200, 'IsLatest': True},
            {'Key': self.prefix + 'customers_delta.csv', 'VersionId': 'v2', 'Size': 80, 'IsLatest': True},
            {'Key': self.prefix + 'products_delta.csv', 'VersionId': 'v3', 'Size': 90, 'IsLatest': True},
            {'Key': self.prefix + 'customer_activity.jsonl', 'VersionId': 'v4', 'Size': 150, 'IsLatest': True},
        ]
        res = self.prepare(entries)
        self.assertTrue(res['has_activity'])
        self.assertEqual(res['file_count'], 4)
        self.assertEqual(res['activity_version'], 'v4')

    def test_missing_sales_rejected(self):
        entries = [{'Key': self.prefix + 'customers_delta.csv', 'VersionId': 'v1', 'Size': 80, 'IsLatest': True}]
        with self.assertRaisesRegex(ValueError, 'sales.csv missing'):
            self.prepare(entries)
        control.s3.put_object.assert_not_called()

    def test_empty_folder_rejected(self):
        with self.assertRaisesRegex(ValueError, 'No files found'):
            self.prepare([])

    def test_unexpected_filename_rejected(self):
        entries = [
            {'Key': self.prefix + 'sales.csv', 'VersionId': 'v1', 'Size': 100, 'IsLatest': True},
            {'Key': self.prefix + 'customer_delta.csv', 'VersionId': 'v2', 'Size': 80, 'IsLatest': True},
        ]
        with self.assertRaisesRegex(ValueError, 'Unexpected file'):
            self.prepare(entries)

    def test_concurrent_batch_blocked(self):
        entries = [{'Key': self.prefix + 'sales.csv', 'VersionId': 'v1', 'Size': 100, 'IsLatest': True}]
        with self.assertRaises(RuntimeError):
            self.prepare(entries, {'owner': 'other', 'expires': time.time() + 100})
        control.s3.put_object.assert_not_called()

    def test_lease_expiration_allows_takeover(self):
        entries = [{'Key': self.prefix + 'sales.csv', 'VersionId': 'v1', 'Size': 100, 'IsLatest': True}]
        self.assertEqual(self.prepare(entries, {'owner': 'old', 'expires': 1})['file_count'], 1)

    def test_foreign_release_rejected(self):
        self.event['action'] = 'release'
        with patch.object(control, 'lease', return_value=({'owner': 'other'}, {'IfMatch': 'etag'})):
            with self.assertRaises(RuntimeError):
                control.handler(self.event, None)
        control.s3.put_object.assert_not_called()

    def test_publish_guard(self):
        self.event['action'] = 'publish'
        with patch.object(control, 'lease', return_value=({'owner': 'run1', 'expires': 1}, {'IfMatch': 'etag'})), \
                patch.object(control, 'register_and_publish') as publish:
            with self.assertRaises(RuntimeError):
                control.handler(self.event, None)
            publish.assert_not_called()

    def test_publish_skips_business_queries(self):
        self.event.update(action='publish', snapshot='0123456789abcdef')
        fake_manifest = {'database': 'retailx_curated', 'control': {'sales': '1'}, 'athena': {'control': {}}, 'pruned_old_versions': 34}
        with patch.object(control, 'lease', return_value=({'owner': 'run1', 'expires': time.time() + 3600}, {'IfMatch': 'etag'})), \
                patch.object(control, 'register_and_publish', return_value=fake_manifest) as publish:
            result = control.handler(self.event, None)
            publish.assert_called_once_with('0123456789abcdef')
            self.assertEqual(result['database'], 'retailx_curated')
            self.assertEqual(result['checks'], 1)
            self.assertEqual(result['pruned_old_versions'], 34)
            self.assertFalse(result['business_queries_executed'])

    def test_rollback_restores_previous_table_on_failure(self):
        prev = {'Name': 'sales', 'StorageDescriptor': {'Location': 's3://b/old/'}}
        with patch.object(control, 'glue') as glue:
            control._rollback_tables('retailx_curated', {'sales': prev, 'new_tbl': None})
            glue.update_table.assert_called_once_with(DatabaseName='retailx_curated', TableInput=prev)
            glue.delete_table.assert_called_once_with(DatabaseName='retailx_curated', Name='new_tbl')

    def test_csv_contract_accepts_header_only_sales(self):
        header = ','.join(EXPECTED_HEADERS['sales']) + '\n'
        self.assertEqual(validate_csv_contract('sales', [header]), [])

    def test_csv_contract_rejects_schema_drift(self):
        bad = ','.join(EXPECTED_HEADERS['sales']).replace(',quantity,', ',qty,') + '\n'
        with self.assertRaisesRegex(ValueError, 'Schema contract mismatch'):
            validate_csv_contract('sales', [bad])

    def test_csv_contract_rejects_width_mismatch(self):
        header = ','.join(EXPECTED_HEADERS['stores']) + '\n'
        with self.assertRaisesRegex(ValueError, 'CSV width mismatch'):
            validate_csv_contract('stores', [header, 'S001,Alpha,Delhi\n'])

    def test_discover_historical_files_initial_mode(self):
        day = '2026-12-23'
        entries = [
            {'Key': f'raw/source=sales/date={day}/', 'VersionId': 'dir0', 'Size': 0, 'IsLatest': True},
            {'Key': 'raw/source=sales/date=2099-01-01/ignored.csv', 'VersionId': 'x0', 'Size': 10, 'IsLatest': True},
            {'Key': f'raw/source=suppliers/date={day}/suppliers.csv', 'VersionId': 'v1', 'Size': 10, 'IsLatest': True},
            {'Key': f'raw/source=stores/date={day}/stores.csv', 'VersionId': 'v2', 'Size': 10, 'IsLatest': True},
            {'Key': f'raw/source=customers/date={day}/customers.csv', 'VersionId': 'v3', 'Size': 10, 'IsLatest': True},
            {'Key': f'raw/source=products/date={day}/products.csv', 'VersionId': 'v4', 'Size': 10, 'IsLatest': True},
            {'Key': f'raw/source=products_update/date={day}/upd.csv', 'VersionId': 'v5', 'Size': 10, 'IsLatest': True},
            {'Key': f'raw/source=inventory_movements/date={day}/inv.csv', 'VersionId': 'v6', 'Size': 10, 'IsLatest': True},
            {'Key': f'raw/source=customer_activity/date={day}/act.jsonl', 'VersionId': 'v7', 'Size': 10, 'IsLatest': True},
            {'Key': f'raw/source=sales/date={day}/sales_1.csv', 'VersionId': 'v8', 'Size': 10, 'IsLatest': True},
        ]
        # Pass mode inside input payload, just like the single Step Functions state machine does
        self.event = dict(action='prepare', owner='run1', input={'delivery': day, 'mode': 'initial'})
        res = self.prepare(entries)
        self.assertEqual(res['mode'], 'initial')
        self.assertEqual(res['file_count'], 8)
        self.assertTrue(res['has_activity'])
        self.assertEqual(res['activity_version'], 'v7')

    def test_discover_historical_rejects_missing_required_source(self):
        day = '2026-12-23'
        entries = [{'Key': f'raw/source=sales/date={day}/sales_1.csv', 'VersionId': 'v1', 'Size': 10, 'IsLatest': True}]
        self.event = dict(action='prepare', mode='initial', owner='run1', input={'delivery': day})
        with self.assertRaisesRegex(ValueError, 'Required historical source'):
            self.prepare(entries)

    def test_discover_historical_rejects_unknown_mode(self):
        self.event = dict(action='prepare', mode='weird', owner='run1', input={'delivery': '2026-12-23'})
        with patch.object(control, 'lease', return_value=({}, {'IfMatch': 'etag'})):
            with self.assertRaisesRegex(ValueError, 'Unknown discovery mode'):
                control.handler(self.event, None)


if __name__ == '__main__':
    unittest.main()
