"""Offline unit tests for RetailX data validation rules (using python/profile_data.py)."""
from pathlib import Path
import unittest

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
PROFILE_SRC = (ROOT / 'python/profile_data.py').read_text()


def run_sales_checks(sales_df, stores_df, products_df, customers_df):
    """Evaluate the exact sales check expressions defined in python/profile_data.py."""
    checks_block = PROFILE_SRC[PROFILE_SRC.index('checks = ['):PROFILE_SRC.index('report = [')]
    ns = {
        'pd': pd,
        's': sales_df,
        'frames': {'stores': stores_df, 'products': products_df, 'customers': customers_df},
    }
    exec(compile(checks_block, 'python/profile_data.py', 'exec'), ns)
    return {label: int(mask.sum()) for label, mask, _, _ in ns['checks']}


def base_masters():
    stores = pd.DataFrame([{'store_id': 'S001'}])
    products = pd.DataFrame([{'product_id': 'P001'}])
    customers = pd.DataFrame([{'customer_id': 'C001'}])
    return stores, products, customers


def sale_row(**overrides):
    row = {
        'transaction_id': 'T001',
        'transaction_ts': '2026-10-01 10:00:00',
        'store_id': 'S001',
        'customer_id': 'C001',
        'product_id': 'P001',
        'quantity': 2,
        'unit_price': 100.00,
        'discount_pct': 0.10,
        'payment_method': 'UPI',
        'channel': 'Store',
        'gross_amount': 200.00,
        'net_amount': 180.00,
    }
    row.update(overrides)
    return row


class ValidationRulesTest(unittest.TestCase):
    def test_clean_sale_has_zero_issues(self):
        counts = run_sales_checks(pd.DataFrame([sale_row()]), *base_masters())
        self.assertTrue(all(v == 0 for v in counts.values()), counts)

    def test_nonpositive_quantity_and_negative_price(self):
        df = pd.DataFrame([
            sale_row(transaction_id='T001', quantity=0, gross_amount=0.0, net_amount=0.0),
            sale_row(transaction_id='T002', quantity=-3, gross_amount=-300.0, net_amount=-300.0),
            sale_row(transaction_id='T003', quantity=1, unit_price=-50.0, gross_amount=-50.0, net_amount=-50.0),
        ])
        counts = run_sales_checks(df, *base_masters())
        self.assertEqual(counts['Nonpositive units'], 2)
        self.assertEqual(counts['Negative price'], 1)

    def test_discount_and_amount_reconciliation_rules(self):
        df = pd.DataFrame([
            sale_row(transaction_id='T001', discount_pct=1.50, gross_amount=200.0, net_amount=-100.0),
            sale_row(transaction_id='T002', discount_pct=0.10, gross_amount=500.0, net_amount=450.0),
            sale_row(transaction_id='T003', discount_pct=0.10, gross_amount=200.0, net_amount=199.0),
        ])
        counts = run_sales_checks(df, *base_masters())
        self.assertEqual(counts['Discount outside 0\u20131'], 1)
        self.assertEqual(counts['Gross mismatch'], 1)
        self.assertEqual(counts['Net mismatch'], 1)

    def test_invalid_timestamp_and_referential_checks(self):
        df = pd.DataFrame([
            sale_row(transaction_id='T001', transaction_ts='31/31/2026', store_id='S999', customer_id=None, product_id='P999'),
            sale_row(transaction_id='T002', customer_id='C999'),
        ])
        counts = run_sales_checks(df, *base_masters())
        self.assertEqual(counts['Invalid date'], 1)
        self.assertEqual(counts['Blank customer'], 1)
        self.assertEqual(counts['Unknown store'], 1)
        self.assertEqual(counts['Unknown product'], 1)
        self.assertEqual(counts['Unknown customer'], 1)

    def test_exact_and_conflicting_duplicate_transactions(self):
        df = pd.DataFrame([
            sale_row(transaction_id='T001', quantity=2, gross_amount=200.0, net_amount=180.0),
            sale_row(transaction_id='T001', quantity=2, gross_amount=200.0, net_amount=180.0),
            sale_row(transaction_id='T001', quantity=5, gross_amount=500.0, net_amount=450.0),
        ])
        counts = run_sales_checks(df, *base_masters())
        self.assertEqual(counts['Exact replay'], 1)
        self.assertEqual(counts['Additional distinct payload for a key'], 1)


if __name__ == '__main__':
    unittest.main()
