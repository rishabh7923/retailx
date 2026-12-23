# Data Dictionary (Student Edition)

## Sales files
| Column | Meaning | Expected domain |
|---|---|---|
| transaction_id | Source transaction business key | Non-empty string |
| transaction_ts | Local transaction timestamp | Valid timestamp |
| store_id | Store natural key | Must exist in stores |
| customer_id | Customer natural key | May be missing; unknown-member policy required |
| product_id | Product natural key | Must exist in products |
| quantity | Units sold | Positive integer |
| unit_price | Unit selling price | Non-negative decimal |
| discount_pct | Discount fraction | 0 through 1 |
| payment_method | Payment tender | UPI/Card/Cash/NetBanking |
| channel | Sales channel | Store/Web/Mobile |
| gross_amount | Quantity × unit price | Derived/checkable |
| net_amount | Gross × (1 − discount) | Derived/checkable |

## Master and event files
- customers.csv: customer_id, customer_name, city, segment, signup_date, email
- products.csv: product_id, product_name, category, unit_cost, list_price, supplier_id
- products_update_20261016.csv: product master changes effective 2026-10-16
- stores.csv: store_id, store_name, city, region, open_date
- suppliers.csv: supplier_id, supplier_name, supplier_city, risk_tier
- inventory_movements.csv: movement_id, movement_ts, store_id, product_id, movement_type, quantity_delta, reference_id
- customer_activity.jsonl: one JSON object per line; event_id, event_ts, customer_id, event_type, nested device and context objects.

The dictionary describes intended semantics, not every anomaly. Validate all assumptions against actual records.
