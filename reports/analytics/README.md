# RetailX · October 2026

[Published snapshot and execution IDs](published.json) · [Athena SQL](athena.sql) · [PostgreSQL queries](postgresql.sql) · [Warehouse controls](control.csv)

All ten Athena results matched the corresponding PostgreSQL columns and rows, including duplicate multiplicities. The independent control query returned 299,056 sales, 50,000 inventory movements, 20,000 activity events and 930 store dates. Accepted net sales totaled 2,141,355,216.98. October 31 has no valid sales delivery, so this is a partial-month total.

| CSV report | Result |
|---|---|
| [City and month](01_city_month.csv) | Varanasi led the six store cities with 500,965,241.41. |
| [Top three products per store](02_store_products.csv) | 90 results across 30 stores. |
| [Daily trend](03_daily_trend.csv) | October 31 is left blank. Cumulative totals include only known revenue. |
| [Above city average](04_above_city_average.csv) | 5,665 buyers exceeded the mean spend among known buyers in their home city. Divide city_spend by buyers for the benchmark. |
| [Repeat buyers](05_repeat_buyers.csv) | All 12,000 known buyers had more than five accepted bills. |
| [Quarter and city](06_quarter_rollup.csv) | Six cities plus quarter, year and grand totals. Only October data is available. |
| [Category by city](07_category_city.csv) | Six categories, with each sale assigned to its historical product category. |
| [Dates without recorded sales](08_store_gaps.csv) | All 30 gaps are October 31. No confirmed zero-sales store days on delivered dates. |
| [Inventory](09_inventory.csv) | 5,478 of 27,061 observed store/product pairs have negative net movement. Actual on-hand requires opening balances. |
| [Second-highest product](10_second_product.csv) | P00995 earned 3,845,722.15 across all product versions. |

## PostgreSQL tuning evidence

The [baseline SQL](../../aws/analytics/before.sql) sorted 299,056 sales by product with an external merge, calculated a window sum per sale, then removed repeated totals. [Query 10](postgresql.sql) groups first. The hash aggregation reduced the ranking input to 1,200 products and the subsequent sort used in-memory quicksort. Both use dense rank to preserve ties. The export verified identical results before measuring.

| EXPLAIN ANALYZE plan | Execution time |
|---|---:|
| [Before](before.json) | 1,418.929 ms |
| [After](after.json) | 406.962 ms |

This pair of runs measured a 71.3% reduction. Cache state and concurrent work can affect future timings. The ten Athena reports plus the control query scanned 9,948,444 bytes in total.
