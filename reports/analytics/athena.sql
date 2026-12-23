-- 01_city_month
SELECT year_no,month_no,store_city,sum(net_amount) AS revenue
FROM retailx_a1bccf0d5fb14c14.sales GROUP BY year_no,month_no,store_city ORDER BY 1,2,3;

-- 02_store_products
WITH totals AS (
 SELECT store_id,product_id,sum(net_amount) AS revenue FROM retailx_a1bccf0d5fb14c14.sales GROUP BY store_id,product_id
), ranked AS (
 SELECT totals.*,row_number() OVER(PARTITION BY store_id ORDER BY revenue DESC,product_id) AS position_no FROM totals
)
SELECT * FROM ranked WHERE position_no<=3 ORDER BY store_id,position_no;

-- 03_daily_trend
WITH days AS (
 SELECT DISTINCT calendar_date,year_no,month_no,coverage FROM retailx_a1bccf0d5fb14c14.store_calendar
), daily AS (
 SELECT sale_date,sum(net_amount) AS revenue FROM retailx_a1bccf0d5fb14c14.sales GROUP BY sale_date
), series AS (
 SELECT days.*,CASE WHEN coverage='received' THEN coalesce(revenue,0) ELSE revenue END AS daily_net
 FROM days LEFT JOIN daily ON calendar_date=sale_date
)
SELECT calendar_date,coverage,daily_net,
 sum(daily_net) OVER(PARTITION BY year_no,month_no) AS month_net,
 sum(daily_net) OVER(PARTITION BY year_no,month_no ORDER BY calendar_date ROWS UNBOUNDED PRECEDING) AS month_to_date,
 sum(daily_net) OVER(ORDER BY calendar_date ROWS UNBOUNDED PRECEDING) AS running_net
FROM series ORDER BY calendar_date;

-- 04_above_city_average
WITH spend AS (
 SELECT customer_city,customer_key,sum(net_amount) AS spent FROM retailx_a1bccf0d5fb14c14.sales
 WHERE customer_key<>0 GROUP BY customer_city,customer_key
), city AS (
 SELECT spend.*,sum(spent) OVER(PARTITION BY customer_city) AS city_spend,
 count(*) OVER(PARTITION BY customer_city) AS buyers FROM spend
)
SELECT customer_city,customer_key,spent,city_spend,buyers FROM city
WHERE spent*buyers>city_spend ORDER BY customer_city,spent DESC,customer_key;

-- 05_repeat_buyers
SELECT customer_key,count(*) AS bills,sum(net_amount) AS spent FROM retailx_a1bccf0d5fb14c14.sales
WHERE customer_key<>0 GROUP BY customer_key HAVING count(*)>5 ORDER BY bills DESC,customer_key;

-- 06_quarter_rollup
SELECT year_no,quarter_no,store_city,sum(net_amount) AS revenue
FROM retailx_a1bccf0d5fb14c14.sales GROUP BY ROLLUP(year_no,quarter_no,store_city)
ORDER BY year_no NULLS LAST,quarter_no NULLS LAST,store_city NULLS LAST;

-- 07_category_city
SELECT category,
 sum(CASE WHEN store_city='Delhi' THEN net_amount ELSE 0 END) AS delhi,
 sum(CASE WHEN store_city='Jaipur' THEN net_amount ELSE 0 END) AS jaipur,
 sum(CASE WHEN store_city='Kanpur' THEN net_amount ELSE 0 END) AS kanpur,
 sum(CASE WHEN store_city='Lucknow' THEN net_amount ELSE 0 END) AS lucknow,
 sum(CASE WHEN store_city='Noida' THEN net_amount ELSE 0 END) AS noida,
 sum(CASE WHEN store_city='Varanasi' THEN net_amount ELSE 0 END) AS varanasi
FROM retailx_a1bccf0d5fb14c14.sales GROUP BY category ORDER BY category;

-- 08_store_gaps
WITH sold AS (SELECT DISTINCT store_id,sale_date FROM retailx_a1bccf0d5fb14c14.sales)
SELECT c.store_id,c.calendar_date,c.coverage FROM retailx_a1bccf0d5fb14c14.store_calendar c
LEFT JOIN sold s ON c.store_id=s.store_id AND c.calendar_date=s.sale_date
WHERE s.store_id IS NULL ORDER BY c.calendar_date,c.store_id;

-- 09_inventory
SELECT store_id,product_id,sum(quantity_delta) AS stock_if_opening_zero,
       CASE WHEN sum(quantity_delta)<0 THEN 1 ELSE 0 END AS negative_flag
FROM retailx_a1bccf0d5fb14c14.inventory GROUP BY store_id,product_id ORDER BY store_id,product_id;

-- 10_second_product
WITH totals AS (
 SELECT product_id,sum(net_amount) AS revenue FROM retailx_a1bccf0d5fb14c14.sales GROUP BY product_id
), ranked AS (
 SELECT totals.*,dense_rank() OVER(ORDER BY revenue DESC) AS revenue_rank FROM totals
)
SELECT product_id,revenue FROM ranked WHERE revenue_rank=2 ORDER BY product_id;

-- control
SELECT count(*) AS sales_count,sum(net_amount) AS sales_net,
 (SELECT count(*) FROM retailx_a1bccf0d5fb14c14.inventory) AS inventory_count,
 (SELECT count(*) FROM retailx_a1bccf0d5fb14c14.activity) AS activity_count,
 (SELECT count(*) FROM retailx_a1bccf0d5fb14c14.store_calendar) AS calendar_count FROM retailx_a1bccf0d5fb14c14.sales