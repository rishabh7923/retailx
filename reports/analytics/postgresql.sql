-- 01_city_month
WITH sales AS (SELECT transaction_id,d.calendar_date AS sale_date,d.year_no,d.month_no,d.quarter_no,
       s.store_id,s.city AS store_city,c.customer_key,c.city AS customer_city,
       p.product_id,p.category,f.quantity,f.net_amount::numeric(20,2) AS net_amount,
       h.channel,m.payment_method
FROM dw.fact_sales f JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_store s USING(store_key)
JOIN dw.dim_product p USING(product_key) JOIN dw.dim_channel h USING(channel_key)
JOIN dw.dim_payment m USING(payment_key)) SELECT year_no,month_no,store_city,sum(net_amount) AS revenue
FROM sales GROUP BY year_no,month_no,store_city ORDER BY 1,2,3;

-- 02_store_products
WITH sales AS (SELECT transaction_id,d.calendar_date AS sale_date,d.year_no,d.month_no,d.quarter_no,
       s.store_id,s.city AS store_city,c.customer_key,c.city AS customer_city,
       p.product_id,p.category,f.quantity,f.net_amount::numeric(20,2) AS net_amount,
       h.channel,m.payment_method
FROM dw.fact_sales f JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_store s USING(store_key)
JOIN dw.dim_product p USING(product_key) JOIN dw.dim_channel h USING(channel_key)
JOIN dw.dim_payment m USING(payment_key)), totals AS (
 SELECT store_id,product_id,sum(net_amount) AS revenue FROM sales GROUP BY store_id,product_id
), ranked AS (
 SELECT totals.*,row_number() OVER(PARTITION BY store_id ORDER BY revenue DESC,product_id) AS position_no FROM totals
)
SELECT * FROM ranked WHERE position_no<=3 ORDER BY store_id,position_no;

-- 03_daily_trend
WITH sales AS (SELECT transaction_id,d.calendar_date AS sale_date,d.year_no,d.month_no,d.quarter_no,
       s.store_id,s.city AS store_city,c.customer_key,c.city AS customer_city,
       p.product_id,p.category,f.quantity,f.net_amount::numeric(20,2) AS net_amount,
       h.channel,m.payment_method
FROM dw.fact_sales f JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_store s USING(store_key)
JOIN dw.dim_product p USING(product_key) JOIN dw.dim_channel h USING(channel_key)
JOIN dw.dim_payment m USING(payment_key)), store_calendar AS (SELECT d.calendar_date,d.year_no,d.month_no,s.store_id,
       CASE WHEN EXISTS (SELECT FROM audit.file f WHERE f.source_name='sales'
            AND right(f.object_key,20)='sales_'||to_char(d.calendar_date,'YYYY-MM-DD')||'.csv')
            THEN 'received' ELSE 'missing_delivery' END AS coverage
FROM dw.dim_date d CROSS JOIN dw.dim_store s WHERE s.open_date<=d.calendar_date), days AS (
 SELECT DISTINCT calendar_date,year_no,month_no,coverage FROM store_calendar
), daily AS (
 SELECT sale_date,sum(net_amount) AS revenue FROM sales GROUP BY sale_date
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
WITH sales AS (SELECT transaction_id,d.calendar_date AS sale_date,d.year_no,d.month_no,d.quarter_no,
       s.store_id,s.city AS store_city,c.customer_key,c.city AS customer_city,
       p.product_id,p.category,f.quantity,f.net_amount::numeric(20,2) AS net_amount,
       h.channel,m.payment_method
FROM dw.fact_sales f JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_store s USING(store_key)
JOIN dw.dim_product p USING(product_key) JOIN dw.dim_channel h USING(channel_key)
JOIN dw.dim_payment m USING(payment_key)), spend AS (
 SELECT customer_city,customer_key,sum(net_amount) AS spent FROM sales
 WHERE customer_key<>0 GROUP BY customer_city,customer_key
), city AS (
 SELECT spend.*,sum(spent) OVER(PARTITION BY customer_city) AS city_spend,
 count(*) OVER(PARTITION BY customer_city) AS buyers FROM spend
)
SELECT customer_city,customer_key,spent,city_spend,buyers FROM city
WHERE spent*buyers>city_spend ORDER BY customer_city,spent DESC,customer_key;

-- 05_repeat_buyers
WITH sales AS (SELECT transaction_id,d.calendar_date AS sale_date,d.year_no,d.month_no,d.quarter_no,
       s.store_id,s.city AS store_city,c.customer_key,c.city AS customer_city,
       p.product_id,p.category,f.quantity,f.net_amount::numeric(20,2) AS net_amount,
       h.channel,m.payment_method
FROM dw.fact_sales f JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_store s USING(store_key)
JOIN dw.dim_product p USING(product_key) JOIN dw.dim_channel h USING(channel_key)
JOIN dw.dim_payment m USING(payment_key)) SELECT customer_key,count(*) AS bills,sum(net_amount) AS spent FROM sales
WHERE customer_key<>0 GROUP BY customer_key HAVING count(*)>5 ORDER BY bills DESC,customer_key;

-- 06_quarter_rollup
WITH sales AS (SELECT transaction_id,d.calendar_date AS sale_date,d.year_no,d.month_no,d.quarter_no,
       s.store_id,s.city AS store_city,c.customer_key,c.city AS customer_city,
       p.product_id,p.category,f.quantity,f.net_amount::numeric(20,2) AS net_amount,
       h.channel,m.payment_method
FROM dw.fact_sales f JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_store s USING(store_key)
JOIN dw.dim_product p USING(product_key) JOIN dw.dim_channel h USING(channel_key)
JOIN dw.dim_payment m USING(payment_key)) SELECT year_no,quarter_no,store_city,sum(net_amount) AS revenue
FROM sales GROUP BY ROLLUP(year_no,quarter_no,store_city)
ORDER BY year_no NULLS LAST,quarter_no NULLS LAST,store_city NULLS LAST;

-- 07_category_city
WITH sales AS (SELECT transaction_id,d.calendar_date AS sale_date,d.year_no,d.month_no,d.quarter_no,
       s.store_id,s.city AS store_city,c.customer_key,c.city AS customer_city,
       p.product_id,p.category,f.quantity,f.net_amount::numeric(20,2) AS net_amount,
       h.channel,m.payment_method
FROM dw.fact_sales f JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_store s USING(store_key)
JOIN dw.dim_product p USING(product_key) JOIN dw.dim_channel h USING(channel_key)
JOIN dw.dim_payment m USING(payment_key)) SELECT category,
 sum(CASE WHEN store_city='Delhi' THEN net_amount ELSE 0 END) AS delhi,
 sum(CASE WHEN store_city='Jaipur' THEN net_amount ELSE 0 END) AS jaipur,
 sum(CASE WHEN store_city='Kanpur' THEN net_amount ELSE 0 END) AS kanpur,
 sum(CASE WHEN store_city='Lucknow' THEN net_amount ELSE 0 END) AS lucknow,
 sum(CASE WHEN store_city='Noida' THEN net_amount ELSE 0 END) AS noida,
 sum(CASE WHEN store_city='Varanasi' THEN net_amount ELSE 0 END) AS varanasi
FROM sales GROUP BY category ORDER BY category;

-- 08_store_gaps
WITH sales AS (SELECT transaction_id,d.calendar_date AS sale_date,d.year_no,d.month_no,d.quarter_no,
       s.store_id,s.city AS store_city,c.customer_key,c.city AS customer_city,
       p.product_id,p.category,f.quantity,f.net_amount::numeric(20,2) AS net_amount,
       h.channel,m.payment_method
FROM dw.fact_sales f JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_store s USING(store_key)
JOIN dw.dim_product p USING(product_key) JOIN dw.dim_channel h USING(channel_key)
JOIN dw.dim_payment m USING(payment_key)), store_calendar AS (SELECT d.calendar_date,d.year_no,d.month_no,s.store_id,
       CASE WHEN EXISTS (SELECT FROM audit.file f WHERE f.source_name='sales'
            AND right(f.object_key,20)='sales_'||to_char(d.calendar_date,'YYYY-MM-DD')||'.csv')
            THEN 'received' ELSE 'missing_delivery' END AS coverage
FROM dw.dim_date d CROSS JOIN dw.dim_store s WHERE s.open_date<=d.calendar_date), sold AS (SELECT DISTINCT store_id,sale_date FROM sales)
SELECT c.store_id,c.calendar_date,c.coverage FROM store_calendar c
LEFT JOIN sold s ON c.store_id=s.store_id AND c.calendar_date=s.sale_date
WHERE s.store_id IS NULL ORDER BY c.calendar_date,c.store_id;

-- 09_inventory
WITH inventory AS (SELECT movement_id,d.calendar_date AS movement_date,s.store_id,p.product_id,movement_type,quantity_delta
FROM dw.fact_inventory_movement JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_store s USING(store_key) JOIN dw.dim_product p USING(product_key)) SELECT store_id,product_id,sum(quantity_delta) AS stock_if_opening_zero,
       CASE WHEN sum(quantity_delta)<0 THEN 1 ELSE 0 END AS negative_flag
FROM inventory GROUP BY store_id,product_id ORDER BY store_id,product_id;

-- 10_second_product
WITH sales AS (SELECT transaction_id,d.calendar_date AS sale_date,d.year_no,d.month_no,d.quarter_no,
       s.store_id,s.city AS store_city,c.customer_key,c.city AS customer_city,
       p.product_id,p.category,f.quantity,f.net_amount::numeric(20,2) AS net_amount,
       h.channel,m.payment_method
FROM dw.fact_sales f JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_store s USING(store_key)
JOIN dw.dim_product p USING(product_key) JOIN dw.dim_channel h USING(channel_key)
JOIN dw.dim_payment m USING(payment_key)), totals AS (
 SELECT product_id,sum(net_amount) AS revenue FROM sales GROUP BY product_id
), ranked AS (
 SELECT totals.*,dense_rank() OVER(ORDER BY revenue DESC) AS revenue_rank FROM totals
)
SELECT product_id,revenue FROM ranked WHERE revenue_rank=2 ORDER BY product_id;
