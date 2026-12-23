-- sales
SELECT transaction_id,d.calendar_date AS sale_date,d.year_no,d.month_no,d.quarter_no,
       s.store_id,s.city AS store_city,c.customer_key,c.city AS customer_city,
       p.product_id,p.category,f.quantity,f.net_amount::numeric(20,2) AS net_amount,
       h.channel,m.payment_method
FROM dw.fact_sales f JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_store s USING(store_key)
JOIN dw.dim_product p USING(product_key) JOIN dw.dim_channel h USING(channel_key)
JOIN dw.dim_payment m USING(payment_key);

-- inventory
SELECT movement_id,d.calendar_date AS movement_date,s.store_id,p.product_id,movement_type,quantity_delta
FROM dw.fact_inventory_movement JOIN dw.dim_date d USING(date_key)
JOIN dw.dim_store s USING(store_key) JOIN dw.dim_product p USING(product_key);

-- activity
SELECT event_id,calendar_date AS event_date,customer_key,event_type,device_type,device_os,campaign,source
FROM dw.fact_activity JOIN dw.dim_date USING(date_key);

-- store_calendar
SELECT d.calendar_date,d.year_no,d.month_no,s.store_id,
       CASE WHEN EXISTS (SELECT FROM audit.file f WHERE f.source_name='sales'
            AND right(f.object_key,20)='sales_'||to_char(d.calendar_date,'YYYY-MM-DD')||'.csv')
            THEN 'received' ELSE 'missing_delivery' END AS coverage
FROM dw.dim_date d CROSS JOIN dw.dim_store s WHERE s.open_date<=d.calendar_date;

-- control
SELECT run_id,result->>'fact_net' AS net,result->>'sales' AS sales,
       result->>'inventory' AS inventory,result->>'activity' AS activity
FROM audit.warehouse_run ORDER BY run_id DESC LIMIT 1;
