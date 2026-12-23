-- The JDBC export only needs these columns for the four datasets and controls.
GRANT USAGE ON SCHEMA dw,audit TO retailx_loader;
GRANT SELECT(transaction_id,date_key,customer_key,store_key,product_key,channel_key,payment_key,quantity,net_amount)
 ON dw.fact_sales TO retailx_loader;
GRANT SELECT(movement_id,date_key,store_key,product_key,movement_type,quantity_delta)
 ON dw.fact_inventory_movement TO retailx_loader;
GRANT SELECT(event_id,date_key,customer_key,event_type,device_type,device_os,campaign,source)
 ON dw.fact_activity TO retailx_loader;
GRANT SELECT(date_key,calendar_date,year_no,month_no,quarter_no) ON dw.dim_date TO retailx_loader;
GRANT SELECT(store_key,store_id,city,open_date) ON dw.dim_store TO retailx_loader;
GRANT SELECT(customer_key,city) ON dw.dim_customer TO retailx_loader;
GRANT SELECT(product_key,product_id,category) ON dw.dim_product TO retailx_loader;
GRANT SELECT(channel_key,channel) ON dw.dim_channel TO retailx_loader;
GRANT SELECT(payment_key,payment_method) ON dw.dim_payment TO retailx_loader;
GRANT SELECT(source_name,object_key) ON audit.file TO retailx_loader;
GRANT SELECT(run_id,result) ON audit.warehouse_run TO retailx_loader;
