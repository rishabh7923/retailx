WITH totals AS (
 SELECT DISTINCT product_id,sum(net_amount) OVER(PARTITION BY product_id) AS revenue FROM sales
), ranked AS (
 SELECT totals.*,dense_rank() OVER(ORDER BY revenue DESC) AS revenue_rank FROM totals
)
SELECT product_id,revenue FROM ranked WHERE revenue_rank=2 ORDER BY product_id
