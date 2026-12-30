-- After both dbt views exist. Compare individual rows as well as totals.
SELECT 'query' AS path, * FROM ps_orders_by_query
UNION ALL
SELECT 'cdc' AS path, * FROM ps_orders_by_cdc
ORDER BY order_id, path;
