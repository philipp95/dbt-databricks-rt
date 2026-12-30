-- Lakeflow pipeline source. The pipeline and fixtures share a sandbox schema.
CREATE OR REFRESH STREAMING TABLE ps_orders_current;

CREATE FLOW ps_orders_apply_changes AS AUTO CDC INTO ps_orders_current
FROM STREAM(ps_order_changes)
KEYS (order_id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY source_version
COLUMNS (order_id, source_version, status, amount_cents)
STORED AS SCD TYPE 1;
