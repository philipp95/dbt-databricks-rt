-- Bind the :marker_id parameter to a numeric order_id from make_marker.py.
-- Run these for diagnosis. Use observation in the actual app for the SLO.
SELECT source_partition, source_offset, kafka_timestamp, processed_at, produced_at_ms
FROM ps_order_changes WHERE order_id = :marker_id;

SELECT order_id, source_version, status
FROM ps_live_orders WHERE order_id = :marker_id AND source_version = 1;
