-- Current state of every record: one row per record that still exists.
-- A delete removes the row. A late or repeated event with an older rev changes nothing.
CREATE OR REFRESH STREAMING TABLE ps_bsky_records_current;

CREATE FLOW ps_bsky_apply_changes AS AUTO CDC INTO ps_bsky_records_current
FROM STREAM(ps_bsky_changes)
KEYS (did, collection, rkey)
APPLY AS DELETE WHEN operation = 'delete'
SEQUENCE BY rev
COLUMNS (did, collection, rkey, rev, record_cid, subject, record_created_at, text_length, event_at)
STORED AS SCD TYPE 1;
