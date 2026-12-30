select did, collection, rkey, rev, record_cid, subject, record_created_at, text_length, event_at
from {{ source('bluesky', 'ps_bsky_records_current') }}
