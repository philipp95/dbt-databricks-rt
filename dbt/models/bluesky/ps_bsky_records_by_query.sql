-- A delete must participate in ranking before being filtered.
with ranked as (
    select did, collection, rkey, rev, operation, record_cid, subject, record_created_at,
           text_length, event_at,
           row_number() over (
             partition by did, collection, rkey order by rev desc
           ) as rn
    from {{ source('bluesky', 'ps_bsky_changes') }}
)
select did, collection, rkey, rev, record_cid, subject, record_created_at, text_length, event_at
from ranked
where rn = 1 and operation <> 'delete'
