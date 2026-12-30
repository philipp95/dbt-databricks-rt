-- A diagnostic. Two different changes of one record must never share a rev.
with variants as (
    select distinct did, collection, rkey, rev, operation, record_cid
    from {{ source('bluesky', 'ps_bsky_changes') }}
)
select did, collection, rkey, rev
from variants
group by did, collection, rkey, rev
having count(*) > 1
