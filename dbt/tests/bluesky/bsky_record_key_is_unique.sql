-- The current state holds at most one row per record.
select did, collection, rkey
from {{ ref('ps_bsky_records_by_cdc') }}
group by did, collection, rkey
having count(*) > 1
