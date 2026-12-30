-- Deploy this view once. Its inputs advance independently of dbt jobs.
select collection,
       count(*) as live_records,
       count(distinct did) as authors,
       max(event_at) as newest_change_at
from {{ ref('ps_bsky_records_by_cdc') }}
group by collection
