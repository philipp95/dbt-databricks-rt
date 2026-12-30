-- Deploy this view once. Its inputs advance independently of dbt jobs.
select subject as post_uri,
       count_if(collection = 'app.bsky.feed.like') as live_likes,
       count_if(collection = 'app.bsky.feed.repost') as live_reposts
from {{ ref('ps_bsky_records_by_cdc') }}
where collection in ('app.bsky.feed.like', 'app.bsky.feed.repost')
  and subject is not null
group by subject
