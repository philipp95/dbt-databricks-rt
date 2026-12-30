-- Run after the stream has caught up and input has been paused at a known cutoff.
-- event_at is left out: it is the time one Jetstream host saw the change, not record state.
with by_query as (
  select did, collection, rkey, rev, record_cid, subject, record_created_at, text_length
  from {{ ref('ps_bsky_records_by_query') }}
), by_cdc as (
  select did, collection, rkey, rev, record_cid, subject, record_created_at, text_length
  from {{ ref('ps_bsky_records_by_cdc') }}
), only_query as (
  select * from by_query
  except
  select * from by_cdc
), only_cdc as (
  select * from by_cdc
  except
  select * from by_query
)
select * from only_query
union all
select * from only_cdc
