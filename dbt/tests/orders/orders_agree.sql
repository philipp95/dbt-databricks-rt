-- Run after the stream has caught up and input has been paused at a known cutoff.
with only_query as (
  select * from {{ ref('ps_orders_by_query') }}
  except
  select * from {{ ref('ps_orders_by_cdc') }}
), only_cdc as (
  select * from {{ ref('ps_orders_by_cdc') }}
  except
  select * from {{ ref('ps_orders_by_query') }}
)
select * from only_query
union all
select * from only_cdc
