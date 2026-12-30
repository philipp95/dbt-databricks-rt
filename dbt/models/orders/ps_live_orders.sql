-- Deploy this view once. Its inputs advance independently of dbt jobs.
select order_id, source_version, status, amount_cents,
       case when status = 'paid' then amount_cents else 0 end as paid_cents
from {{ ref('ps_orders_by_cdc') }}
