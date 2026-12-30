-- A delete must participate in ranking before being filtered.
with ranked as (
    select order_id, source_version, op, status, amount_cents,
           row_number() over (
             partition by order_id order by source_version desc
           ) as rn
    from {{ source('pilot', 'ps_order_changes') }}
)
select order_id, source_version, status, amount_cents
from ranked
where rn = 1 and op = 'UPSERT'
