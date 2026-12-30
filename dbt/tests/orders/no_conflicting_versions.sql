-- A diagnostic. Production must block contradictory events before AUTO CDC.
with variants as (
    select distinct order_id, source_version, op, status, amount_cents
    from {{ source('pilot', 'ps_order_changes') }}
)
select order_id, source_version
from variants
group by order_id, source_version
having count(*) > 1
