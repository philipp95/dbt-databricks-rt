select order_id, source_version, status, amount_cents
from {{ source('pilot', 'ps_orders_current') }}
