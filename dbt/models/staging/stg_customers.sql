select
    customer_id,
    name,
    email,
    created_at
from {{ source('warehouse', 'raw_customers') }}
