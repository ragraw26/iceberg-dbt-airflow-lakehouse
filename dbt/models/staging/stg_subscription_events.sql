select
    event_id,
    customer_id,
    lower(event_type)       as event_type,
    lower(plan_id)          as plan_id,
    event_ts,
    cast(event_ts as date)  as event_date,
    _ingest_date
from {{ source('raw', 'subscription_events') }}
