-- The playback feed re-sends ~1% of events. Keep the first delivery of each
-- event_id so downstream counts are exact.
with source as (
    select * from {{ source('raw', 'viewing_events') }}
),

ranked as (
    select
        *,
        row_number() over (partition by event_id order by _ingest_date, _loaded_at) as _delivery_rank
    from source
)

select
    event_id,
    customer_id,
    title_id,
    lower(device)                  as device,
    event_ts,
    cast(event_ts as date)         as event_date,
    watch_seconds,
    _ingest_date
from ranked
where _delivery_rank = 1
