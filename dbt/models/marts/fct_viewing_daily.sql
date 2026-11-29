{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='event_date',
        on_schema_change='append_new_columns'
    )
}}

-- Daily engagement per customer. Incremental and late-data aware:
-- on each run we find every event_date touched by newly ingested data
-- (events can land days late) and rebuild exactly those dates.
-- delete+insert on event_date makes the rebuild idempotent.

with events as (
    select * from {{ ref('stg_viewing_events') }}
),

{% if is_incremental() %}
touched_dates as (
    select distinct event_date
    from events
    where _ingest_date > (select coalesce(max(_max_ingest_date), date '1900-01-01') from {{ this }})
),
{% endif %}

scoped as (
    select e.*
    from events e
    {% if is_incremental() %}
    where e.event_date in (select event_date from touched_dates)
    {% endif %}
)

select
    event_date,
    customer_id,
    count(*)                                 as plays,
    count(distinct title_id)                 as distinct_titles,
    round(sum(watch_seconds) / 60.0, 1)      as watch_minutes,
    count(distinct device)                   as devices_used,
    max(_ingest_date)                        as _max_ingest_date
from scoped
group by event_date, customer_id
