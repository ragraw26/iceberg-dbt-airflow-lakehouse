-- Turns the event stream into periods: each row is a span of time during which a
-- customer was on one plan (or cancelled, plan_id null). valid_to is exclusive.
with events as (
    select * from {{ ref('stg_subscription_events') }}
),

ordered as (
    select
        customer_id,
        event_id,
        event_type,
        plan_id,
        event_ts as valid_from,
        lead(event_ts) over (partition by customer_id order by event_ts, event_id) as valid_to
    from events
)

select
    {{ dbt.concat(["customer_id", "'|'", "event_id"]) }} as period_id,
    customer_id,
    event_type        as opened_by,
    plan_id,
    plan_id is not null as is_active,
    valid_from,
    valid_to,
    valid_to is null  as is_current
from ordered
