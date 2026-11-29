-- The incremental model must never drift from a full recompute: total plays per
-- day in fct_viewing_daily must match a straight count over staging.
with incremental as (
    select event_date, sum(plays) as plays from {{ ref('fct_viewing_daily') }} group by 1
),

full_recompute as (
    select event_date, count(*) as plays from {{ ref('stg_viewing_events') }} group by 1
)

select
    coalesce(i.event_date, f.event_date) as event_date,
    i.plays as incremental_plays,
    f.plays as recomputed_plays
from incremental i
full outer join full_recompute f using (event_date)
where coalesce(i.plays, -1) <> coalesce(f.plays, -1)
