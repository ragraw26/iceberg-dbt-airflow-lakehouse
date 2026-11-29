-- Customer x month grid with the plan in force at month end. Month-end is the
-- standard MRR convention: the plan you are paying for when the month closes.
with periods as (
    select * from {{ ref('int_subscription_periods') }}
),

plans as (
    select * from {{ ref('plans') }}
),

bounds as (
    select
        customer_id,
        {{ dbt.date_trunc('month', 'min(valid_from)') }} as first_month
    from periods
    group by customer_id
),

months as (
    select cast(month_start as date) as month_start
    from range(
        (select cast(min(first_month) as timestamp) from bounds),
        (select {{ dbt.date_trunc('month', 'max(valid_from)') }} + interval 1 month from periods),
        interval 1 month
    ) as t(month_start)
),

grid as (
    select
        b.customer_id,
        m.month_start,
        cast(m.month_start + interval 1 month as timestamp) as month_end_exclusive
    from bounds b
    join months m on m.month_start >= b.first_month
)

select
    g.customer_id,
    g.month_start,
    p.plan_id,
    coalesce(pl.monthly_price_usd, 0) as mrr_usd
from grid g
left join periods p
    on  p.customer_id = g.customer_id
    and p.valid_from < g.month_end_exclusive
    and (p.valid_to is null or p.valid_to >= g.month_end_exclusive)
left join plans pl
    on pl.plan_id = p.plan_id
