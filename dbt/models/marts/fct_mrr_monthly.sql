-- Monthly recurring revenue per customer with the movement that explains each
-- change: new, expansion, contraction, churn, reactivation or retained.
-- Grain: one row per customer per month where they had MRR this month or last.
with customer_months as (
    select * from {{ ref('int_customer_months') }}
),

with_history as (
    select
        customer_id,
        month_start,
        plan_id,
        mrr_usd,
        coalesce(lag(mrr_usd) over w, 0) as prev_mrr_usd,
        coalesce(max(mrr_usd) over (
            partition by customer_id order by month_start
            rows between unbounded preceding and 1 preceding
        ), 0) as max_prior_mrr_usd
    from customer_months
    window w as (partition by customer_id order by month_start)
)

select
    {{ dbt.concat(["customer_id", "'|'", "cast(month_start as varchar)"]) }} as customer_month_id,
    customer_id,
    month_start,
    plan_id,
    mrr_usd,
    prev_mrr_usd,
    mrr_usd - prev_mrr_usd as mrr_change_usd,
    {{ mrr_movement('mrr_usd', 'prev_mrr_usd', 'max_prior_mrr_usd') }} as movement
from with_history
where mrr_usd > 0 or prev_mrr_usd > 0
