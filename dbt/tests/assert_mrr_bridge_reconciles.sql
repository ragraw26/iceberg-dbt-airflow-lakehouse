-- MRR bridge check: for every month, opening MRR + the sum of all movements must
-- equal closing MRR, and the opening MRR must equal last month's closing MRR.
-- Any row returned is a reconciliation break.
with monthly as (
    select
        month_start,
        sum(prev_mrr_usd)   as opening_mrr,
        sum(mrr_change_usd) as net_movement,
        sum(mrr_usd)        as closing_mrr
    from {{ ref('fct_mrr_monthly') }}
    group by month_start
),

checked as (
    select
        *,
        lag(closing_mrr) over (order by month_start) as prior_closing_mrr
    from monthly
)

select *
from checked
where abs(opening_mrr + net_movement - closing_mrr) > 0.01
   or (prior_closing_mrr is not null and abs(opening_mrr - prior_closing_mrr) > 0.01)
