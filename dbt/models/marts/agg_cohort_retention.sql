-- Subscriber retention by signup cohort: share of each monthly cohort still
-- paying N months after their first month.
with mrr as (
    select * from {{ ref('fct_mrr_monthly') }}
),

first_month as (
    select customer_id, min(month_start) as cohort_month
    from mrr
    where mrr_usd > 0
    group by customer_id
),

activity as (
    select
        f.cohort_month,
        {{ dbt.datediff('f.cohort_month', 'm.month_start', 'month') }} as months_since_start,
        m.customer_id
    from mrr m
    join first_month f using (customer_id)
    where m.mrr_usd > 0
),

cohort_size as (
    select cohort_month, count(*) as cohort_customers
    from first_month
    group by cohort_month
)

select
    a.cohort_month,
    a.months_since_start,
    c.cohort_customers,
    count(distinct a.customer_id) as active_customers,
    round(count(distinct a.customer_id) * 1.0 / c.cohort_customers, 4) as retention_rate
from activity a
join cohort_size c using (cohort_month)
group by a.cohort_month, a.months_since_start, c.cohort_customers
