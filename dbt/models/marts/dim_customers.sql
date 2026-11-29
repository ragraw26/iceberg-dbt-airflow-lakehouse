-- Type 2 slowly changing dimension built from the CDC log.
-- Building SCD2 from the full change history (instead of a dbt snapshot) keeps it
-- deterministic and backfill-safe: replaying history always gives the same result,
-- and changes that arrive in the same batch are not collapsed.
with versions as (
    select * from {{ ref('stg_customers') }}
),

scd as (
    select
        customer_id,
        country_code,
        acquisition_channel,
        email_opt_in,
        signup_date,
        updated_at as valid_from,
        lead(updated_at) over (partition by customer_id order by updated_at) as valid_to
    from versions
),

current_plan as (
    select customer_id, plan_id as current_plan_id
    from {{ ref('int_subscription_periods') }}
    where is_current
)

select
    {{ dbt.concat(["s.customer_id", "'|'", "cast(s.valid_from as varchar)"]) }} as customer_sk,
    s.customer_id,
    s.country_code,
    s.acquisition_channel,
    s.email_opt_in,
    s.signup_date,
    s.valid_from,
    s.valid_to,
    s.valid_to is null as is_current,
    case when s.valid_to is null then cp.current_plan_id end as current_plan_id
from scd s
left join current_plan cp on cp.customer_id = s.customer_id
