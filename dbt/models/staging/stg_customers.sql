-- One row per customer *version*. The raw feed is a CDC log, so a customer can
-- appear many times; exact duplicate rows (re-delivered changes) are dropped.
with source as (
    select * from {{ source('raw', 'customers') }}
),

deduped as (
    select
        *,
        row_number() over (
            partition by customer_id, updated_at
            order by _ingest_date desc
        ) as _rn
    from source
)

select
    customer_id,
    upper(country)               as country_code,
    lower(acquisition_channel)   as acquisition_channel,
    email_opt_in,
    signup_date,
    updated_at,
    _ingest_date
from deduped
where _rn = 1
