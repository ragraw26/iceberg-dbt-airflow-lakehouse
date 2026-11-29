select
    payment_id,
    customer_id,
    cast(amount as decimal(12, 2))  as amount_usd,
    upper(currency)                 as currency,
    lower(status)                   as payment_status,
    paid_at,
    cast(paid_at as date)           as paid_date,
    _ingest_date
from {{ source('raw', 'payments') }}
