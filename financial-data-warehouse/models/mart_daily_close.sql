with totals as (
    select business_day, merchant_id, currency,
           count(*) as payment_count,
           sum(ledger_minor) as ledger_minor,
           sum(processor_minor) as processor_minor,
           sum(variance_minor) as net_variance_minor,
           sum(abs(variance_minor)) as absolute_variance_minor,
           sum(case when reconciliation_status <> 'MATCHED' then 1 else 0 end) as open_items
    from {{ ref('fct_payment_reconciliation') }}
    group by business_day, merchant_id, currency
)
select *, case when open_items = 0 then 'BALANCED' else 'REVIEW' end as close_status
from totals
