-- Independently reconcile daily totals and row counts to the active events.
with deltas as (
    select business_day, merchant_id, currency,
           case when source_system = 'LEDGER' then amount_minor else 0 end as ledger_delta,
           case when source_system = 'PROCESSOR' then amount_minor else 0 end as processor_delta,
           1 as row_delta
    from {{ ref('int_current_events') }}
    union all
    select business_day, merchant_id, currency,
           -ledger_minor, -processor_minor, -(ledger_entries + processor_entries)
    from {{ ref('fct_payment_reconciliation') }}
)
select business_day, merchant_id, currency
from deltas
group by business_day, merchant_id, currency
having sum(ledger_delta) <> 0 or sum(processor_delta) <> 0 or sum(row_delta) <> 0
