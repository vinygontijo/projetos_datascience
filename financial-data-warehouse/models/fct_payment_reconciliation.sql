-- Aggregate each side at the payment grain before comparing. A payment
-- can have several ledger entries and several processor installments.
with amounts as (
    select business_day, merchant_id, currency, payment_id,
           sum(case when source_system = 'LEDGER' then 1 else 0 end) as ledger_entries,
           sum(case when source_system = 'PROCESSOR' then 1 else 0 end) as processor_entries,
           sum(case when source_system = 'LEDGER' then amount_minor else 0 end) as ledger_minor,
           sum(case when source_system = 'PROCESSOR' then amount_minor else 0 end) as processor_minor
    from {{ ref('int_current_events') }}
    group by business_day, merchant_id, currency, payment_id
)
select *,
       ledger_minor - processor_minor as variance_minor,
       case
           when ledger_entries = 0 then 'MISSING_LEDGER'
           when processor_entries = 0 then 'MISSING_SETTLEMENT'
           when ledger_minor <> processor_minor then 'AMOUNT_MISMATCH'
           else 'MATCHED'
       end as reconciliation_status
from amounts
