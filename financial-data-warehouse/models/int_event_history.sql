-- Event IDs belong to one source. Revisions are complete replacements.
select 'LEDGER' as source_system, event_id, revision, business_day,
       merchant_id, payment_id, currency, amount_minor, event_state
from {{ ref('ledger_events') }}
union all
select 'PROCESSOR' as source_system, event_id, revision, business_day,
       merchant_id, payment_id, currency, amount_minor, event_state
from {{ ref('processor_events') }}
