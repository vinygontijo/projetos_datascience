with ranked as (
    select *,
           row_number() over (
               partition by source_system, event_id
               order by revision desc
           ) as recency
    from {{ ref('int_event_history') }}
)
-- Rank first so a later void cannot resurrect the original posting.
select source_system, event_id, revision, business_day,
       merchant_id, payment_id, currency, amount_minor
from ranked
where recency = 1 and event_state = 'POSTED'
