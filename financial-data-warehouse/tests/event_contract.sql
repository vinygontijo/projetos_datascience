-- A tie would make the winning revision nondeterministic.
select source_system, event_id, revision
from {{ ref('int_event_history') }}
group by source_system, event_id, revision
having count(*) <> 1
    or event_id is null or trim(event_id) = ''
    or revision is null or revision < 1
    or sum(case when business_day is null or amount_minor is null
                     or coalesce(trim(merchant_id), '') = ''
                     or coalesce(trim(payment_id), '') = ''
                     or coalesce(currency, '') not in ('BRL', 'USD')
                     or coalesce(event_state, '') not in ('POSTED', 'VOID')
                then 1 else 0 end) > 0
