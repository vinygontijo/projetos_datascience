select *
from {{ ref('mart_daily_close') }}
where net_variance_minor <> ledger_minor - processor_minor
   or absolute_variance_minor < abs(net_variance_minor)
   or open_items < 0 or open_items > payment_count
   or close_status <> case when open_items = 0 then 'BALANCED' else 'REVIEW' end
   or (open_items = 0 and absolute_variance_minor <> 0)
