-- Golden case for the supplied synthetic seeds. The two gaps cancel in net.
select 1 as missing_expected_close
where not exists (
    select 1
    from {{ ref('mart_daily_close') }}
    where business_day = '2026-02-01' and merchant_id = 'M1' and currency = 'BRL'
      and payment_count = 4 and ledger_minor = 13300 and processor_minor = 13300
      and net_variance_minor = 0 and absolute_variance_minor = 400
      and open_items = 2 and close_status = 'REVIEW'
)
