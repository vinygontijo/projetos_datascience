# Modern Financial Data Warehouse

**Can a settlement report balance to the cent and still be wrong?** Yes. For merchant M1 on February 1, the ledger and processor each report BRL 133.00. One payment is short by BRL 2.00 and another is over by BRL 2.00. A daily total hides both exceptions.

This portfolio project uses synthetic payment events to build a reconciliation queue and a daily close report. Snowflake hosts the data, dbt models and tests it, and an Airflow DAG schedules the build. A local SQLite harness runs the same transformation SQL without credentials.

## Try it locally

From the project root, use Python 3.10+ with SQLite 3.25+ and no third-party packages.

```sh
python3 local/check.py
python3 local/check.py --report
```

The eight tests include split settlements on both sides, refunds, duplicate revisions, late corrections, currency mismatches and a missing zero-value entry. The report prints the following four rows, shown here with selected columns. All amounts are integer minor units.

| Business day | Merchant | Currency | Ledger | Processor | Net gap | Sum of absolute gaps | Open payments | Close |
|---|---|---|---:|---:|---:|---:|---:|---|
| 2026-02-01 | M1 | BRL | 13300 | 13300 | 0 | 400 | 2 | REVIEW |
| 2026-02-01 | M1 | USD | 6200 | 6200 | 0 | 0 | 0 | BALANCED |
| 2026-02-01 | M2 | BRL | 1100 | 1100 | 0 | 2200 | 2 | REVIEW |
| 2026-02-02 | M1 | BRL | 3000 | 3000 | 0 | 0 | 0 | BALANCED |

For M2, the two BRL 11.00 amounts have different payment references. The absolute gap counts both unmatched sides. It measures reconciliation workload in monetary units and should never be reported as a loss estimate.

## How the close works

| Model | Grain and decision |
|---|---|
| [int_event_history](models/int_event_history.sql) | Append the ledger and processor feeds. Retain every revision with its source. |
| [int_current_events](models/int_current_events.sql) | Select the latest revision per source and event. A final VOID removes the entire event. |
| [fct_payment_reconciliation](models/fct_payment_reconciliation.sql) | Sum each side by business day, merchant, currency and payment ID. Entry counts distinguish an absent side from a zero balance. |
| [mart_daily_close](models/mart_daily_close.sql) | Close each merchant, currency and business day only if all payment references match. A group without active events has no report row. |

The [input contract](tests/event_contract.sql) rejects duplicate revision keys. A [conservation test](tests/amount_conservation.sql) checks that aggregation preserves signed amounts and entry counts. The [golden case](tests/offsetting_differences.sql) is specific to these fixtures. Replace that test when using different inputs.

### Investigate a payment

Run this query in the demo schema to see the four exceptions. Positive variance means that the ledger is higher than the processor. Negative amounts in either feed represent refunds.

```sql
select business_day, merchant_id, currency, payment_id,
       ledger_minor, processor_minor, variance_minor, reconciliation_status
from fct_payment_reconciliation
where reconciliation_status <> 'MATCHED'
order by business_day, merchant_id, currency, payment_id
```

## Build in Snowflake

Use a sandbox account with a dedicated database and warehouse. The role needs warehouse and database usage plus permission to create or use the `PAYMENT_CLOSE_DEMO` schema and own its demo tables and views. The build writes objects and may consume credits. Use a role restricted to the sandbox.

The [profile](config/profiles.yml) uses password authentication. In an environment that supports it, inject the following variables through a secret manager or a protected shell environment.

```sh
export SNOWFLAKE_ACCOUNT='your-account-identifier'
export SNOWFLAKE_USER='your-sandbox-user'
export SNOWFLAKE_ROLE='your-sandbox-role'
export SNOWFLAKE_DATABASE='your-sandbox-database'
export SNOWFLAKE_WAREHOUSE='your-sandbox-warehouse'
read -r -s -p 'Snowflake password: ' DBT_ENV_SECRET_SNOWFLAKE_PASSWORD
export DBT_ENV_SECRET_SNOWFLAKE_PASSWORD
```

Run in Bash with Python 3.11. Adapt the authentication configuration if the account requires a different method.

```sh
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/dbt debug --profiles-dir config
.venv/bin/dbt build --profiles-dir config --fail-fast
.venv/bin/dbt docs generate --profiles-dir config
```

## Schedule in Airflow

The [DAG](dags/payment_close.py) targets an existing Airflow 2.10 environment. Make this project and its separate dbt virtual environment available at the same absolute path on each worker. Set `PAYMENT_CLOSE_ROOT` to that path and inject the Snowflake variables in the worker environment. Keep credentials out of the DAG.

In the Airflow environment, with `AIRFLOW_HOME` set and the default DAG directory enabled, run the following from this project root.

```sh
export PAYMENT_CLOSE_ROOT="$PWD"
cp dags/payment_close.py "$AIRFLOW_HOME/dags/"
airflow dags test payment_close_demo 2026-02-03
```

The test invokes a real warehouse build. The scheduled task runs daily at 06:00 UTC with one retry. Each run recomputes the full synthetic history, so a late revision can repair a previous day. Reprocessing the same inputs yields the same report.

## Scope and verification

The local harness resolves simple dbt references, creates SQLite views and executes all four singular SQL tests. It does not run the dbt adapter, Snowflake permissions or the Airflow scheduler. Those integrations require their own environments.

Both feeds already share a business date and payment ID. The example uses gross amounts before fees, with no currency conversion or timing tolerance. A real deployment would need agreed settlement calendars, fee treatment and a separate publication step for validated results. A failed dbt test can leave a materialized table in the sandbox.
