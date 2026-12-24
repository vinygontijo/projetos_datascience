# Financial data engineering

[![Credit replay tests](https://github.com/vinygontijo/projetos_datascience/actions/workflows/credit-replay.yml/badge.svg?branch=main)](https://github.com/vinygontijo/projetos_datascience/actions/workflows/credit-replay.yml)

[Credit limits](./credit-replay) · [Payment risk](./payment-fraud-streaming) · [Reconciliation](./financial-data-warehouse)

Three ways financial data can mislead a reviewer, from a late correction to two errors that cancel each other out. All three cases use synthetic records. To run the first one from the repository root, use Python 3.10+.

```sh
python credit-replay/replay.py
```

## [Credit limit history across SQL Server and MongoDB](./credit-replay)

**How did a BRL 780 authorization move from within its limit to BRL 80 over?** Reconstruct what the team knew at close, apply a backdated correction and replay stale events. The original report stays available for review.

[![One authorization, two versions of a credit limit](./credit-replay/restatement.svg)](./credit-replay)

[Run the case](./credit-replay/README.md) · [Time-aware SQL join](./credit-replay/audit.sql) · [Capture examples](./credit-replay/sources) · [Independent replay test](./credit-replay/test_oracle.py)

## [Payment fraud detection with PySpark and Kafka](./payment-fraud-streaming)

**How can we distinguish a checkout retry from several cards being tried on the same device?** A PySpark Structured Streaming job counts distinct cards before an approved payment. Replay eight scenarios and compare three review thresholds, including a shared device and a payment at a window boundary.

[Streaming job](./payment-fraud-streaming/detector.py) · [Test replay and recovery](./payment-fraud-streaming/test_replay.py) · [Evaluate the decisions](./payment-fraud-streaming/evaluate.py)

## [Financial data warehouse with Snowflake, dbt and Airflow](./financial-data-warehouse)

**Can two totals match while individual payments disagree?** In the sample, two reports each show BRL 133.00. One payment is short by BRL 2.00 and another is over by the same amount. Reconcile at payment level and see how the daily close catches both exceptions.

[Reconciliation model](./financial-data-warehouse/models/fct_payment_reconciliation.sql) · [Daily close](./financial-data-warehouse/models/mart_daily_close.sql) · [Eight local checks](./financial-data-warehouse/local/check.py)

## More work

- [Shared cluster costs](https://github.com/vinygontijo/arquitetura-medallion-databricks/tree/main/lakehouse-chargeback) · Allocate overlapping jobs, credits and idle time in PySpark and SQL.
- [Azure Databricks lakehouse](https://github.com/vinygontijo/arquitetura-medallion-databricks) · PySpark, Delta Lake and Terraform for sales reporting.
- [Diamond price prediction](./DESAFIO_DIAMENTE.ipynb) · A Jupyter notebook in Portuguese.
