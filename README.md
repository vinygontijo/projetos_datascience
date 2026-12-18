# Data engineering and analytics projects

Two payment examples explore different ways a system can miss an exception. The first tracks activity over time. The second reconciles individual payments even when the totals match. Both use synthetic data and include local tests.

## [Payment fraud detection with PySpark and Kafka](./payment-fraud-streaming)

**How can we distinguish a checkout retry from several cards being tried on the same device?** A PySpark Structured Streaming job counts distinct cards before an approved payment. Replay eight scenarios and compare three review thresholds, including a shared device and a payment at a window boundary.

[Streaming job](./payment-fraud-streaming/detector.py) · [Test replay and recovery](./payment-fraud-streaming/test_replay.py) · [Evaluate the decisions](./payment-fraud-streaming/evaluate.py)

## [Financial data warehouse with Snowflake, dbt and Airflow](./financial-data-warehouse)

**Can two totals match while individual payments disagree?** In the sample, two reports each show BRL 133.00. One payment is short by BRL 2.00 and another is over by the same amount. Reconcile at payment level and see how the daily close catches both exceptions.

[Reconciliation model](./financial-data-warehouse/models/fct_payment_reconciliation.sql) · [Daily close](./financial-data-warehouse/models/mart_daily_close.sql) · [Eight local checks](./financial-data-warehouse/local/check.py)

## More work

- [Azure Databricks lakehouse](https://github.com/vinygontijo/arquitetura-medallion-databricks) · PySpark, Delta Lake and Terraform for sales reporting.
- [Diamond price prediction](./DESAFIO_DIAMENTE.ipynb) · A Jupyter notebook in Portuguese.
