# Replaying a credit limit correction

[![Credit replay tests](https://github.com/vinygontijo/projetos_datascience/actions/workflows/credit-replay.yml/badge.svg?branch=main)](https://github.com/vinygontijo/projetos_datascience/actions/workflows/credit-replay.yml)

[Audit query](audit.sql) · [SQL Server and MongoDB capture](sources/README.md) · [Independent replay test](test_oracle.py)

A reviewer opens yesterday’s close and sees a BRL 780 authorization within its limit. Today the same authorization shows up as BRL 80 over. Which report should they trust?

Both reports are reproducible. The authorization stayed the same. A limit revision arrived after the close, effective an hour **before** the purchase. This small, synthetic case brings together SQL Server change data capture (CDC) and MongoDB change stream events to explain the difference.

![At 10:00 the original limit was BRL 1,000. A later correction brought it down to BRL 700, leaving the 10:30 limit intact.](restatement.svg)

## Run the case

From the repository root, use Python 3.10+ with its built-in SQLite module. The replay runs offline.

```sh
cd credit-replay
python replay.py
python -m unittest -v
```

| Authorization | Amount (BRL) | At close | Restated | What changed |
| --- | ---: | --- | --- | --- |
| A-101 | 780.00 | Within limit | Over limit | Revision 3 replaced revision 1 for 09:00. |
| A-102 | 1,100.00 | Within limit | Within limit | At exactly 10:30, the next limit took effect. |
| A-103 | 250.00 | No limit on file | Within limit | A backfill supplied the missing limit. The noon record would have leaked future information. |
| A-104 | 95.00 | Within limit | Removed | A delete arrived from SQL Server. |

The final delivery contains four records. Two are duplicates. Two are new to the store but older than the winning versions. **Zero decisions change.** Sorting by arrival time would bring a deleted authorization back to life.

## Inspect the evidence

Load the batches into a local file. Read the original close *after* loading the corrections, then compare it with the latest view.

```sh
python replay.py load review.db close fixtures/close.ndjson
python replay.py load review.db correction fixtures/correction.ndjson
python replay.py load review.db retry fixtures/retry.ndjson
python replay.py report review.db --at close
python replay.py report review.db --compare close
python replay.py report review.db --at retry --compare correction
```

The last command prints `[]`. The previous one shows before and after records with the authorization’s log position, the limit’s event ID and its revision. A removed row has a null `after`. An evidence change is visible even if it leaves the verdict alone.

## Two clocks, two ordering rules

[The audit query](audit.sql) first asks what the store knew at the chosen batch. Only then does it rank changes and match the business times. Switching those steps would allow tomorrow’s correction to erase yesterday’s evidence.

| Feed | Stable identity | How the query selects a version |
| --- | --- | --- |
| [SQL Server](fixtures/close.ndjson) | Authorization ID, commit LSN and sequence value | Highest fixed-width hexadecimal LSN and sequence per authorization. A winning delete removes the record. |
| [MongoDB](fixtures/correction.ndjson) | Immutable event ID, with one revision per account and effective instant | Highest revision at each instant. A null limit retracts that boundary. A zero limit remains in force. |

The surviving limits form half-open intervals `[effective_at, next_effective_at)`. A left join preserves a missing limit as `NO_LIMIT`. All timestamps are UTC seconds. All amounts are nonnegative integer BRL cents. This case compares one authorization to a per-transaction cap. It does not calculate a revolving balance or make lending decisions.

## Failure and recovery

- [Ingestion](store.py) writes the batch receipt and its records in one transaction. Identical source retries are skipped. Reusing a source identity with a different payload rolls back the whole batch.
- A repeated batch name must contain the same ordered records. JSON object key order and whitespace can vary. A retry in a different order needs a new batch name.
- [Source capture](sources/README.md) includes optional T-SQL and mongosh exporters. Run `node --test sources/test_limits.js` with Node 20+ to check the MongoDB serializer against a simulated cursor. The live exporters still need integration testing against real database instances.
- [Acceptance tests](test_replay.py) cover failed writes, corrections, boundary times, precision and reopening a persisted store. [A second implementation](test_oracle.py) compares 40 historical snapshots with a direct Python replay after every delivery has landed.

For a larger deployment I would keep raw batches in immutable storage, track a separate checkpoint per feed and recompute only affected accounts. Here the entire batch fits in memory and a report reads its full history. A batch describes evidence received by this store. It cannot prove both sources were caught up at the same instant.
