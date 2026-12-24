# Capturing the two feeds

These optional, read-only examples assume an existing capture setup and a synthetic
dataset. The local replay starts with normalized files and needs neither service.
Neither script takes a baseline snapshot. On a populated system, pair a consistent
baseline with source positions captured at its boundary before trusting the audit.

## SQL Server

Run [authorizations.sql](authorizations.sql) in a client that can read two result
sets. The capture instance `dbo_Authorizations` must expose immutable
`authorization_id`, `account_id` (both string IDs), `decided_at` (UTC
`datetime2(0)`) and `amount_cents` (nonnegative BRL `bigint`). Keep every field
non-null. The first result returns one JSON string per change. Write each string
verbatim on its own line. The second returns the upper LSN, even for an empty window.

For the next read, bind the committed LSN as ten bytes, for example
`0x00000000000000000001`. NULL begins at the earliest retained change. SQL Server
includes both endpoints, so the query increments the previous upper bound.
To reduce page size, cap `@hi` at an earlier commit LSN inside the window.
A row count limit can split a transaction. A retention gap or CDC error 313
invalidates the extraction. Discard partial output and verify the range before retrying.

## MongoDB

Use an existing replica set or sharded cluster. In `limitRevisions`, each insert
has a unique string `_id`, string `account_id`, UTC BSON Date `effective_at`
(whole seconds), positive `revision` per account and effective instant, and
`limit_cents` in BRL. Null retracts that effective point. Integers must fit the
JavaScript safe range. Updates and deletes stop the export.

From this folder, start a watch **before** inserting synthetic events.

```sh
mongosh --norc --quiet "$MONGO_URI" --file limits.js > batch.ndjson 2> batch.log
```

The URI must select the database. With no checkpoint the watch starts now.
The script waits for a change, drains up to 500 events and writes a candidate
`RESUME_AFTER=` line to the log. Keep the token separate from the feed.
For a restart, set the environment variable to the full Extended JSON value
after the equals sign. An expired token requires a fresh baseline.

## Hand-off

Check the exit status, stage the complete page with its candidate checkpoint,
then commit the nonempty page to the replay store. Only then promote that
source's checkpoint. On failure, retry the same staged bytes and batch name.
Keep checkpoints independent across feeds. A MongoDB token cannot order SQL commits.

Run `node --test test_limits.js` to exercise the serializer and paging logic
using a stand-in cursor. Live database execution remains unverified.

[SQL Server CDC ranges](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/cdc-fn-cdc-get-all-changes-capture-instance-transact-sql)
· [MongoDB change streams](https://www.mongodb.com/docs/manual/reference/method/db.collection.watch/)
