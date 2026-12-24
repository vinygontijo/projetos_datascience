-- Batch id is the order in which evidence became available in this store.
-- It is independent of a SQL Server LSN and of a limit's effective date.
CREATE TABLE IF NOT EXISTS batches (
    batch_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    fingerprint TEXT NOT NULL,
    received INTEGER NOT NULL,
    accepted INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS authorizations (
    lsn TEXT NOT NULL,
    seq TEXT NOT NULL,
    op TEXT NOT NULL CHECK (op IN ('upsert', 'delete')),
    authorization_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    decided_at TEXT NOT NULL,
    amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0),
    batch_id INTEGER NOT NULL REFERENCES batches,
    PRIMARY KEY (lsn, seq, authorization_id)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS revisions (
    event_id TEXT PRIMARY KEY NOT NULL,
    account_id TEXT NOT NULL,
    effective_at TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    limit_cents INTEGER CHECK (limit_cents >= 0),
    batch_id INTEGER NOT NULL REFERENCES batches,
    UNIQUE (account_id, effective_at, revision)
);

CREATE INDEX IF NOT EXISTS auth_history ON authorizations
    (authorization_id, lsn DESC, seq DESC);
CREATE INDEX IF NOT EXISTS limit_history ON revisions
    (account_id, effective_at, revision DESC);
