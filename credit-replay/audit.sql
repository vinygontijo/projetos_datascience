-- Filter by knowledge time BEFORE choosing any winning versions.
WITH auth_versions AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY authorization_id ORDER BY lsn DESC, seq DESC
           ) AS version_rank
    FROM authorizations
    WHERE batch_id <= :cutoff
),
limit_versions AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY account_id, effective_at ORDER BY revision DESC
           ) AS version_rank
    FROM revisions
    WHERE batch_id <= :cutoff
),
effective_limits AS (
    -- A null revision retracts the point itself. Its predecessor extends
    -- until the next surviving boundary. A limit of zero stays in force.
    SELECT account_id, event_id, revision, effective_at, limit_cents,
           LEAD(effective_at) OVER (
               PARTITION BY account_id ORDER BY effective_at
           ) AS ends_at
    FROM limit_versions
    WHERE version_rank = 1 AND limit_cents IS NOT NULL
)
SELECT a.authorization_id, a.account_id, a.decided_at, a.amount_cents,
       l.limit_cents,
       CASE WHEN l.event_id IS NULL THEN 'NO_LIMIT'
            WHEN a.amount_cents > l.limit_cents THEN 'OVER_LIMIT'
            ELSE 'WITHIN_LIMIT' END AS verdict,
       a.lsn, a.seq, l.event_id, l.revision, l.effective_at
FROM auth_versions AS a
LEFT JOIN effective_limits AS l
  ON l.account_id = a.account_id
 AND l.effective_at <= a.decided_at
 AND (a.decided_at < l.ends_at OR l.ends_at IS NULL)
WHERE a.version_rank = 1 AND a.op = 'upsert'
ORDER BY a.authorization_id;
