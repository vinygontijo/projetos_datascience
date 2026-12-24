-- Bind this to the last fully committed upper bound. NULL starts at retention.
SET NOCOUNT ON;
DECLARE @last_committed binary(10) = NULL;
DECLARE @floor binary(10) = sys.fn_cdc_get_min_lsn(N'dbo_Authorizations');
DECLARE @hi binary(10) = sys.fn_cdc_get_max_lsn();

IF @floor IS NULL OR @floor = 0x00000000000000000000 OR @hi IS NULL OR @hi < @floor
    THROW 51000, 'Check capture instance, permissions and CDC readiness.', 1;
IF @last_committed > @hi
    THROW 51001, 'Checkpoint ahead of CDC. Verify database lineage.', 1;

DECLARE @lo binary(10) = CASE WHEN @last_committed IS NULL THEN @floor
    ELSE sys.fn_cdc_increment_lsn(@last_committed) END;
IF @lo IS NULL OR @lo < @floor
    THROW 51002, 'CDC retention gap. Rebuild from a consistent snapshot.', 1;

-- Both ends are inclusive. Never apply a row limit within a commit.
IF @lo <= @hi
BEGIN
    SELECT (
        SELECT 'sqlserver' AS [source],
               LOWER(CONVERT(char(20), c.__$start_lsn, 2)) AS [lsn],
               LOWER(CONVERT(char(20), c.__$seqval, 2)) AS [seq],
               CASE c.__$operation WHEN 1 THEN 'delete' ELSE 'upsert' END AS [op],
               c.authorization_id AS [authorization_id],
               c.account_id AS [account_id],
               CONVERT(char(19), c.decided_at, 126) + 'Z' AS [decided_at],
               c.amount_cents AS [amount_cents]
        FOR JSON PATH, INCLUDE_NULL_VALUES, WITHOUT_ARRAY_WRAPPER
    ) AS event_json
    FROM cdc.fn_cdc_get_all_changes_dbo_Authorizations(@lo, @hi, N'all') AS c
    WHERE c.__$operation IN (1, 2, 4)
    ORDER BY c.__$start_lsn, c.__$seqval, c.authorization_id;
END
ELSE
    SELECT CAST(NULL AS nvarchar(max)) AS event_json WHERE 1 = 0;

SELECT LOWER(CONVERT(char(20), @hi, 2)) AS through_lsn;
