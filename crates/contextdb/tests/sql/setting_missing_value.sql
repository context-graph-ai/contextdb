# A missing value is a syntax error for every declared setting.
SET MEMORY_LIMIT;
----
error: StatementEndsTooSoon

SET DISK_LIMIT;
----
error: StatementEndsTooSoon

SET STORAGE_COMPACTION   START_RATIO;
----
error: StatementEndsTooSoon

SET STORAGE_COMPACTION
    STOP_RATIO;
----
error: StatementEndsTooSoon

SET STORAGE_COMPACTION MIN_INTERVAL;
----
error: StatementEndsTooSoon

SET MAINTENANCE_POLL_INTERVAL;
----
error: StatementEndsTooSoon

SET UNINDEXED_VECTOR_LIMIT;
----
error: StatementEndsTooSoon

SET STATEMENT_STATISTICS_LIMIT;
----
error: StatementEndsTooSoon

SET EVENT_RETENTION_SIZE;
----
error: StatementEndsTooSoon

SET EVENT_RETENTION_AGE;
----
error: StatementEndsTooSoon

SET CASCADE_DEPTH_LIMIT;
----
error: StatementEndsTooSoon

SET EVENT_INLINE_LIMIT;
----
error: StatementEndsTooSoon
