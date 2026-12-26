# A missing value is a syntax error for every declared setting.
SET MEMORY_LIMIT;
----
error: ParseError

SET DISK_LIMIT;
----
error: ParseError

SET STORAGE_COMPACTION   START_RATIO;
----
error: ParseError

SET STORAGE_COMPACTION
    STOP_RATIO;
----
error: ParseError

SET STORAGE_COMPACTION MIN_INTERVAL;
----
error: ParseError

SET MAINTENANCE_POLL_INTERVAL;
----
error: ParseError

SET UNINDEXED_VECTOR_LIMIT;
----
error: ParseError

SET STATEMENT_STATISTICS_LIMIT;
----
error: ParseError

SET EVENT_RETENTION_SIZE;
----
error: ParseError

SET EVENT_RETENTION_AGE;
----
error: ParseError

SET CASCADE_DEPTH_LIMIT;
----
error: ParseError

SET EVENT_INLINE_LIMIT;
----
error: ParseError
