# The unit is optional, and is binary in either case.
SET MEMORY_LIMIT 536870912;
SHOW MEMORY_LIMIT;
----
limit | used | available  (read 0, compared 0)
536870912 | * | *

SET DISK_LIMIT '512 MB';
SHOW DISK_LIMIT;
----
limit | used | available | on_disk  (read 0, compared 0)
536870912 | * | * | *

SET EVENT_INLINE_LIMIT 512b;
SHOW EVENT_INLINE_LIMIT;
----
limit  (read 0, compared 0)
512

SET EVENT_RETENTION_SIZE 4tB;
SHOW EVENT_RETENTION_SIZE;
----
limit  (read 0, compared 0)
4398046511104

CREATE SINK bounded MAX_WAITING_BYTES 64kB;
SHOW SINKS;
----
name | type | connected | next_event | waiting | last_delivered_at | attempts | last_failure | missed_before | blocked_on_event | waiting_bytes | max_waiting_bytes | suspend_after_failures | overflow_policy | missed_deliveries | state | failures_in_a_row | skipped | last_skip_reason  (read 0, compared 0)
bounded | callback | false | NULL | 0 | NULL | 0 | NULL | NULL | NULL | 0 | 65536 | NULL | drop-oldest | 0 | waiting_for_code | 0 | 0 | NULL
