# An unknown second word stays unsupported even when it starts with a known word.
SET STORAGE_COMPACTION MIN_INTERVAL_EXTRA;
----
error: PlanError

SET STORAGE_COMPACTION   SOMETHING;
----
error: PlanError
