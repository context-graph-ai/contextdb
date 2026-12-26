# A setting's two words may be separated by any SQL whitespace.
SET STORAGE_COMPACTION   START_RATIO 0.3;
SHOW STORAGE_COMPACTION   START_RATIO;
----
setting | value | source  (read 0, compared 0)
start_ratio | 0.3 | declared

SET STORAGE_COMPACTION
    STOP_RATIO 0.1;
SHOW STORAGE_COMPACTION	STOP_RATIO;
----
setting | value | source  (read 0, compared 0)
stop_ratio | 0.1 | declared

SET STORAGE_COMPACTION	MIN_INTERVAL 3 SECONDS;
SHOW STORAGE_COMPACTION  MIN_INTERVAL;
----
milliseconds  (read 0, compared 0)
3000
