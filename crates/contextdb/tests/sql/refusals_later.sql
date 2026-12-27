# What this version does not read is refused by name when the statement is planned: no table
# named here exists, and none is looked up.

# The clauses that describe or steer a vector index.
CREATE TABLE q (id INTEGER PRIMARY KEY, v VECTOR(3) SEARCH (candidates = 64));
----
error: IndexOptionsNotSupported

CREATE TABLE q (id INTEGER PRIMARY KEY, v VECTOR(3) IVF (lists = 16));
----
error: IndexOptionsNotSupported

# After the clauses this version reads, they are still refused by name and not as a syntax error.
CREATE TABLE q (id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, v VECTOR(3) PARTITION_KEY (tenant) MAX_PARTITIONS 4 SEARCH_MODE AUTO IVF (LISTS = 64, PROBES = 8));
----
error: IndexOptionsNotSupported

SELECT id FROM q ORDER BY v <=> [1.0, 0.0, 0.0] USE VECTOR INDEXED (candidates = 64) LIMIT 1;
----
error: NotSupported

SELECT id FROM q ORDER BY v <-> [1.0, 0.0, 0.0] LIMIT 1;
----
error: NotSupported | <-> is not supported in this version of the library

# Erasure, removal by age, and the store's own settings.
SET MEMORY_LIMIT 64M -- note
;

SET MAINTENANCE_POLL_INTERVAL 5 /* note */ SECONDS;

SET MEMORY_LIMIT '''NONE''';
----
error: UnexpectedWord

# A real setting that is written wrongly is a syntax error (no value) or an invalid value (a bad one), never "not supported".
SET MEMORY_LIMIT;
----
error: StatementEndsTooSoon

SET MEMORY_LIMIT = ;
----
error: StatementEndsTooSoon

SET MEMORY_LIMIT foo;
----
error: InvalidValue | invalid value for MEMORY_LIMIT: 'foo'; give a size such as 64M or UNLIMITED or DEFAULT

SET MEMORY_LIMIT 64m;
SHOW MEMORY_LIMIT;
----
limit | used | available  (read 0, compared 0)
67108864 | * | *

SET DISK_LIMIT 1000;
SHOW DISK_LIMIT;
----
limit | used | available | on_disk  (read 0, compared 0)
1000 | * | * | *

SET DISK_LIMIT UNLIMITED;

SET UNKNOWN_SETTING 1;
----
error: NotSupported | SET UNKNOWN_SETTING is not supported in this version of the library

DISCARD FROM notes WHERE id = 1;
----
error: NotSupported

SET MAINTENANCE_POLL_INTERVAL 5;
----
error: InvalidValue

SET STORAGE_COMPACTION ON;
----
error: NotSupported

CREATE TABLE q (id INTEGER PRIMARY KEY, parent INTEGER) FOLLOWS PARENT PURGE;
----
error: NotSupported

# What belongs to several tenants and to sync.
DECLARE TENANT TABLE POLICY notes;
----
error: NotSupported

SHOW TENANT TABLE POLICY;
----
error: NotSupported | SHOW TENANT is not supported in this version of the library

SHOW SYNC BINDINGS;
----
error: NotSupported | SHOW SYNC is not supported in this version of the library

SHOW SYNC_CONFLICT_POLICY;
----
error: NotSupported | SHOW SYNC_CONFLICT_POLICY is not supported in this version of the library

SHOW DELIVERY OUTCOMES;
----
error: NotSupported | SHOW DELIVERY is not supported in this version of the library

# What no version reads, each by its own kind where it has one.
CREATE PROCEDURE tidy() AS 'DELETE FROM notes';
----
error: StoredProcNotSupported

SELECT id FROM notes WHERE body MATCH 'word';
----
error: FullTextSearchNotSupported

WITH RECURSIVE up AS (SELECT id FROM notes) SELECT id FROM up;
----
error: RecursiveCteNotSupported

SELECT id FROM notes WHERE EXISTS (SELECT id FROM tags);
----
error: ExistsNotSupported

SELECT id, RANK() OVER (ORDER BY id) AS r FROM notes;
----
error: WindowFunctionNotSupported

# A row value stands beside =, <> and IN, and nowhere else.
SELECT (id, id) FROM notes;
----
error: RowValueMisplaced

SELECT id FROM notes INTERSECT SELECT id FROM tags;
----
error: NotSupported

SELECT id FROM notes EXCEPT SELECT id FROM tags;
----
error: NotSupported

INSERT INTO notes (id) SELECT id FROM tags;
----
error: NotSupported

SELECT n.id FROM notes n RIGHT JOIN tags t ON n.id = t.id;
----
error: NotSupported

SELECT n.id FROM notes n FULL JOIN tags t ON n.id = t.id;
----
error: NotSupported

SELECT n.id FROM notes n, tags t;
----
error: TableListNotSupported

BEGIN;
----
error: NotSupported

COMMIT;
----
error: NotSupported

ROLLBACK;
----
error: NotSupported
