# ALTER TABLE changes live tables. tests/behaviour/alter.rs checks persistence.

CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b INTEGER);
INSERT INTO t (id, a, b) VALUES (1, 'one', 10), (2, 'two', 20);

# Old rows read a new column's default or NULL.
ALTER TABLE t ADD COLUMN c TEXT;
ALTER TABLE t ADD d INTEGER DEFAULT -9223372036854775808;
ALTER TABLE t ADD COLUMN e TEXT NOT NULL DEFAULT 'none';
ALTER TABLE t ADD COLUMN too_large REAL DEFAULT 1e400;
----
error: NumberOutOfRange | the number 1e400 is out of range

SELECT id, a, b, c, d, e FROM t ORDER BY id;
----
id | a | b | c | d | e  (read 2, compared 0)
1 | one | 10 | NULL | -9223372036854775808 | none
2 | two | 20 | NULL | -9223372036854775808 | none

INSERT INTO t (id, a) VALUES (3, 'three');
UPDATE t SET c = 'set' WHERE id = 1;
SELECT id, c, d, e FROM t ORDER BY id;
----
id | c | d | e  (read 3, compared 0)
1 | set | -9223372036854775808 | none
2 | NULL | -9223372036854775808 | none
3 | NULL | -9223372036854775808 | none

SELECT id FROM t WHERE d = -9223372036854775808 AND c IS NULL ORDER BY id;
----
id  (read 3, compared 0)
2
3

# A column that may hold no NULL needs a default when the table has rows.
ALTER TABLE t ADD COLUMN f TEXT NOT NULL;
----
error: AddedNotNull

ALTER TABLE t ADD COLUMN a TEXT;
----
error: ColumnDeclaredTwice

ALTER TABLE t ADD COLUMN k INTEGER PRIMARY KEY;
----
error: AddedPrimaryKey

ALTER TABLE nope ADD COLUMN a TEXT;
----
error: TableNotFound

SELECT f FROM t;
----
error: ColumnNotFound

ALTER TABLE t ADD COLUMN slug TEXT UNIQUE;
UPDATE t SET slug = 'first' WHERE id = 1;
UPDATE t SET slug = 'first' WHERE id = 2;
----
error: UniqueViolation

# A column is dropped with or without the word COLUMN, and the others keep their values.
ALTER TABLE t DROP b;
ALTER TABLE t DROP COLUMN d RESTRICT;
SELECT b FROM t;
----
error: ColumnNotFound

SELECT id, a, c, e FROM t ORDER BY id;
----
id | a | c | e  (read 3, compared 0)
1 | one | set | none
2 | two | NULL | none
3 | three | NULL | none

# CASCADE drops the column and its index. The default is RESTRICT.
CREATE INDEX t_by_c ON t (c, e);
ALTER TABLE t DROP COLUMN c;
----
error: ColumnInIndex

ALTER TABLE t DROP COLUMN c RESTRICT;
----
error: ColumnInIndex

SELECT id, c FROM t WHERE c = 'set';
----
id | c  (read 1, compared 0)
1 | set

CREATE INDEX t_by_c_late ON t (a, c);
ALTER TABLE t DROP COLUMN c CASCADE;
----
dropped_indexes  (read 0, compared 0)
t_by_c
t_by_c_late

DROP INDEX t_by_c ON t;
----
error: IndexNotFound

DROP INDEX t_by_c_late ON t;
----
error: IndexNotFound

ALTER TABLE t ADD COLUMN spare TEXT;
ALTER TABLE t DROP COLUMN spare CASCADE;
----
rows affected: 0  (read 0, compared 0)

SELECT c FROM t;
----
error: ColumnNotFound

# The name is free again, and no row reads what the dropped column held.
ALTER TABLE t ADD COLUMN c TEXT;
SELECT id, c FROM t ORDER BY id;
----
id | c  (read 3, compared 0)
1 | NULL
2 | NULL
3 | NULL

# A column is renamed, and an index over it follows the name.
CREATE INDEX t_by_a ON t (a);
ALTER TABLE t RENAME COLUMN a TO title;
SELECT a FROM t;
----
error: ColumnNotFound

SELECT id, title FROM t WHERE title = 'two';
----
id | title  (read 1, compared 0)
2 | two

ALTER TABLE t DROP COLUMN title;
----
error: ColumnInIndex

ALTER TABLE t RENAME COLUMN title TO e;
----
error: ColumnExists

ALTER TABLE t RENAME COLUMN nope TO other;
----
error: ColumnNotFound

# A column of the primary key is neither dropped nor renamed.
ALTER TABLE t DROP COLUMN id;
----
error: ColumnInKey

ALTER TABLE t DROP COLUMN id CASCADE;
----
error: ColumnInKey

ALTER TABLE t RENAME COLUMN id TO key;
----
error: ColumnInKey

SELECT id, title, c, e, slug FROM t ORDER BY id;
----
id | title | c | e | slug  (read 3, compared 0)
1 | one | NULL | none | first
2 | two | NULL | none | NULL
3 | three | NULL | none | NULL

# An IMMUTABLE column is neither dropped nor renamed; the column beside it is.
CREATE TABLE frozen (id INTEGER PRIMARY KEY, kind TEXT NOT NULL IMMUTABLE, note TEXT);
ALTER TABLE frozen DROP COLUMN kind;
----
error: ImmutableColumn

ALTER TABLE frozen DROP COLUMN kind CASCADE;
----
error: ImmutableColumn

ALTER TABLE frozen RENAME COLUMN kind TO sort;
----
error: ImmutableColumn

ALTER TABLE frozen DROP COLUMN note;

# A column of a VECTOR column's PARTITION_KEY is neither dropped nor renamed, with CASCADE or
# without, and no ALTER changes a partition key in place.
CREATE TABLE docs (
  id INTEGER PRIMARY KEY,
  tenant TEXT NOT NULL,
  v VECTOR(3) PARTITION_KEY (tenant) MAX_PARTITIONS 1 SEARCH_MODE INDEXED,
  loose VECTOR(3)
);
ALTER TABLE docs DROP COLUMN tenant;
----
error: VectorPartitionKeyInUse

ALTER TABLE docs DROP COLUMN tenant CASCADE;
----
error: VectorPartitionKeyInUse

ALTER TABLE docs RENAME COLUMN tenant TO owner;
----
error: VectorPartitionKeyInUse

ALTER TABLE docs ALTER COLUMN tenant SET DATA TYPE INTEGER;
----
error: UnexpectedWord

ALTER TABLE docs ALTER COLUMN tenant SET NOT NULL;
----
error: UnexpectedWord

ALTER TABLE docs ALTER COLUMN v SET PARTITION_KEY (id);
----
error: UnexpectedWord

ALTER TABLE docs ALTER COLUMN loose SET PARTITION_KEY (tenant);
----
error: UnexpectedWord

# The limit on partitions is raised, and the next partition is then accepted.
INSERT INTO docs (id, tenant, v) VALUES (1, 'north', [1.0, 0.0, 0.0]);
INSERT INTO docs (id, tenant, v) VALUES (2, 'south', [0.0, 1.0, 0.0]);
----
error: VectorPartitionLimitExceeded

ALTER TABLE docs ALTER COLUMN v SET MAX_PARTITIONS 2;
INSERT INTO docs (id, tenant, v) VALUES (2, 'south', [0.0, 1.0, 0.0]);
ALTER TABLE docs ALTER COLUMN v SET MAX_PARTITIONS 0;
----
error: InvalidVectorOption

ALTER TABLE docs ALTER COLUMN v SET MAX_PARTITIONS -1;
----
error: InvalidVectorOption

ALTER TABLE docs ALTER COLUMN loose SET MAX_PARTITIONS 4;
----
error: MaxPartitionsWithoutKey

# The column's search mode is changed, and the next search runs in it. A column too small to
# have an IVF has nothing for INDEXED to choose among, and INDEXED searches it as EXACT does.
SELECT id FROM docs ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 1;
----
id  (read 3, compared 2)
1

ALTER TABLE docs ALTER COLUMN v SET SEARCH_MODE EXACT;
SELECT id FROM docs ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 1;
----
id  (read 3, compared 2)
1

ALTER TABLE docs ALTER COLUMN v SET SEARCH_MODE INDEXED;
SELECT id FROM docs ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 1;
----
id  (read 3, compared 2)
1

ALTER TABLE docs ALTER COLUMN v SET SEARCH_MODE AUTO;
SELECT id FROM docs ORDER BY v <=> [0.0, 1.0, 0.0] LIMIT 1;
----
id  (read 3, compared 2)
2

ALTER TABLE docs ALTER COLUMN nope SET SEARCH_MODE EXACT;
----
error: ColumnNotFound

# The thresholds of the search index are changed online, and the next search and maintenance cycle
# read them: the declaration says what was written and what is in force, and DEFAULT takes the
# declaration away.
ALTER TABLE docs ALTER COLUMN v SET PROBES 2;
ALTER TABLE docs ALTER COLUMN v SET INDEXING_THRESHOLD 5000;
ALTER TABLE docs ALTER COLUMN v SET COMPACTION (CHANGE_PERCENT = 30, TOMBSTONE_PERCENT = 5);
SHOW VECTOR_INDEXES;
----
table | column | dimension | quantization | vector_count | bytes | partition_key_columns | max_partitions | live_partitions | search_mode | declared_indexing_threshold | effective_indexing_threshold | declared_probes | declared_compaction_mode | declared_compaction_change_percent | declared_compaction_tombstone_percent | effective_compaction_mode | effective_compaction_change_percent | effective_compaction_tombstone_percent | unindexed_vectors | tombstones | durable_vector_bytes | durable_index_bytes | indexed_available | maintenance_state | maintenance_vectors_total | maintenance_vectors_done | maintenance_vectors_remaining | unavailable_partitions | stalled_partitions | broad_route | recovery_action  (read 0, compared 0)
docs | loose | * | * | * | * | * | * | * | * | NULL | 100000 | NULL | NULL | NULL | NULL | PERCENT | 20 | 10 | * | * | * | * | * | * | * | * | * | * | * | * | *
docs | v | * | * | * | * | * | * | * | * | 5000 | 5000 | 2 | PERCENT | 30 | 5 | PERCENT | 30 | 5 | * | * | * | * | * | * | * | * | * | * | * | * | *

ALTER TABLE docs ALTER COLUMN v SET INDEXING_THRESHOLD DEFAULT;
ALTER TABLE docs ALTER COLUMN v SET PROBES DEFAULT;
ALTER TABLE docs ALTER COLUMN v SET COMPACTION NONE;
SHOW VECTOR_INDEXES;
----
table | column | dimension | quantization | vector_count | bytes | partition_key_columns | max_partitions | live_partitions | search_mode | declared_indexing_threshold | effective_indexing_threshold | declared_probes | declared_compaction_mode | declared_compaction_change_percent | declared_compaction_tombstone_percent | effective_compaction_mode | effective_compaction_change_percent | effective_compaction_tombstone_percent | unindexed_vectors | tombstones | durable_vector_bytes | durable_index_bytes | indexed_available | maintenance_state | maintenance_vectors_total | maintenance_vectors_done | maintenance_vectors_remaining | unavailable_partitions | stalled_partitions | broad_route | recovery_action  (read 0, compared 0)
docs | loose | * | * | * | * | * | * | * | * | NULL | 100000 | NULL | NULL | NULL | NULL | PERCENT | 20 | 10 | * | * | * | * | * | * | * | * | * | * | * | * | *
docs | v | * | * | * | * | * | * | * | * | NULL | 100000 | NULL | NONE | NULL | NULL | NONE | NULL | NULL | * | * | * | * | * | * | * | * | * | * | * | * | *

ALTER TABLE docs ALTER COLUMN v SET COMPACTION DEFAULT;
SHOW VECTOR_INDEXES;
----
table | column | dimension | quantization | vector_count | bytes | partition_key_columns | max_partitions | live_partitions | search_mode | declared_indexing_threshold | effective_indexing_threshold | declared_probes | declared_compaction_mode | declared_compaction_change_percent | declared_compaction_tombstone_percent | effective_compaction_mode | effective_compaction_change_percent | effective_compaction_tombstone_percent | unindexed_vectors | tombstones | durable_vector_bytes | durable_index_bytes | indexed_available | maintenance_state | maintenance_vectors_total | maintenance_vectors_done | maintenance_vectors_remaining | unavailable_partitions | stalled_partitions | broad_route | recovery_action  (read 0, compared 0)
docs | loose | * | * | * | * | * | * | * | * | NULL | 100000 | NULL | NULL | NULL | NULL | PERCENT | 20 | 10 | * | * | * | * | * | * | * | * | * | * | * | * | *
docs | v | * | * | * | * | * | * | * | * | NULL | 100000 | NULL | NULL | NULL | NULL | PERCENT | 20 | 10 | * | * | * | * | * | * | * | * | * | * | * | * | *

# A value CREATE TABLE refuses is refused here, and the declaration stays as it was.
CREATE TABLE p0 (id INTEGER PRIMARY KEY, v VECTOR(2) PROBES 0);
----
error: InvalidVectorOption

ALTER TABLE docs ALTER COLUMN v SET INDEXING_THRESHOLD 0;
----
error: InvalidVectorOption

ALTER TABLE docs ALTER COLUMN v SET RANK_POLICY (JOIN results ON id, FORMULA '1.0', SORT_KEY s);
----
error: UnexpectedWord

ALTER TABLE docs ALTER COLUMN v SET COMPACTION (CHANGE_PERCENT = 101);
----
error: InvalidVectorOption

# SEARCH and IVF tune what the lean index measures for itself: no version reads them.
ALTER TABLE docs ALTER COLUMN v SET SEARCH DEFAULT;
----
error: IndexOptionsNotSupported

ALTER TABLE docs ALTER COLUMN v SET IVF (LISTS = 64, PROBES = 8);
----
error: IndexOptionsNotSupported

# A VECTOR column is added with its whole declaration. A row written before has no vector and
# is in no search until it is given one.
CREATE TABLE passages (id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, body TEXT);
INSERT INTO passages (id, tenant, body) VALUES (1, 'north', 'old');
ALTER TABLE passages ADD COLUMN v VECTOR(2) PARTITION_KEY (tenant) MAX_PARTITIONS 2 SEARCH_MODE EXACT;
SELECT id, v FROM passages ORDER BY id;
----
id | v  (read 1, compared 0)
1 | NULL

SELECT id FROM passages ORDER BY v <=> [1.0, 0.0] LIMIT 5;
----
id  (read 0, compared 0)

INSERT INTO passages (id, tenant, body, v) VALUES (2, 'north', 'new', [1.0, 0.0]);
SELECT id FROM passages ORDER BY v <=> [1.0, 0.0] LIMIT 5;
----
id  (read 2, compared 1)
2

UPDATE passages SET v = [0.0, 1.0] WHERE id = 1;
SELECT id FROM passages ORDER BY v <=> [0.0, 1.0] LIMIT 5;
----
id  (read 4, compared 2)
1
2

INSERT INTO passages (id, tenant, body, v) VALUES (3, 'south', 'new', [1.0, 0.0]);
INSERT INTO passages (id, tenant, body, v) VALUES (4, 'east', 'new', [1.0, 0.0]);
----
error: VectorPartitionLimitExceeded

# An added VECTOR column is refused what a declared one is.
ALTER TABLE passages ADD COLUMN w VECTOR(2) NOT NULL;
----
error: AddedNotNull

ALTER TABLE passages ADD COLUMN w VECTOR(2) PARTITION_KEY (body);
----
error: PartitionColumnNullable

ALTER TABLE passages ADD COLUMN w VECTOR(0);
----
error: InvalidVectorOption

SELECT w FROM passages;
----
error: ColumnNotFound

# How long rows are kept is set and dropped. SYNC SAFE needs a direction that delivers, when
# either of the two is set.
CREATE TABLE scratch (id INTEGER PRIMARY KEY, body TEXT);
INSERT INTO scratch (id, body) VALUES (1, 'kept');
ALTER TABLE scratch SET RETAIN 7 DAYS;
ALTER TABLE scratch SET RETAIN 24 HOURS SYNC SAFE;
ALTER TABLE scratch SET SYNC PULL ONLY;
----
error: SyncSafeWithoutDelivery

ALTER TABLE scratch SET SYNC OFF;
----
error: SyncSafeWithoutDelivery

ALTER TABLE scratch SET SYNC PUSH ONLY;
ALTER TABLE scratch DROP RETAIN;
ALTER TABLE scratch SET SYNC PULL ONLY;
ALTER TABLE scratch SET RETAIN 1 DAYS SYNC SAFE;
----
error: SyncSafeWithoutDelivery

ALTER TABLE scratch SET RETAIN 1 DAYS;
ALTER TABLE scratch SET SYNC OFF;
ALTER TABLE scratch SET SYNC TWO WAY;
ALTER TABLE scratch SET RETAIN 24 HOURS SYNC SAFE PUSH ONLY;
----
error: RetainNamesDirection

# Which write wins, and how many versions are kept. Keeping only the current version is
# refused, by every statement that could bring it about, on a table that sends its rows out
# and keeps the first write.
ALTER TABLE scratch SET HISTORY CURRENT ONLY;
----
error: CurrentOnlyKeepsFirst

ALTER TABLE scratch SET SYNC CONFLICT KEEP LATEST;
ALTER TABLE scratch SET HISTORY CURRENT ONLY;
ALTER TABLE scratch SET SYNC CONFLICT KEEP FIRST;
----
error: CurrentOnlyKeepsFirst

ALTER TABLE scratch SET HISTORY ALL;
ALTER TABLE scratch SET SYNC CONFLICT KEEP FIRST;
ALTER TABLE scratch SET SYNC OFF;
ALTER TABLE scratch SET HISTORY CURRENT ONLY;
ALTER TABLE scratch SET SYNC TWO WAY;
----
error: CurrentOnlyKeepsFirst

ALTER TABLE scratch SET SYNC PUSH ONLY;
----
error: CurrentOnlyKeepsFirst

SELECT id, body FROM scratch;
----
id | body  (read 1, compared 0)
1 | kept

# An IMMUTABLE table takes neither RETAIN nor HISTORY CURRENT ONLY later.
CREATE TABLE ledger (id INTEGER PRIMARY KEY, body TEXT) IMMUTABLE SYNC OFF;
ALTER TABLE ledger SET RETAIN 7 DAYS;
----
error: ImmutableWithRetain

ALTER TABLE ledger SET HISTORY CURRENT ONLY;
----
error: ImmutableWithHistory

ALTER TABLE ledger SET HISTORY ALL;

# The counts a table keeps are replaced whole by one statement, on a table that has rows.
CREATE TABLE events (
  id INTEGER PRIMARY KEY,
  context_id INTEGER NOT NULL,
  connector_id TEXT NOT NULL,
  UNIQUE (context_id, id),
  UNIQUE (context_id, connector_id, id)
);
INSERT INTO events (id, context_id, connector_id) VALUES (1, 1, 'a'), (2, 1, 'a'), (3, 1, 'b'), (4, 2, 'a');
ALTER TABLE events SET MAINTAIN COUNT (context_id);
SELECT COUNT(*) AS n FROM events WHERE context_id = 1;
----
n  (read 0, compared 0)
3

ALTER TABLE events SET MAINTAIN COUNT (context_id), (context_id, connector_id);
SELECT COUNT(*) AS n FROM events WHERE context_id = 1 AND connector_id = 'a';
----
n  (read 0, compared 0)
2

ALTER TABLE events SET MAINTAIN COUNT ALL PREFIXES;
ALTER TABLE events SET MAINTAIN COUNT NONE;
ALTER TABLE events SET MAINTAIN COUNT DEFAULT;
SELECT COUNT(*) AS n FROM events WHERE context_id = 1;
----
n  (read 3, compared 0)
3

ALTER TABLE events SET MAINTAIN COUNT (connector_id);
----
error: CountListNotIndexed

ALTER TABLE events SET MAINTAIN COUNT (id);
----
error: CountListIsUnique

# A column named like a clause is still a column: it is added, renamed and dropped by its name.
CREATE TABLE words (id INTEGER PRIMARY KEY, state TEXT, retain TEXT);
ALTER TABLE words ADD COLUMN history TEXT;
ALTER TABLE words RENAME COLUMN state TO sync;
ALTER TABLE words DROP COLUMN retain;
INSERT INTO words (id, sync, history) VALUES (1, 'a', 'b');
SELECT id, sync, history FROM words;
----
id | sync | history  (read 1, compared 0)
1 | a | b

ALTER TABLE passages ADD COLUMN w VECTOR(2) NOT NULL;
----
error: AddedNotNull

# A column that refers to a parent takes no made id over rows that are there, for no parent has a
# new id. Nothing is added. A table with no rows takes it.
CREATE TABLE owners (id UUID PRIMARY KEY);
CREATE TABLE owned (id INTEGER PRIMARY KEY);
CREATE TABLE owned_later (id INTEGER PRIMARY KEY);
INSERT INTO owned (id) VALUES (1);
ALTER TABLE owned ADD COLUMN owner UUID DEFAULT uuidv7() REFERENCES owners(id);
----
error: ParentRowMissing

SELECT owner FROM owned;
----
error: ColumnNotFound

ALTER TABLE owned_later ADD COLUMN owner UUID DEFAULT uuidv7() REFERENCES owners(id);
