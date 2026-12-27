# Cosine search sorts by distance and then primary key, even when inserts arrive out of order.
# From [1, 0, 0, 0], rows 1 and 2 have distance 0, row 5 is between, rows 3, 7 and 8 have 1, and row 4 has 2.

CREATE TABLE points (id INTEGER PRIMARY KEY, tag TEXT, v VECTOR(4));
INSERT INTO points (id, tag, v)
VALUES (7, 'blue', '[0, 0, 3, 0]'),
       (4, 'blue', [-1.0, 0.0, 0.0, 0.0]),
       (2, 'red', [2.0, 0.0, 0.0, 0.0]),
       (8, 'red', [0.0, 0.0, 0.0, 0.0]),
       (5, 'red', [0.1, 0.2, 0.0, 0.0]),
       (1, 'red', [1.0, 0.0, 0.0, 0.0]),
       (6, 'blue', NULL),
       (3, 'blue', [0.0, 1.0, 0.0, 0.0]);

# A vector prints as its numbers in brackets, whichever way it was written, and no vector as NULL.
SELECT id, v FROM points WHERE id >= 5 ORDER BY id;
----
id | v  (read 4, compared 0)
5 | [0.1, 0.2, 0.0, 0.0]
6 | NULL
7 | [0.0, 0.0, 3.0, 0.0]
8 | [0.0, 0.0, 0.0, 0.0]

# The vector searched from is a literal or its quoted text.
SELECT id FROM points ORDER BY v <=> [1.0, 0.0, 0.0, 0.0] LIMIT 3;
----
id  (read 6, compared 10)
1
2
5

SELECT id FROM points ORDER BY v <=> '[1,0,0,0]' LIMIT 3;
----
id  (read 6, compared 10)
1
2
5

# Sort by the REAL distance expression or its alias.
SELECT id, v <=> '[1,0,0,0]' AS distance FROM points ORDER BY distance LIMIT 7;
----
id | distance  (read 14, compared 7)
1 | 0.0
2 | 0.0
5 | *
3 | 1.0
7 | 1.0
8 | 1.0
4 | 2.0

SELECT id, v <=> '[1,0,0,0]' AS distance FROM points ORDER BY v <=> '[1,0,0,0]' LIMIT 4;
----
id | distance  (read 10, compared 13)
1 | 0.0
2 | 0.0
5 | *
3 | 1.0

SELECT id, v <=> '[1,0,0,0]' AS distance FROM points ORDER BY v <=> '[1,0,0,0]' ASC LIMIT 4;
----
id | distance  (read 10, compared 13)
1 | 0.0
2 | 0.0
5 | *
3 | 1.0

# One minus the distance is the similarity, worked out like any other arithmetic.
SELECT id, 1 - (v <=> '[1,0,0,0]') AS similarity FROM points ORDER BY v <=> '[1,0,0,0]' LIMIT 7;
----
id | similarity  (read 14, compared 7)
1 | 1.0
2 | 1.0
5 | *
3 | 0.0
7 | 0.0
8 | 0.0
4 | -1.0

# A distance with no name is called what any unnamed expression is called.
SELECT id, v <=> '[1,0,0,0]' FROM points ORDER BY v <=> '[1,0,0,0]' LIMIT 2;
----
id | ?column?  (read 4, compared 9)
1 | 0.0
2 | 0.0

# SELECT * includes only the table's columns.
SELECT * FROM points ORDER BY v <=> '[1,0,0,0]' LIMIT 2;
----
id | tag | v  (read 4, compared 9)
1 | red | [1.0, 0.0, 0.0, 0.0]
2 | red | [2.0, 0.0, 0.0, 0.0]

SELECT id, tag FROM points ORDER BY v <=> '[1,0,0,0]' LIMIT 2;
----
id | tag  (read 4, compared 9)
1 | red
2 | red

# All distances tie at 1, including distances to or from a zero vector.
SELECT id, v <=> [0.0, 0.0, 0.0, 1.0] AS distance FROM points ORDER BY distance LIMIT 4;
----
id | distance  (read 11, compared 14)
1 | 1.0
2 | 1.0
3 | 1.0
4 | 1.0

SELECT id, v <=> [0.0, 0.0, 0.0, 0.0] AS distance FROM points ORDER BY distance LIMIT 2;
----
id | distance  (read 9, compared 14)
1 | 1.0
2 | 1.0

# A large LIMIT gives every row with a vector. LIMIT 0 gives none.
SELECT id FROM points ORDER BY v <=> '[1,0,0,0]' LIMIT 100;
----
id  (read 14, compared 7)
1
2
5
3
7
8
4

SELECT id FROM points ORDER BY v <=> '[1,0,0,0]' LIMIT 0;
----
id  (read 0, compared 0)

# WHERE selects the candidates before LIMIT. The two nearest rows overall are red.
SELECT id, v <=> '[1,0,0,0]' AS distance FROM points WHERE tag = 'blue' ORDER BY distance LIMIT 2;
----
id | distance  (read 8, compared 9)
3 | 1.0
7 | 1.0

SELECT id, v <=> '[1,0,0,0]' AS distance FROM points WHERE tag = 'blue' AND id > 3 ORDER BY distance LIMIT 5;
----
id | distance  (read 7, compared 2)
7 | 1.0
4 | 2.0

SELECT id FROM points WHERE tag = 'green' ORDER BY v <=> '[1,0,0,0]' LIMIT 5;
----
id  (read 7, compared 7)

# Each VECTOR column is searched by name. Row 4 has only a vision vector.
CREATE TABLE media (id INTEGER PRIMARY KEY, vector_text VECTOR(2), vector_vision VECTOR(3) WITH (quantization = 'SQ8'));
INSERT INTO media (id, vector_text, vector_vision)
VALUES (1, [1.0, 0.0], [0.0, 0.0, 1.0]),
       (2, [0.0, 1.0], [0.0, 1.0, 0.0]),
       (3, [-1.0, 0.0], [1.0, 0.0, 0.0]),
       (4, NULL, [2.0, 0.0, 0.0]);

SELECT id, vector_text <=> [1.0, 0.0] AS distance FROM media ORDER BY distance LIMIT 4;
----
id | distance  (read 6, compared 3)
1 | 0.0
2 | 1.0
3 | 2.0

SELECT id, vector_vision <=> [1.0, 0.0, 0.0] AS distance FROM media ORDER BY distance LIMIT 4;
----
id | distance  (read 8, compared 4)
3 | 0.0
4 | 0.0
1 | 1.0
2 | 1.0

# Each column has its own dimension, quantization and count (row 4 has no text vector).
SHOW VECTOR_INDEXES;
----
table | column | dimension | quantization | vector_count | bytes | partition_key_columns | max_partitions | live_partitions | search_mode | declared_indexing_threshold | effective_indexing_threshold | declared_probes | declared_compaction_mode | declared_compaction_change_percent | declared_compaction_tombstone_percent | effective_compaction_mode | effective_compaction_change_percent | effective_compaction_tombstone_percent | unindexed_vectors | tombstones | durable_vector_bytes | durable_index_bytes | indexed_available | maintenance_state | maintenance_vectors_total | maintenance_vectors_done | maintenance_vectors_remaining | unavailable_partitions | stalled_partitions | broad_route | recovery_action  (read 0, compared 0)
media | vector_text | 2 | F32 | 3 | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | *
media | vector_vision | 3 | SQ8 | 4 | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | *
points | v | 4 | F32 | 7 | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | * | *

# EXCLUDE VECTOR leaves rows visible to SELECT and omits them from EXACT, INDEXED and SHOW.
# UPDATE or propagation can exclude the nearest rows before LIMIT. Reverting state restores them.
CREATE TABLE sources (id INTEGER PRIMARY KEY, status TEXT NOT NULL)
STATE MACHINE (status: active -> [archived]);
CREATE TABLE claims (
  id INTEGER PRIMARY KEY,
  status TEXT NOT NULL,
  source_id INTEGER REFERENCES sources(id) ON STATE archived PROPAGATE SET superseded,
  v VECTOR(2)
) STATE MACHINE (status: active -> [invalidated, superseded], invalidated -> [active], superseded -> [active])
  PROPAGATE ON STATE invalidated EXCLUDE VECTOR
  PROPAGATE ON STATE superseded EXCLUDE VECTOR;
INSERT INTO sources (id, status) VALUES (1, 'active'), (2, 'active');
INSERT INTO claims (id, status, source_id, v)
VALUES (3, 'active', 2, [0.0, 1.0]),
       (1, 'active', 1, [1.0, 0.0]),
       (4, 'active', 2, [-1.0, 0.0]),
       (2, 'active', 1, [0.9, 0.1]),
       (5, 'active', 2, [0.5, 0.5]);

SELECT id FROM claims ORDER BY v <=> [1.0, 0.0] LIMIT 10;
----
id  (read 10, compared 5)
1
2
5
3
4

# Row 3 by an UPDATE; rows 1 and 2 by propagation, as source 1 is archived.
UPDATE claims SET status = 'invalidated' WHERE id = 3;
----
rows affected: 1  (read 1, compared 0)

UPDATE sources SET status = 'archived' WHERE id = 1;
----
rows affected: 1  (read 3, compared 0)

SELECT id FROM claims ORDER BY v <=> [1.0, 0.0] LIMIT 10;
----
id  (read 4, compared 2)
5
4

SELECT id FROM claims ORDER BY v <=> [1.0, 0.0] USE VECTOR INDEXED LIMIT 2;
----
id  (read 4, compared 2)
5
4

SELECT id, status FROM claims ORDER BY id;
----
id | status  (read 5, compared 0)
1 | superseded
2 | superseded
3 | invalidated
4 | active
5 | active

SHOW VECTOR_PARTITIONS FOR claims.v;
----
table | column | partition_key | live_rows | unindexed_vectors | tombstones | durable_vector_bytes | durable_index_bytes | indexed_available | availability_reason | maintenance_state | maintenance_reason | maintenance_vectors_total | maintenance_vectors_done | maintenance_vectors_remaining | lists | probes | recovery_action  (read 0, compared 0)
claims | v | {} | 2 | 2 | 0 | 0 | 0 | true | none | idle | none | 0 | 0 | 0 | NULL | NULL | none

UPDATE claims SET status = 'active' WHERE id IN (1, 2, 3);
----
rows affected: 3  (read 3, compared 0)

SELECT id FROM claims ORDER BY v <=> [1.0, 0.0] LIMIT 10;
----
id  (read 10, compared 5)
1
2
5
3
4

CREATE TABLE edges (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, target_id UUID NOT NULL, edge_type TEXT NOT NULL);
CREATE TABLE intents (id INTEGER PRIMARY KEY, status TEXT NOT NULL) STATE MACHINE (status: active -> [archived]);
CREATE TABLE decisions (id UUID PRIMARY KEY, status TEXT NOT NULL, intent_id INTEGER REFERENCES intents(id) ON STATE archived PROPAGATE SET invalidated, v VECTOR(2))
STATE MACHINE (status: active -> [invalidated])
PROPAGATE ON STATE invalidated EXCLUDE VECTOR
PROPAGATE ON EDGE CITES INCOMING STATE invalidated SET invalidated;
INSERT INTO intents (id, status) VALUES (1, 'active');
INSERT INTO decisions (id, status, intent_id, v) VALUES ('00000000-0000-0000-0000-000000000001', 'active', 1, [1.0, 0.0]), ('00000000-0000-0000-0000-000000000002', 'active', NULL, [0.9, 0.1]), ('00000000-0000-0000-0000-000000000003', 'active', NULL, [0.0, 1.0]);
INSERT INTO edges (id, source_id, target_id, edge_type) VALUES (1, '00000000-0000-0000-0000-000000000002', '00000000-0000-0000-0000-000000000001', 'CITES');
UPDATE intents SET status = 'archived' WHERE id = 1;
SELECT id FROM decisions ORDER BY v <=> [1.0, 0.0] LIMIT 10;
----
id  (read 2, compared 1)
00000000-0000-0000-0000-000000000003

SELECT [1e39, 1.0] <=> [1.0, 0.0];
----
error: NumberOutOfRange | the number 1e39 is out of range

SELECT [0.0, 0.0] <=> '[NaN, 1]';
----
error: VectorNotFinite | <=> needs finite vector components

SELECT id FROM media ORDER BY vector_text <=> '[1e39, 0.0]' LIMIT 1;
----
error: VectorNotFinite | <=> needs finite vector components

# A distance is a row value. Without LIMIT, every row with a vector is sorted.
SELECT id FROM points WHERE id > 3 ORDER BY v <=> '[1,0,0,0]';
----
id  (read 5, compared 0)
5
7
8
4

# Distances can filter, project, sort in reverse, break ties and compare two columns.
SELECT id FROM points WHERE v <=> '[1,0,0,0]' < 1.5 ORDER BY v <=> '[1,0,0,0]' LIMIT 4;
----
id  (read 10, compared 13)
1
2
5
3

SELECT id, v <=> '[1,0,0,0]' AS distance FROM points WHERE id IN (1, 4, 5) ORDER BY distance DESC LIMIT 3;
----
id | distance  (read 3, compared 0)
4 | 2.0
5 | *
1 | 0.0

SELECT id FROM points ORDER BY v <=> '[1,0,0,0]', id DESC LIMIT 1;
----
id  (read 17, compared 16)
2

CREATE TABLE pairs (id INTEGER PRIMARY KEY, a VECTOR(2), b VECTOR(2));
INSERT INTO pairs (id, a, b) VALUES (3, [0.0, 1.0], [1.0, 0.0]), (1, [1.0, 0.0], [0.0, 1.0]), (2, [1.0, 0.0], [1.0, 0.0]);
SELECT id FROM pairs ORDER BY a <=> b LIMIT 3;
----
id  (read 3, compared 0)
2
1
3

# EXCLUDE VECTOR rows stay out of an indexed-WHERE search and an aliased one. Row 1 is nearest.
CREATE TABLE held (id INTEGER PRIMARY KEY, status TEXT NOT NULL, grp INTEGER NOT NULL, v VECTOR(2))
STATE MACHINE (status: active -> [gone], gone -> [active]) PROPAGATE ON STATE gone EXCLUDE VECTOR;
CREATE INDEX held_grp ON held (grp);
INSERT INTO held (id, status, grp, v) VALUES (1, 'active', 1, [1.0, 0.0]), (2, 'active', 1, [0.5, 0.5]), (3, 'active', 2, [0.0, 1.0]);
UPDATE held SET status = 'gone' WHERE id = 1;
----
rows affected: 1  (read 1, compared 0)

SELECT id FROM held WHERE grp = 1 ORDER BY v <=> [1.0, 0.0] LIMIT 5;
----
id  (read 3, compared 1)
2

SELECT id FROM held h ORDER BY h.v <=> [1.0, 0.0] LIMIT 5;
----
id  (read 4, compared 2)
2
3

# On a table with EXCLUDE VECTOR states <=> is answered only as ORDER BY v <=> q LIMIT n.
SELECT id FROM held ORDER BY v <=> [1.0, 0.0];
----
error: StatesExcludedFromSearch

SELECT id FROM held ORDER BY v <=> [1.0, 0.0] DESC LIMIT 5;
----
error: StatesExcludedFromSearch

SELECT id FROM held ORDER BY (v <=> [1.0, 0.0]) + 0 LIMIT 5;
----
error: StatesExcludedFromSearch

SELECT id, v <=> [1.0, 0.0] AS distance FROM held WHERE id = 1;
----
error: StatesExcludedFromSearch

# Row 6 has no vector: in no answer, however the sort key is wrapped or followed.
SELECT id FROM points ORDER BY (v <=> [1.0, 0.0, 0.0, 0.0]) + 0 LIMIT 10;
----
id  (read 8, compared 0)
1
2
5
3
7
8
4

# LIMIT 0 is still validated.
SELECT id FROM points ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 0;
----
error: VectorIndexDimensionMismatch

# A filter an index serves asks distances only for its passing vector keys.
CREATE INDEX points_tag ON points (tag);
SELECT id FROM points WHERE tag = 'blue' ORDER BY v <=> [1.0, 0.0, 0.0, 0.0] LIMIT 2;
----
id  (read 6, compared 3)
3
7

SELECT id FROM points ORDER BY v <=> NULL LIMIT 2;
----
id  (read 0, compared 0)

SELECT id FROM points WHERE tag = 'absent' ORDER BY v <=> [1,0,0,0] LIMIT 2;
----
id  (read 0, compared 0)

SELECT id FROM points ORDER BY v <=> (SELECT v FROM points WHERE id = 1) LIMIT 3;
----
*
1
2
5

SELECT id FROM points ORDER BY v <=> (SELECT v FROM nowhere WHERE id = 1) LIMIT 3;
----
error: TableNotFound | table not found: nowhere

SELECT id FROM points ORDER BY v <=> (SELECT v FROM points WHERE id = 99) LIMIT 3;
----
*

SELECT id FROM points ORDER BY v <=> (SELECT '[1, 0]') LIMIT 3;
----
error: VectorIndexDimensionMismatch | vector index dimension mismatch on points.v: expected 4, got 2

# The distance comparison guards the raise when it is the first conjunct.
CREATE TABLE distance_guard (id INTEGER PRIMARY KEY, v VECTOR(2));
INSERT INTO distance_guard VALUES (1, [0.0, 1.0]);
SELECT id FROM distance_guard WHERE v <=> [1.0, 0.0] < 0.1 AND RAISE('guarded')
ORDER BY v <=> [1.0, 0.0] LIMIT 2;
----
*

SELECT id FROM distance_guard WHERE v <=> [0.0, 1.0] < 0.1 AND RAISE('near')
ORDER BY v <=> [0.0, 1.0] LIMIT 2;
----
error: Raised | near

SELECT id FROM distance_guard WHERE RAISE('first') AND v <=> [1.0, 0.0] < 0.1
ORDER BY v <=> [1.0, 0.0] LIMIT 2;
----
error: Raised | first

# The partition's index makes the same direct read under either name of the table.
CREATE TABLE by_tag (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, tag INTEGER NOT NULL, v VECTOR(2) PARTITION_KEY (ctx));
INSERT INTO by_tag VALUES
(1, 'a', 1, [1,1]), (2, 'a', 2, [1,2]), (3, 'a', 3, [1,3]), (4, 'a', 4, [1,4]),
(5, 'a', 5, [1,5]), (6, 'a', 6, [1,6]), (7, 'a', 7, [1,7]), (8, 'a', 8, [1,8]);
CREATE INDEX by_tag_idx ON by_tag (tag);
CREATE INDEX by_ctx_tag_idx ON by_tag (ctx, tag);

SELECT id FROM by_tag WHERE tag = 3 ORDER BY v <=> [1,0] USE VECTOR AUTO LIMIT 1;
----
id  (read 2, compared 1)
3

SELECT id FROM by_tag d WHERE d.tag = 3 ORDER BY d.v <=> [1,0] USE VECTOR AUTO LIMIT 1;
----
id  (read 2, compared 1)
3

SELECT id FROM by_tag WHERE tag = 3 ORDER BY v <=> [1,0] USE VECTOR EXACT LIMIT 1;
----
id  (read 2, compared 1)
3

SELECT id FROM by_tag d WHERE d.tag = 3 ORDER BY d.v <=> [1,0] USE VECTOR EXACT LIMIT 1;
----
id  (read 2, compared 1)
3
