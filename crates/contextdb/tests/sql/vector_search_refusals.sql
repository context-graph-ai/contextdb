# What a similarity search refuses, each by the name of its kind. No refusal changes a row: the
# last statement reads the table back as it was written.

CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, closeness REAL, v VECTOR(3), w VECTOR(3));
INSERT INTO docs (id, title, v, w)
VALUES (1, 'one', [1.0, 0.0, 0.0], [0.0, 1.0, 0.0]), (2, 'two', [0.0, 1.0, 0.0], [1.0, 0.0, 0.0]);

# USE VECTOR belongs to a search, not to a plain ORDER BY.
SELECT id FROM docs ORDER BY id USE VECTOR EXACT LIMIT 2;
----
error: UseVectorRequiresVectorOrder

# The column left of <=> is a VECTOR column, and the vector has that column's dimension.
SELECT id FROM docs ORDER BY title <=> [1.0, 0.0, 0.0] LIMIT 2;
----
error: UnknownVectorIndex

SELECT id FROM docs ORDER BY v <=> [1.0, 0.0] LIMIT 2;
----
error: VectorIndexDimensionMismatch

SELECT id FROM docs ORDER BY v <=> '[1,0,0,0]' LIMIT 2;
----
error: VectorIndexDimensionMismatch

INSERT INTO docs (id, v) VALUES (3, [1.0, 0.0]);
----
error: ColumnTypeMismatch

UPDATE docs SET v = [1.0] WHERE id = 1;
----
error: ColumnTypeMismatch

# There is no search function, and a distance is not carried into a write: an UPDATE's value, a
# DELETE's filter. (A vector taken from another row is refused in rank_policy.sql, and every
# other use of <=> is an answer in vector_search.sql.)
SELECT vector_search(v, [1.0, 0.0, 0.0], 2) FROM docs;
----
error: FunctionNotSupported

UPDATE docs SET closeness = v <=> [1.0, 0.0, 0.0];
----
error: DistanceInWriteNotSupported

DELETE FROM docs WHERE v <=> [1.0, 0.0, 0.0] < 0.5;
----
error: DistanceInWriteNotSupported

# A search adds no score column. On a table without one the name is a column that is not there;
# on a table with one it is that column's own values.
SELECT id, score FROM docs ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 2;
----
error: ColumnNotFound

CREATE TABLE graded (id INTEGER PRIMARY KEY, score REAL, v VECTOR(3));
INSERT INTO graded (id, score, v) VALUES (1, 0.25, [0.0, 1.0, 0.0]), (2, 9.5, [1.0, 0.0, 0.0]);
SELECT id, score, v <=> [1.0, 0.0, 0.0] AS distance FROM graded ORDER BY distance LIMIT 2;
----
id | score | distance  (read 4, compared 2)
2 | 9.5 | 0.0
1 | 0.25 | 1.0

# Every row of the first table is as it was written.
SELECT id, title, closeness, v, w FROM docs ORDER BY id;
----
id | title | closeness | v | w  (read 2, compared 0)
1 | one | NULL | [1.0, 0.0, 0.0] | [0.0, 1.0, 0.0]
2 | two | NULL | [0.0, 1.0, 0.0] | [1.0, 0.0, 0.0]

INSERT INTO docs (id, v) VALUES (30, [1.0, 0.0]);
----
error: ColumnTypeMismatch

UPDATE docs SET v = [1.0] WHERE id = 1;
----
error: ColumnTypeMismatch

# An explicit request for the index is refused before the JOIN can read a row.
SELECT d.id FROM docs d JOIN docs a ON a.id = d.id WHERE RAISE('read a row')
ORDER BY d.v <=> [0,1,0] USE VECTOR INDEXED LIMIT 1;
----
error: NotAVectorSearch | USE VECTOR INDEXED needs a search for the nearest rows of one table, and this SELECT has a JOIN; write the search as a SELECT of its own, with FROM one table, ORDER BY column <=> vector, USE VECTOR INDEXED and LIMIT n, and put it into a WITH to do more with its rows; leave USE VECTOR INDEXED out: then every row is compared

SELECT id FROM docs UNION SELECT id FROM graded ORDER BY id USE VECTOR INDEXED LIMIT 1;
----
error: NotAVectorSearch

SELECT id FROM docs GROUP BY id, v ORDER BY v <=> [0,1,0] USE VECTOR INDEXED LIMIT 1;
----
error: NotAVectorSearch

SELECT DISTINCT id, v <=> [0,1,0] AS dist FROM docs ORDER BY dist USE VECTOR INDEXED LIMIT 1;
----
error: NotAVectorSearch

SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS n FROM docs
ORDER BY v <=> [0,1,0] USE VECTOR INDEXED LIMIT 1;
----
error: NotAVectorSearch

# The first key must compare a column to a fixed vector, nearest first.
SELECT id FROM docs ORDER BY title, v <=> [0,1,0] USE VECTOR INDEXED LIMIT 1;
----
error: NotAVectorSearch

SELECT id FROM docs ORDER BY v <=> [0,1,0] DESC USE VECTOR INDEXED LIMIT 1;
----
error: NotAVectorSearch

SELECT id FROM docs ORDER BY v <=> w USE VECTOR INDEXED LIMIT 1;
----
error: NotAVectorSearch

SELECT id FROM docs ORDER BY v <=> [0,1,0] USE VECTOR INDEXED;
----
error: NotAVectorSearch

WITH d AS (SELECT id, v FROM docs)
SELECT id FROM d ORDER BY v <=> [0,1,0] USE VECTOR INDEXED LIMIT 1;
----
error: NotAVectorSearch

SELECT id FROM (SELECT id, v FROM docs) d ORDER BY v <=> [0,1,0] USE VECTOR INDEXED LIMIT 1;
----
error: NotAVectorSearch

# Follow the advice to search one table first, then join its nearest row.
WITH nearest AS (SELECT id FROM docs ORDER BY v <=> [0,1,0] USE VECTOR INDEXED LIMIT 1)
SELECT d.id, a.title FROM nearest d JOIN docs a ON a.id = d.id;
----
id | title  (read 3, compared 3)
2 | two

# Leave the clause out and both rows of the join are compared.
SELECT d.id, a.title FROM docs d JOIN docs a ON a.id = d.id ORDER BY d.v <=> [0,1,0] LIMIT 1;
----
id | title  (read 4, compared 0)
2 | two

# AUTO and EXACT still allow the ordinary sort.
SELECT DISTINCT id, v <=> [0,1,0] AS dist FROM docs ORDER BY dist USE VECTOR AUTO LIMIT 1;
----
id | dist  (read 2, compared 0)
2 | 0.0

SELECT DISTINCT id, v <=> [0,1,0] AS dist FROM docs ORDER BY dist USE VECTOR EXACT LIMIT 1;
----
id | dist  (read 2, compared 0)
2 | 0.0

# A declared default is no request to use the index in a DISTINCT.
CREATE TABLE defaults (id INTEGER PRIMARY KEY, v VECTOR(2) SEARCH_MODE INDEXED);
INSERT INTO defaults VALUES (1, [0,1]), (2, [1,0]);
SELECT DISTINCT id, v <=> [1,0] AS dist FROM defaults ORDER BY dist LIMIT 1;
----
id | dist  (read 2, compared 0)
2 | 0.0

# Even without INDEXED, a UNION orders by result columns.
SELECT id FROM docs UNION SELECT id FROM graded ORDER BY v <=> [0,1,0] LIMIT 1;
----
error: UnionOrderByExpression | the ORDER BY of a UNION names columns of its result, not expressions

SELECT id FROM docs UNION SELECT id FROM graded ORDER BY v <=> [0,1,0] USE VECTOR AUTO LIMIT 1;
----
error: UnionOrderByExpression | the ORDER BY of a UNION names columns of its result, not expressions

SELECT id FROM docs UNION SELECT id FROM graded ORDER BY v <=> [0,1,0] USE VECTOR EXACT LIMIT 1;
----
error: UnionOrderByExpression | the ORDER BY of a UNION names columns of its result, not expressions
