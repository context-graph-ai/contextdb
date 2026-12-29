# `best_match(clue, ..)` counts what a row lacks of a full score: 0 is the best row on every clue. From
# [1, 0] the vectors of notes 3, 2 and 1 are at 0, 1 and 2.
CREATE TABLE notes (id INTEGER PRIMARY KEY, topic TEXT, body TEXT, v VECTOR(2), approved BOOLEAN);
CREATE INDEX notes_words ON notes USING words (body);
INSERT INTO notes VALUES (1, 'a', 'hello', [-1.0, 0.0], FALSE), (2, 'a', 'hello', [0.0, 1.0], NULL),
  (3, 'b', 'hello', [1.0, 0.0], FALSE), (4, 'b', 'refund', NULL, TRUE), (5, 'b', 'hello', NULL, TRUE);

# A row that lacks a clue stays in. Note 5 has none of the words and no vector: it is left out, though
# it is approved.
SELECT id, best_match(body <@> 'refund', v <=> [1.0, 0.0], approved) AS lacks, 'x' AS last
FROM notes ORDER BY BEST_MATCH(body <@> 'refund', v <=> [1.0, 0.0], approved);
----
id | lacks | *
4 | 1.0 | x
3 | 2.0 | x
2 | 2.5 | x
1 | 3.0 | x

# Two questions of one column are two clues: each finds and scores its own rows.
SELECT id, best_match(body <@> 'refund', body <@> 'hello') AS lacks, 'x' AS last
FROM notes ORDER BY best_match(body <@> 'refund', body <@> 'hello') LIMIT 5;
----
id | lacks | *
1 | 1.0 | x
2 | 1.0 | x
3 | 1.0 | x
4 | 1.0 | x
5 | 1.0 | x

# In another order it is the same number, counted over all rows and not over those that LIMIT shows.
SELECT id, best_match(v <=> [1.0, 0.0]) AS lacks, 'x' AS last
FROM notes ORDER BY v <=> [1.0, 0.0] LIMIT 2;
----
id | lacks | *
3 | 0.0 | x
2 | 0.5 | x

# Out of a WITH it is a number like any other, and NULL for a row that ORDER BY would leave out.
WITH found AS (SELECT topic, best_match(v <=> [1.0, 0.0]) AS lacks FROM notes)
SELECT topic, MIN(lacks) AS best, MIN(1 - lacks) AS worst, COUNT(lacks) AS n, COUNT(*) AS every
FROM found GROUP BY topic ORDER BY topic;
----
topic | best | worst | n | *
a | 0.5 | 0.0 | 2 | 2
b | 0.0 | 1.0 | 1 | 3

# What ORDER BY leaves out is not in the list of an IN either.
SELECT id FROM notes WHERE id IN (SELECT id FROM notes ORDER BY body <@> 'refund');
----
*
4

# A distance to a vector of another length is refused, also when no row has the word.
SELECT id FROM notes ORDER BY body <@> 'nowhere', v <=> [1.0, 0.0, 0.0] LIMIT 1;
----
error: VectorLengthsDiffer

# Only the first sort key leaves rows out. In a further one a NULL sorts as it does everywhere: last
# going up and first going down.
SELECT id FROM notes ORDER BY topic DESC, v <=> [1.0, 0.0];
----
*
3
4
5
2
1

SELECT id FROM notes ORDER BY topic, v <=> [1.0, 0.0] DESC LIMIT 4;
----
*
1
2
4
5

SELECT id FROM notes ORDER BY topic DESC, best_match(body <@> 'refund', v <=> [1.0, 0.0], approved);
----
*
4
3
5
2
1

SELECT id FROM notes ORDER BY v <=> [1.0, 0.0], body <@> 'refund';
----
*
3
2
1

SELECT COUNT(*) FROM notes WHERE id IN (SELECT id FROM notes ORDER BY topic, body <@> 'refund');
----
*
5

SELECT * FROM notes WHERE topic = 'a' ORDER BY best_match(v <=> [1.0, 0.0]) LIMIT 1;
----
id | topic | body | v | *
2 | a | hello | [0.0, 1.0] | NULL

# A nearer time counts more, before or after the one asked for, and a NULL time counts nothing. Of
# rows with the same number the further sort keys say which comes first.
CREATE TABLE moments (id INTEGER PRIMARY KEY, v VECTOR(2), at TIMESTAMP, asked TIMESTAMP);
INSERT INTO moments VALUES
  (1, [1.0, 0.0], '2026-01-01T14:00:00Z', '2026-01-01T12:00:00Z'),
  (2, [1.0, 0.0], '2026-01-01T11:00:00Z', '2026-01-01T12:00:00Z'),
  (3, [1.0, 0.0], '2026-01-01T12:00:00Z', '2026-01-01T12:00:00Z'),
  (4, [1.0, 0.0], NULL, '2026-01-01T12:00:00Z');
SELECT id, best_match(v <=> [1.0, 0.0], at <-> asked) AS lacks, 'x' AS last
FROM moments ORDER BY best_match(v <=> [1.0, 0.0], at <-> asked), id DESC;
----
id | lacks | *
3 | 0.0 | x
2 | 0.5 | x
4 | 1.0 | x
1 | 1.0 | x

# Rows alike in every sort key stand by the key of their table, also when an index gives them the
# other way round, and without a declared key as they were saved.
CREATE TABLE ties (code TEXT, n INTEGER, tag TEXT, v VECTOR(2), PRIMARY KEY (code, n));
INSERT INTO ties VALUES ('ab', 1, 'x', [1.0, 0.0]), ('a', 300, 'y', [1.0, 0.0]),
  ('a', -7, 'z', [1.0, 0.0]);
SELECT code, n, 'x' AS last FROM ties WHERE tag > 'a' ORDER BY best_match(v <=> [1.0, 0.0]);
----
code | n | *
a | -7 | x
a | 300 | x
ab | 1 | x

CREATE INDEX ties_tag ON ties (tag);
SELECT code, n, 'x' AS last FROM ties WHERE tag > 'a' ORDER BY best_match(v <=> [1.0, 0.0]);
----
code | n | *
a | -7 | x
a | 300 | x
ab | 1 | x

SELECT code, n, 'x' AS last FROM ties WHERE tag > 'a'
ORDER BY tag IS NULL, best_match(v <=> [1.0, 0.0]);
----
code | n | *
a | -7 | x
a | 300 | x
ab | 1 | x

# With no nearness and no words in the order they come as the index gives them.
SELECT code, n, 'x' AS last FROM ties WHERE tag > 'a' ORDER BY v IS NULL;
----
code | n | *
ab | 1 | x
a | 300 | x
a | -7 | x

CREATE TABLE keyless (name TEXT, v VECTOR(2));
INSERT INTO keyless VALUES ('one', [1.0, 0.0]), ('next', [1.0, 0.0]), ('last', [1.0, 0.0]);
SELECT name FROM keyless ORDER BY best_match(v <=> [1.0, 0.0]);
----
*
one
next
last

# The clues may lie in two tables. A sound without its picture is in no row, so it sets no scale, and
# picture 1 stays in though it has no sound.
CREATE TABLE pictures (id INTEGER PRIMARY KEY, moment INTEGER, v VECTOR(2));
CREATE TABLE sounds (moment INTEGER PRIMARY KEY, v VECTOR(2));
INSERT INTO pictures VALUES (1, 10, [1.0, 0.0]), (2, 20, [0.0, 1.0]), (3, 30, [-1.0, 0.0]);
INSERT INTO sounds VALUES (20, [1.0, 0.0]), (30, [0.0, 1.0]), (40, [-1.0, 0.0]);
SELECT p.id, best_match(p.v <=> [1.0, 0.0], s.v <=> [1.0, 0.0]) AS lacks
FROM pictures p LEFT JOIN sounds s ON s.moment = p.moment
ORDER BY best_match(p.v <=> [1.0, 0.0], s.v <=> [1.0, 0.0]) LIMIT 3;
----
id | *
2 | 0.5
1 | 1.0
3 | 2.0
