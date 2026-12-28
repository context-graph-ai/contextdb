# Joins: INNER, LEFT and CROSS, with the names a statement may give its tables.

CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE tags (id INTEGER PRIMARY KEY, item_id INTEGER, label TEXT);
CREATE INDEX tags_item ON tags (item_id);
INSERT INTO items (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c');
INSERT INTO tags (id, item_id, label) VALUES (10, 1, 'x'), (11, 1, 'y'), (12, 2, 'x'), (13, NULL, 'z');

# An inner join gives one row for each pair the condition holds for. A qualifier may be the
# table's own name, and a result column is named by its column alone.
SELECT items.id, tags.label FROM items INNER JOIN tags ON items.id = tags.item_id
ORDER BY items.id, tags.label;
----
id | label  (read 6, compared 0)
1 | x
1 | y
2 | x

# A bare JOIN is an inner join, and a name after a table is its alias with or without AS.
SELECT x.name, y.label FROM items x JOIN tags y ON x.id = y.item_id WHERE y.label = 'x'
ORDER BY x.id;
----
name | label  (read 6, compared 0)
a | x
b | x

# A left join keeps a left row that nothing matches, with NULL for the right side.
SELECT i.id, t.label FROM items AS i LEFT JOIN tags AS t ON i.id = t.item_id
ORDER BY i.id, t.label;
----
id | label  (read 6, compared 0)
1 | x
1 | y
2 | x
3 | NULL

# CROSS JOIN gives the rows of an inner join whose condition always holds.
SELECT i.id, t.id FROM items i CROSS JOIN tags t WHERE t.id >= 12 ORDER BY i.id, t.id;
----
id | id  (read 5, compared 0)
1 | 12
1 | 13
2 | 12
2 | 13
3 | 12
3 | 13

SELECT i.id, t.id FROM items i INNER JOIN tags t ON 1 = 1 WHERE t.id >= 12 ORDER BY i.id, t.id;
----
id | id  (read 5, compared 0)
1 | 12
1 | 13
2 | 12
2 | 13
3 | 12
3 | 13

# A qualifier that names no table or alias of the statement is refused, though another table
# has the column.
SELECT id FROM items WHERE x.name = 'a';
----
error: ColumnNotFound

# A join condition that cannot be worked out is a refusal, never fewer rows.
SELECT i.id FROM items i JOIN tags t ON -t.label > 0;
----
error: NotComparable

# Three tables: an inner join and a left join after it, each table under an alias. A tag with
# no note is kept with NULL.
CREATE TABLE notes (id INTEGER PRIMARY KEY, tag_id INTEGER, note TEXT);
INSERT INTO notes (id, tag_id, note) VALUES (100, 10, 'n10'), (101, 12, 'n12');
SELECT i.id, t.label, n.note FROM items AS i INNER JOIN tags AS t ON i.id = t.item_id
LEFT JOIN notes n ON n.tag_id = t.id ORDER BY i.id, t.label;
----
id | label | note  (read 8, compared 0)
1 | x | n10
1 | y | NULL
2 | x | n12

# Keywords in lower case say the same as the first statement of this script.
select items.id, tags.label from items inner join tags on items.id = tags.item_id
order by items.id, tags.label;
----
id | label  (read 6, compared 0)
1 | x
1 | y
2 | x

# A name two relations give is refused, and so is a table named twice.
SELECT id FROM items LEFT JOIN tags ON items.id = tags.item_id;
----
error: AmbiguousColumn

SELECT * FROM items JOIN items ON items.id = items.id;
----
error: TableNamedTwice

# A WHERE with a SELECT in it filters a join.
SELECT i.id, t.label FROM items i JOIN tags t ON i.id = t.item_id
WHERE i.id IN (SELECT item_id FROM tags WHERE label = 'y') ORDER BY t.label;
----
id | label  (read 7, compared 0)
1 | x
1 | y

# A bare ORDER BY name that the select list gives is that column, not the first of that name.
SELECT tags.id FROM items JOIN tags ON items.id = tags.item_id ORDER BY id DESC;
----
id  (read 6, compared 0)
12
11
10

# The name of an unaliased function is an output column, read before any input column of the
# same name (Postgres).
CREATE TABLE ca (id INTEGER PRIMARY KEY, count INTEGER);
CREATE TABLE cb (id INTEGER PRIMARY KEY, count INTEGER);
INSERT INTO ca (id, count) VALUES (1, 10);
INSERT INTO cb (id, count) VALUES (1, 20);
SELECT COUNT(*) FROM ca JOIN cb ON ca.id = cb.id ORDER BY count;
----
count  (read 2, compared 0)
1

# WHERE runs only on joined rows, with AND tested in the order written.
SELECT i.id FROM items i INNER JOIN tags t ON FALSE WHERE RAISE('empty join');
----
*

SELECT i.id FROM items i INNER JOIN tags t ON FALSE
WHERE i.id IN (SELECT item_id FROM tags WHERE item_id IN (SELECT RAISE('nested')));
----
*

SELECT i.id FROM items i INNER JOIN tags t ON FALSE WHERE i.id / 0 = 1;
----
*

SELECT i.id FROM items i JOIN tags t ON i.id = t.item_id
WHERE t.id = 99 AND RAISE('guarded');
----
id  (read 6, compared 0)

SELECT i.id FROM items i JOIN tags t ON i.id = t.item_id
WHERE RAISE('first') AND t.id = 99;
----
error: Raised | first

SELECT i.id FROM items i INNER JOIN tags t ON FALSE
WHERE RAISE('empty join') AND t.missing = 99;
----
error: ColumnNotFound

# A join by a cast gives the pairs whose text is the other table's UUID, whichever table is
# written first. A guard before the cast keeps it from a text that is no UUID.
CREATE TABLE cases (id UUID PRIMARY KEY, no INTEGER);
CREATE TABLE case_notes (id INTEGER PRIMARY KEY, kind TEXT, txt TEXT);
INSERT INTO cases (id, no) VALUES ('550e8400-e29b-41d4-a716-446655440001', 1), ('550e8400-e29b-41d4-a716-446655440002', 2), ('550e8400-e29b-41d4-a716-446655440003', 3);
INSERT INTO case_notes (id, kind, txt)
VALUES (1, 'case', '550e8400-e29b-41d4-a716-446655440001'), (2, 'case', '550E8400-E29B-41D4-A716-446655440002'), (3, 'case', NULL), (4, 'person', 'Ann'),
       (5, 'case', '550e8400-e29b-41d4-a716-446655440001'), (6, 'case', '550e8400-e29b-41d4-a716-446655440009');
SELECT n.id, c.no FROM case_notes n JOIN cases c ON n.kind = 'case' AND n.txt::uuid = c.id
ORDER BY n.id;
----
id | *
1 | 1
2 | 2
5 | 1

SELECT n.id, c.no FROM cases c JOIN case_notes n ON n.kind = 'case' AND c.id = CAST(n.txt AS UUID)
ORDER BY n.id;
----
id | *
1 | 1
2 | 2
5 | 1

SELECT n.id, c.no FROM case_notes n LEFT JOIN cases c ON n.kind = 'case' AND n.txt::uuid = c.id
ORDER BY n.id;
----
id | *
1 | 1
2 | 2
3 | NULL
4 | NULL
5 | 1
6 | NULL

SELECT c.no, n.id FROM cases c LEFT JOIN case_notes n ON n.kind = 'case' AND n.txt::uuid = c.id
ORDER BY c.no, n.id;
----
no | *
1 | 1
1 | 5
2 | 2
3 | NULL

# With no guard the text that is no UUID is reached, and refused by its text.
SELECT n.id, c.no FROM case_notes n JOIN cases c ON n.txt::uuid = c.id;
----
error: InvalidUuid | invalid input syntax for type uuid: "Ann"

SELECT n.id, c.no FROM cases c LEFT JOIN case_notes n ON c.id = n.txt::uuid;
----
error: InvalidUuid | invalid input syntax for type uuid: "Ann"

# A row that has no partner is refused as well when a part of ON cannot be worked out for it: a column
# of a WITH holds vectors of two lengths, or a number in one row and a text in another.
CREATE TABLE one (id INTEGER PRIMARY KEY, n INTEGER, s TEXT);
INSERT INTO one VALUES (1, NULL, 'hello');
WITH w AS (SELECT 1 AS id, [1.0, 0.0] AS v UNION ALL SELECT 2 AS id, [1.0, 0.0, 0.0] AS v)
SELECT w.id FROM w JOIN one ON w.v <=> [1.0, 0.0] < 1.0 AND w.id = one.id;
----
error: VectorLengthsDiffer

WITH w AS (SELECT 2 AS id, COALESCE(n, s) AS x FROM one)
SELECT w.id FROM w JOIN one ON (w.x <-> 1) < 5 AND w.id = one.id;
----
error: ArithmeticNeedsNumbers
