# A comparison between a column and a value of another type is refused when the statement is
# read, whatever the table holds: on an empty table, in a SELECT, an UPDATE and a DELETE. It is
# never answered by leaving rows out. The conversions a write has still apply: quoted text is
# read as a UUID or a TIMESTAMP, and an INTEGER as a REAL.

CREATE TABLE things (
  id INTEGER PRIMARY KEY,
  n INTEGER,
  ratio REAL,
  label TEXT,
  flag BOOLEAN,
  ref UUID,
  at TIMESTAMP
);

# The table is empty, and each of these is refused all the same.
SELECT id FROM things WHERE n = 'seven';
----
error: NotComparable

SELECT id FROM things WHERE label = 7;
----
error: NotComparable

SELECT id FROM things WHERE label < 7;
----
error: NotComparable

SELECT id FROM things WHERE flag = 1;
----
error: NotComparable

SELECT id FROM things WHERE n = TRUE;
----
error: NotComparable

SELECT id FROM things WHERE ref = 7;
----
error: NotComparable

SELECT id FROM things WHERE at = 7;
----
error: NotComparable

SELECT id FROM things WHERE id = 'one';
----
error: NotComparable

SELECT id FROM things WHERE n IN (1, 'two');
----
error: NotComparable

SELECT id FROM things WHERE n = label;
----
error: NotComparable

SELECT id FROM things WHERE label = 'a' AND n > 'b';
----
error: NotComparable

UPDATE things SET n = 1 WHERE label = 7;
----
error: NotComparable

UPDATE things SET label = 'x' WHERE n >= 'seven';
----
error: NotComparable

DELETE FROM things WHERE n = 'seven';
----
error: NotComparable

DELETE FROM things WHERE flag = 'yes';
----
error: NotComparable

# A table that is not there is said first.
SELECT id FROM nowhere WHERE id = 'one';
----
error: TableNotFound

# What does compare, on the empty table: an answer of no rows and no refusal.
SELECT id FROM things WHERE n = 7 AND ratio > 1 AND label = 'seven' AND flag = TRUE;
----
id  (read 0, compared 0)

SELECT id FROM things WHERE n = NULL;
----
id  (read 0, compared 0)

INSERT INTO things (id, n, ratio, label, flag, ref, at)
VALUES (1, 7, 1.5, 'seven', TRUE, '550e8400-e29b-41d4-a716-446655440001', '2026-01-01T00:00:00Z'),
       (2, 8, 2.0, 'eight', FALSE, '550e8400-e29b-41d4-a716-446655440002', '2026-01-02T00:00:00Z'),
       (3, NULL, NULL, NULL, NULL, NULL, NULL);

# With rows in the table the refusals are the same, and no row is changed or removed.
SELECT id FROM things WHERE n = 'seven';
----
error: NotComparable

SELECT id FROM things WHERE label = 7;
----
error: NotComparable

UPDATE things SET n = 0 WHERE label = 7;
----
error: NotComparable

DELETE FROM things WHERE n = 'seven';
----
error: NotComparable

# Quoted text is read as a UUID, in either case, and as a TIMESTAMP.
SELECT id FROM things WHERE ref = '550E8400-E29B-41D4-A716-446655440002';
----
id  (read 3, compared 0)
2

SELECT id FROM things WHERE at = '2026-01-01T00:00:00Z';
----
id  (read 3, compared 0)
1

SELECT id FROM things WHERE at > '2026-01-01T12:00:00Z' ORDER BY id;
----
id  (read 3, compared 0)
2

# An INTEGER is read as a REAL.
SELECT id FROM things WHERE ratio = 2;
----
id  (read 3, compared 0)
2

SELECT id FROM things WHERE ratio > 1 ORDER BY id;
----
id  (read 3, compared 0)
1
2

# The same conversions in an UPDATE and a DELETE.
UPDATE things SET label = 'two' WHERE ratio = 2;
----
rows affected: 1  (read 3, compared 0)

UPDATE things SET n = 9 WHERE ref = '550e8400-e29b-41d4-a716-446655440001';
----
rows affected: 1  (read 3, compared 0)

DELETE FROM things WHERE at = '2026-01-02T00:00:00Z';
----
rows affected: 1  (read 3, compared 0)

SELECT id, n, label FROM things ORDER BY id;
----
id | n | label  (read 2, compared 0)
1 | 9 | seven
3 | NULL | NULL

# The value a SELECT gives has its column's type: a number is not compared with text there.
SELECT id FROM things WHERE n IN (SELECT label FROM things);
----
error: NotComparable

# A whole number and a REAL are equal only when they are the same number, through an index too.
CREATE TABLE wide (id INTEGER PRIMARY KEY, x REAL);
CREATE INDEX wide_x ON wide (x);
INSERT INTO wide (id, x) VALUES (1, 9007199254740992.0);
----
rows affected: 1  (read 0, compared 0)

SELECT id FROM wide WHERE x = 9007199254740993;
----
id  (read 1, compared 0)

SELECT id FROM wide WHERE x >= 9007199254740993;
----
id  (read 1, compared 0)

SELECT id FROM wide WHERE x = 9007199254740992;
----
id  (read 1, compared 0)
1

# A whole number a REAL cannot hold is above the REAL that is nearest it.
INSERT INTO wide (id, x) VALUES (2, 9223372036854775808.0);
----
rows affected: 1  (read 0, compared 0)

SELECT id FROM wide WHERE x > 9223372036854775807;
----
id  (read 2, compared 0)
2

# A text column and a UUID are not compared as they stand, and the error shows the cast that
# compares them. Other types get no such advice.
CREATE TABLE refs (id INTEGER PRIMARY KEY, case_txt TEXT, ref UUID);
INSERT INTO refs (id, case_txt, ref)
VALUES (1, '550e8400-e29b-41d4-a716-446655440001', '550e8400-e29b-41d4-a716-446655440001'), (2, '550e8400-e29b-41d4-a716-446655440001', '550e8400-e29b-41d4-a716-446655440002');
SELECT id FROM refs WHERE case_txt = ref;
----
error: NotComparable | cannot compare TEXT with UUID; cast the text, as in case_txt::uuid

SELECT a.id FROM refs a JOIN refs b ON a.ref = b.case_txt;
----
error: NotComparable | cannot compare UUID with TEXT; cast the text, as in case_txt::uuid

SELECT id FROM refs WHERE ref = 7;
----
error: NotComparable | cannot compare UUID with INTEGER

SELECT id FROM refs WHERE case_txt::uuid = ref;
----
id  (read 2, compared 0)
1
