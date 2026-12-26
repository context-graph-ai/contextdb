# Tasks 1 through 6 rank 1, 5, 3, 1.5, 1 and NULL from [1, 0]. Task 4 uses result 12, the lower key.
CREATE TABLE results (id INTEGER PRIMARY KEY, task_id INTEGER NOT NULL, success BOOLEAN NOT NULL);
CREATE INDEX results_task_id_idx ON results (task_id);
CREATE TABLE tasks (id INTEGER PRIMARY KEY, confidence REAL, v VECTOR(2) RANK_POLICY (
    JOIN results ON task_id,
    FORMULA '{confidence} + {vector_score} * coalesce({success}, 1.0)',
    SORT_KEY effective_confidence));
INSERT INTO tasks (id, confidence, v)
VALUES (6, NULL, [0.0, 1.0]), (3, 3.0, [-1.0, 0.0]), (5, 1.0, [0.0, 1.0]),
       (1, 0.0, [1.0, 0.0]), (4, 0.5, [2.0, 0.0]), (2, 5.0, [0.0, 1.0]);
INSERT INTO results VALUES (13, 4, FALSE), (12, 4, TRUE), (11, 3, FALSE), (10, 1, TRUE);
ALTER TABLE results ADD COLUMN vector_score REAL;
UPDATE results SET vector_score = 1000.0 * id;

SELECT id FROM tasks ORDER BY v <=> [1.0, 0.0] LIMIT 6;
----
id  (read 12, compared 6)
1
4
2
5
6
3

# Highest rank first, equal ranks (1 and 5) in key order, the task with no rank last.
SELECT id FROM tasks ORDER BY v <=> [1.0, 0.0] USE RANK effective_confidence LIMIT 6;
----
id  (read 16, compared 6)
2
3
4
1
5
6

# The best are taken before the LIMIT and OFFSET, not from the nearest.
SELECT id FROM tasks ORDER BY v <=> [1.0, 0.0] USE RANK effective_confidence LIMIT 2 OFFSET 2;
----
id  (read 14, compared 6)
4
1

SELECT * FROM tasks ORDER BY v <=> [1.0, 0.0] USE RANK effective_confidence LIMIT 1;
----
id | confidence | v  (read 11, compared 6)
2 | 5.0 | [0.0, 1.0]

# A ranked join can rank first in a WITH, or omit USE RANK and get the nearest task.
SELECT t.id FROM tasks t JOIN tasks a ON a.id = t.id
ORDER BY t.v <=> [-1.0, 0.0] USE RANK effective_confidence LIMIT 1;
----
error: NotAVectorSearch | USE RANK needs a search for the nearest rows of one table, and this SELECT has a JOIN; write the search as a SELECT of its own, with FROM one table, ORDER BY column <=> vector, USE RANK and LIMIT n, and put it into a WITH to do more with its rows; leave USE RANK out: then the rows come in the order of their distance

WITH ranked AS (SELECT id FROM tasks ORDER BY v <=> [-1.0, 0.0] USE RANK effective_confidence LIMIT 1)
SELECT t.id FROM ranked t JOIN tasks a ON a.id = t.id;
----
id  (read 12, compared 6)
2

SELECT t.id FROM tasks t JOIN tasks a ON a.id = t.id ORDER BY t.v <=> [-1.0, 0.0] LIMIT 1;
----
id  (read 12, compared 0)
3

SELECT id FROM tasks ORDER BY id USE RANK effective_confidence LIMIT 2;
----
error: UseRankRequiresVectorOrder

SELECT id FROM tasks ORDER BY v <=> [1.0, 0.0] USE RANK effective_confidence;
----
error: UseRankRequiresLimit

SELECT id FROM tasks ORDER BY v <=> [1.0, 0.0] USE RANK nothing LIMIT 2;
----
error: RankPolicyNotFound

SELECT id FROM tasks ORDER BY v <=> ROW_VECTOR('tasks', 'v', 1) LIMIT 2;
----
error: RowVectorNotSupported

# Task 1's lowest-key result (20, success) ranks it, though the index also holds success.
CREATE TABLE runs (id INTEGER PRIMARY KEY, task_id INTEGER NOT NULL, success BOOLEAN NOT NULL);
CREATE INDEX runs_task_idx ON runs (task_id, success);
CREATE TABLE jobs (id INTEGER PRIMARY KEY, task_id INTEGER, v VECTOR(2) RANK_POLICY (
  JOIN runs ON task_id, FORMULA '{vector_score} * coalesce({success}, 1.0)', SORT_KEY s));
INSERT INTO jobs (id, task_id, v) VALUES (1, 1, [1.0, 0.0]), (2, 2, [1.0, 1.0]), (3, NULL, [1.0, 0.0]);
INSERT INTO runs (id, task_id, success) VALUES (21, 1, FALSE), (20, 1, TRUE);

SELECT id FROM jobs ORDER BY v <=> [1.0, 0.0] USE RANK s LIMIT 3;
----
id  (read 8, compared 3)
1
3
2

CREATE TABLE outcomes (id INTEGER PRIMARY KEY, decision_id INTEGER NOT NULL, success BOOLEAN NOT NULL);
CREATE INDEX outcomes_d ON outcomes (decision_id);
CREATE TABLE decisions (id INTEGER PRIMARY KEY, v VECTOR(2) RANK_POLICY (JOIN outcomes ON decision_id, FORMULA '{vector_score} * coalesce({success}, 1.0)', SORT_KEY s));
INSERT INTO decisions (id, v) VALUES (1, [1.0, 0.0]), (2, [1.0, 0.0]), (3, [1.0, 0.0]);
INSERT INTO outcomes (id, decision_id, success) VALUES (10, 1, FALSE), (31, 3, TRUE), (30, 3, FALSE);
SELECT id FROM decisions ORDER BY v <=> [1.0, 0.0] USE RANK s LIMIT 3;
----
*
2
1
3

CREATE TABLE ents (id INTEGER PRIMARY KEY, v VECTOR(2) RANK_POLICY (JOIN results ON id, FORMULA '{vector_score} * coalesce({success}, 1.0)', SORT_KEY s));
INSERT INTO ents (id, v) VALUES (11, [1.0, 0.0]), (10, [1.0, 0.0]), (99, [1.0, 0.0]);
SELECT id FROM ents ORDER BY v <=> [1.0, 0.0] USE RANK s LIMIT 3;
----
*
10
99
11

CREATE TABLE rp1 (id INTEGER PRIMARY KEY, v VECTOR(2) RANK_POLICY (JOIN results ON id AND task_id = 1, FORMULA '{vector_score}', SORT_KEY s));
----
error: UnexpectedWord

CREATE TABLE rp2 (id INTEGER PRIMARY KEY, v VECTOR(2) RANK_POLICY (JOIN results ON id, task_id, FORMULA '{vector_score}', SORT_KEY s));
----
error: UnexpectedWord

CREATE TABLE rp3 (id INTEGER PRIMARY KEY, v VECTOR(2) RANK_POLICY (JOIN results ON id, FORMULA '{vector_score}', SORT_KEY s) ORDER BY id);
----
error: UnexpectedWord

# NaN outranks positive infinity and equal NaNs leave in key order.
CREATE TABLE pn (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, r REAL, v VECTOR(2) RANK_POLICY (
  JOIN results ON id, FORMULA '({n} + {vector_score}) * ({r} * 2)', SORT_KEY s));
INSERT INTO pn VALUES (1, 0, 1.0, [1.0, 0.0]), (2, 3, 1.0, [-1.0, 0.0]), (3, 0, 1e308, [1.0, 0.0]),
                      (5, 0, 1e308, [0.0, 1.0]), (4, 0, 1e308, [0.0, 1.0]), (6, 0, NULL, [1.0, 0.0]);
SELECT id FROM pn ORDER BY v <=> [1.0, 0.0] USE RANK s LIMIT 6;
----
id  (read 12, compared 6)
4
5
3
2
1
6

SELECT success FROM results WHERE id IN (10, 13) ORDER BY id;
----
success  (read 2, compared 0)
true
false

# A whole-number rank is ordered by its exact value: 2^53 + 1 is above 2^53, which one double holds.
CREATE TABLE big_rank (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, v VECTOR(2) RANK_POLICY (JOIN results ON id, FORMULA '{n}', SORT_KEY s));
INSERT INTO big_rank (id, n, v) VALUES (1, 9007199254740992, [1.0, 0.0]), (2, 9007199254740993, [1.0, 0.0]);
SELECT n FROM big_rank ORDER BY v <=> [1.0, 0.0] USE RANK s LIMIT 2;
----
*
9007199254740993
9007199254740992

# The distance, nearest first, is the one sort key a rank goes with.
SELECT id FROM tasks ORDER BY v <=> [1.0, 0.0], id USE RANK effective_confidence LIMIT 2;
----
error: UseRankRequiresVectorOrder

# The second sort key is still the first error when LIMIT is missing too.
SELECT id FROM tasks ORDER BY v <=> [1.0, 0.0], id USE RANK effective_confidence;
----
error: UseRankRequiresVectorOrder
