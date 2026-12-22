# CREATE FUNCTION keeps one statement; a trigger that names it runs it for each row it fires on,
# inside the write, with the row's values as $table.column. No program code is needed.

CREATE TABLE camera_checks (id INTEGER PRIMARY KEY, missed_checks INTEGER NOT NULL, notes TEXT);
CREATE TABLE sites (id INTEGER PRIMARY KEY, name TEXT);

CREATE FUNCTION fill_camera_note AS 'UPDATE camera_checks SET notes = ''Check camera connection'' WHERE id = $camera_checks.id AND missed_checks >= 3 AND notes IS NULL';
CREATE TRIGGER note_on_insert AFTER INSERT ON camera_checks FOR EACH ROW EXECUTE FUNCTION fill_camera_note();

INSERT INTO camera_checks (id, missed_checks) VALUES (7, 4);
INSERT INTO camera_checks (id, missed_checks) VALUES (8, 1);

SELECT id, missed_checks, notes FROM camera_checks ORDER BY id;
----
id | missed_checks | notes  (read 2, compared 0)
7 | 4 | Check camera connection
8 | 1 | NULL

SHOW FUNCTIONS;
----
name | text  (read 0, compared 0)
fill_camera_note | UPDATE camera_checks SET notes = 'Check camera connection' WHERE id = $camera_checks.id AND missed_checks >= 3 AND notes IS NULL

# A name already declared is refused; OR REPLACE takes its place, and the next row runs the new text.
CREATE FUNCTION fill_camera_note AS 'SELECT 1';
----
error: SchemaInvalid | schema invalid: function 'fill_camera_note' already exists

CREATE OR REPLACE FUNCTION fill_camera_note AS 'UPDATE camera_checks SET notes = ''Inspect camera cable'' WHERE id = $camera_checks.id AND missed_checks >= 3 AND notes IS NULL';

INSERT INTO camera_checks (id, missed_checks) VALUES (9, 5);

SELECT notes FROM camera_checks WHERE id = 9;
----
notes  (read 1, compared 0)
Inspect camera cable

# A function's text is one SELECT, INSERT, UPDATE or DELETE, read and checked when it is declared.
CREATE FUNCTION two AS 'SELECT 1; SELECT 2';
----
error: PlanError | plan error: a function's text is one SELECT, INSERT, UPDATE or DELETE statement

CREATE FUNCTION made AS 'CREATE TABLE x (id INTEGER PRIMARY KEY)';
----
error: PlanError | plan error: a function's text is one SELECT, INSERT, UPDATE or DELETE statement

CREATE FUNCTION unread AS 'SELEC 1';
----
error: ParseError

CREATE FUNCTION args(a INTEGER) AS 'SELECT 1';
----
error: PlanError | plan error: a function with arguments is not supported in this version of the library

CREATE FUNCTION bare AS 'SELECT id FROM camera_checks WHERE id = $id';
----
error: PlanError | plan error: $id in function 'bare' names no column of the firing row: write $table.column

CREATE FUNCTION both AS 'SELECT id FROM camera_checks WHERE id = $camera_checks.id OR id = $sites.id';
----
error: PlanError | plan error: function 'both' reads the rows of two tables, 'camera_checks' and 'sites': a function reads the one row that fired it

CREATE FUNCTION nowhere AS 'SELECT 1 FROM sites WHERE id = $cameras.id';
----
error: TableNotFound

CREATE FUNCTION no_column AS 'SELECT 1 FROM sites WHERE id = $camera_checks.serial';
----
error: ColumnNotFound

CREATE FUNCTION wrong_table AS 'UPDATE nowhere SET notes = NULL';
----
error: TableNotFound

CREATE FUNCTION count AS 'SELECT 1';
----
error: SchemaInvalid | schema invalid: 'count' is a function built into the engine

CREATE FUNCTION NOW AS 'SELECT 1';
----
error: SchemaInvalid | schema invalid: 'now' is a function built into the engine

# A count written as a value of the row is any count until the row is known.
CREATE FUNCTION recent AS 'SELECT id FROM camera_checks ORDER BY id LIMIT $camera_checks.missed_checks';
CREATE FUNCTION nested AS 'UPDATE camera_checks SET notes = ''first'' WHERE id IN (SELECT id FROM camera_checks ORDER BY id LIMIT $camera_checks.missed_checks OFFSET $camera_checks.id)';

# So is a value written into a column that takes no NULL.
CREATE TABLE copies (id INTEGER PRIMARY KEY, missed INTEGER NOT NULL);
CREATE FUNCTION copy_check AS 'INSERT INTO copies (id, missed) VALUES ($camera_checks.id, $camera_checks.missed_checks + 1)';

# A trigger runs a function that exists, on the table whose row it reads, for one change.
CREATE TRIGGER lost AFTER INSERT ON camera_checks FOR EACH ROW EXECUTE FUNCTION nope();
----
error: SchemaInvalid | schema invalid: function 'nope' does not exist

CREATE TRIGGER elsewhere AFTER INSERT ON sites FOR EACH ROW EXECUTE FUNCTION fill_camera_note();
----
error: SchemaInvalid | schema invalid: trigger 'elsewhere' on table 'sites' runs function 'fill_camera_note', which reads a row of table 'camera_checks'

CREATE TRIGGER both_changes AFTER INSERT OR UPDATE ON camera_checks FOR EACH ROW EXECUTE FUNCTION fill_camera_note();
----
error: PlanError | plan error: AFTER takes one change per trigger

# AFTER DELETE runs the function on the row as the delete found it.
CREATE TABLE removed (id INTEGER PRIMARY KEY, missed INTEGER, notes TEXT);
CREATE FUNCTION keep_removed AS 'INSERT INTO removed VALUES ($camera_checks.id, $camera_checks.missed_checks, $camera_checks.notes)';
CREATE TRIGGER on_delete AFTER DELETE ON camera_checks FOR EACH ROW EXECUTE FUNCTION keep_removed();

DELETE FROM camera_checks WHERE id = 9;

SELECT id, missed, notes FROM removed;
----
id | missed | notes  (read 1, compared 0)
9 | 5 | Inspect camera cable

# A function's refusal refuses the write that fired it, and nothing of the write is kept.
CREATE FUNCTION bad_note AS 'UPDATE camera_checks SET missed_checks = ''many'' WHERE id = $camera_checks.id';
CREATE TRIGGER bad_on_update AFTER UPDATE ON camera_checks FOR EACH ROW EXECUTE FUNCTION bad_note();

UPDATE camera_checks SET notes = 'seen' WHERE id = 8;
----
error: TriggerFunctionFailed

SELECT notes FROM camera_checks WHERE id = 8;
----
notes  (read 1, compared 0)
NULL

# A function is dropped once no trigger runs it.
DROP FUNCTION bad_note;
----
error: SchemaInvalid | schema invalid: function 'bad_note' is run by trigger 'bad_on_update'; drop the trigger first

DROP TRIGGER bad_on_update;
DROP FUNCTION bad_note;
DROP FUNCTION IF EXISTS bad_note;

DROP FUNCTION bad_note;
----
error: SchemaInvalid | schema invalid: function 'bad_note' does not exist

CREATE PROCEDURE tidy;
----
error: StoredProcNotSupported

# RAISE('text') stops a statement with its text, only when evaluation reaches it.
SELECT RAISE('can''t go on');
----
error: Raised | can't go on

SELECT COALESCE('ok', RAISE('stop')) AS kept;
----
kept  (read 0, compared 0)
ok

SELECT COALESCE(NULL, RAISE('stop'));
----
error: Raised | stop

SELECT COALESCE('ok', (SELECT RAISE('stop'))) AS kept;
----
kept  (read 0, compared 0)
ok

SELECT RAISE('no row') FROM sites;
----
?column?  (read 0, compared 0)

SELECT id FROM camera_checks WHERE id = 7 OR RAISE('reached');
----
error: Raised | reached

SELECT id FROM camera_checks WHERE id > 100 AND RAISE('unreached');
----
id  (read 2, compared 0)

SELECT id FROM camera_checks WHERE RAISE('first') AND id > 100;
----
error: Raised | first

SELECT RAISE('left') IN (SELECT RAISE('right'));
----
error: Raised | left

INSERT INTO sites (id, name) VALUES (1, RAISE('no site'));
----
error: Raised | no site

SELECT RAISE();
----
error: PlanError | plan error: RAISE requires exactly one argument

SELECT RAISE('a', 'b');
----
error: PlanError | plan error: RAISE requires exactly one argument

SELECT RAISE(name) FROM sites;
----
error: PlanError | plan error: RAISE requires a text literal

SELECT RAISE(EXISTS (SELECT 1));
----
error: SubqueryNotSupported

CREATE FUNCTION RaIsE AS 'SELECT 1';
----
error: SchemaInvalid | schema invalid: 'raise' is a function built into the engine

# A guard: a delete is refused while a visible row names it, and nothing of it is kept.
CREATE TABLE open_items (id INTEGER PRIMARY KEY, check_id INTEGER);
INSERT INTO open_items VALUES (1, 7);
CREATE FUNCTION guard_open AS 'SELECT RAISE(''camera check has an open item'') FROM open_items WHERE check_id = $camera_checks.id';
CREATE TRIGGER keep_open AFTER DELETE ON camera_checks FOR EACH ROW EXECUTE FUNCTION guard_open();

DELETE FROM camera_checks WHERE id = 7;
----
error: TriggerFunctionFailed | trigger keep_open ran function guard_open, whose statement was refused, so the write was refused: camera check has an open item

DELETE FROM camera_checks WHERE id = 8;

SELECT id FROM camera_checks ORDER BY id;
----
id  (read 1, compared 0)
7

# A stored function binds its subquery and graph column types each time it runs.
CREATE TABLE lookup_values (id UUID PRIMARY KEY, value INTEGER, seen BOOLEAN);
INSERT INTO lookup_values VALUES ('00000000-0000-0000-0000-000000000002', 5, FALSE);
CREATE TABLE edges (source_id UUID NOT NULL, target_id UUID NOT NULL, edge_type TEXT NOT NULL);
INSERT INTO edges VALUES ('00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002', 'LOOKUP');
CREATE FUNCTION mark_lookup AS 'UPDATE lookup_values SET seen = COALESCE((SELECT TRUE), 0) = TRUE
  WHERE value IN (SELECT graph_value FROM GRAPH_TABLE(
    edges MATCH (a)-[]->(n) COLUMNS (n.value AS graph_value)))
    AND value IN (SELECT value FROM lookup_values)';
CREATE TRIGGER mark_on_insert AFTER INSERT ON sites FOR EACH ROW EXECUTE FUNCTION mark_lookup();
INSERT INTO sites VALUES (1, 'first');
SELECT seen FROM lookup_values;
----
seen  (read 1, compared 0)
true

DROP TABLE lookup_values;
----
error: SchemaInvalid

DROP TRIGGER mark_on_insert ON sites;
DROP TABLE lookup_values;
CREATE TABLE lookup_values (id UUID PRIMARY KEY, value TEXT, seen BOOLEAN);
INSERT INTO lookup_values VALUES ('00000000-0000-0000-0000-000000000002', 'ready', FALSE);
CREATE TRIGGER mark_on_insert AFTER INSERT ON sites FOR EACH ROW EXECUTE FUNCTION mark_lookup();
INSERT INTO sites VALUES (2, 'second');
SELECT seen FROM lookup_values;
----
seen  (read 1, compared 0)
true

# Window names are built in regardless of case.
CREATE FUNCTION row_number AS 'SELECT 1';
----
error: SchemaInvalid | schema invalid: 'row_number' is a function built into the engine

CREATE FUNCTION RoW_NuMbEr AS 'SELECT 1';
----
error: SchemaInvalid | schema invalid: 'row_number' is a function built into the engine

# The firing row's declared column types are available through nested SELECTs too.
CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT, b BOOLEAN, u UUID, v VECTOR(2), other TEXT);
CREATE FUNCTION f AS 'SELECT 1 WHERE (SELECT $t.id) = 7';
CREATE FUNCTION nested_id AS 'SELECT 1 WHERE (SELECT (SELECT $t.id)) = 7';
CREATE FUNCTION wrong_text AS 'SELECT 1 WHERE $t.s = 7';
----
error: PlanError | plan error: cannot compare TEXT with INTEGER

CREATE FUNCTION wrong_bool AS 'SELECT 1 WHERE (SELECT $t.b) = 7';
----
error: PlanError | plan error: cannot compare BOOLEAN with INTEGER

CREATE FUNCTION wrong_limit AS 'SELECT 1 LIMIT $t.s';
----
error: PlanError | plan error: LIMIT $t.s needs a whole number that is not negative

# Each firing column stays distinct throughout the declaration check.
CREATE FUNCTION distinct_text AS 'SELECT DISTINCT $t.s ORDER BY $t.other';
----
error: PlanError | plan error: for SELECT DISTINCT, ORDER BY expressions must appear in the select list

CREATE FUNCTION wrong_cte AS 'WITH w AS (SELECT 1 AS x UNION ALL SELECT 1 WHERE $t.s = 7) SELECT x FROM w';
----
error: PlanError | plan error: cannot compare TEXT with INTEGER

CREATE FUNCTION wrong_join AS 'SELECT 1 FROM t JOIN sites ON $t.s = sites.id';
----
error: PlanError | plan error: cannot compare TEXT with INTEGER

CREATE FUNCTION wrong_graph AS 'SELECT 1 FROM GRAPH_TABLE(
  edges MATCH (a)-[]->(n) WHERE $t.s = depth COLUMNS (n.id AS node))';
----
error: PlanError | plan error: cannot compare TEXT with INTEGER

CREATE FUNCTION wrong_delete AS 'DELETE FROM sites WHERE id IN (SELECT 1 WHERE $t.s = 7)';
----
error: PlanError | plan error: cannot compare TEXT with INTEGER

CREATE FUNCTION wrong_update AS 'UPDATE t SET b = ($t.s = 7)';
----
error: PlanError | plan error: cannot compare TEXT with INTEGER

CREATE FUNCTION wrong_conflict AS 'INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET b = ($t.s = 7)';
----
error: PlanError | plan error: cannot compare TEXT with INTEGER

# The vector's length is known, while text to be read as a UUID is checked on firing.
CREATE FUNCTION nearest AS 'SELECT id FROM t ORDER BY v <=> $t.v LIMIT 1';
CREATE FUNCTION check_uuid AS 'SELECT 1 WHERE $t.u = $t.s';
CREATE TRIGGER check_uuid_on_insert AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION check_uuid();
INSERT INTO t (id, u, s) VALUES (7, '00000000-0000-0000-0000-000000000007', '00000000-0000-0000-0000-000000000007');
INSERT INTO t (id, u, s) VALUES (8, '00000000-0000-0000-0000-000000000008', 'bad');
----
error: TriggerFunctionFailed
