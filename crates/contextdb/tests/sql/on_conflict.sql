# INSERT ... ON CONFLICT (columns) DO UPDATE SET ...: a row whose key or unique values are free
# is inserted as written; a row that meets one already there changes that row by the SET list
# and inserts nothing. Either way the statement counts the row once.

CREATE TABLE items (
  id INTEGER PRIMARY KEY,
  code TEXT UNIQUE,
  name TEXT NOT NULL,
  qty INTEGER,
  shelf TEXT,
  slot INTEGER,
  UNIQUE (shelf, slot)
);

# A free key: the row goes in as written and the SET list is not used.
INSERT INTO items (id, code, name, qty, shelf, slot) VALUES (1, 'k1', 'bolt', 5, 'a', 1)
ON CONFLICT (id) DO UPDATE SET name = 'changed';
----
rows affected: 1  (read 0, compared 0)

SELECT id, code, name, qty, shelf, slot FROM items ORDER BY id;
----
id | code | name | qty | shelf | slot  (read 1, compared 0)
1 | k1 | bolt | 5 | a | 1

# A taken key: only the columns of the SET list change, and nothing else of the new row is kept.
INSERT INTO items (id, code, name, qty, shelf, slot) VALUES (1, 'k9', 'nut', 99, 'z', 9)
ON CONFLICT (id) DO UPDATE SET name = 'bolt m4';
----
rows affected: 1  (read 1, compared 0)

SELECT id, code, name, qty, shelf, slot FROM items ORDER BY id;
----
id | code | name | qty | shelf | slot  (read 1, compared 0)
1 | k1 | bolt m4 | 5 | a | 1

# A column in the SET list reads the row that is there.
INSERT INTO items (id, code, name, qty) VALUES (1, 'k1', 'bolt', 0)
ON CONFLICT (id) DO UPDATE SET qty = qty + 10, name = 'bolt m5';
----
rows affected: 1  (read 1, compared 0)

SELECT id, name, qty FROM items ORDER BY id;
----
id | name | qty  (read 1, compared 0)
1 | bolt m5 | 15

# By a UNIQUE column: the row with that code is changed, whatever key the new row carried.
INSERT INTO items (id, code, name, qty) VALUES (2, 'k1', 'other', 0)
ON CONFLICT (code) DO UPDATE SET qty = 20;
----
rows affected: 1  (read 1, compared 0)

# By a UNIQUE rule of two columns.
INSERT INTO items (id, code, name, qty, shelf, slot) VALUES (3, 'k3', 'washer', 0, 'a', 1)
ON CONFLICT (shelf, slot) DO UPDATE SET qty = 30;
----
rows affected: 1  (read 1, compared 0)

SELECT id, code, name, qty, shelf, slot FROM items ORDER BY id;
----
id | code | name | qty | shelf | slot  (read 1, compared 0)
1 | k1 | bolt m5 | 30 | a | 1

# Several rows in one statement: each is inserted or changes the row it meets.
INSERT INTO items (id, code, name, qty, shelf, slot)
VALUES (2, 'k2', 'nut', 1, 'a', 2), (1, 'k7', 'gone', 7, 'b', 7), (3, 'k3', 'washer', 3, 'b', 1)
ON CONFLICT (id) DO UPDATE SET qty = 0;
----
rows affected: 3  (read 1, compared 0)

SELECT id, code, name, qty, shelf, slot FROM items ORDER BY id;
----
id | code | name | qty | shelf | slot  (read 3, compared 0)
1 | k1 | bolt m5 | 0 | a | 1
2 | k2 | nut | 1 | a | 2
3 | k3 | washer | 3 | b | 1

# The clause answers a meeting on the columns it names. A row that is free there and meets
# another rule is refused as any insert is.
INSERT INTO items (id, code, name) VALUES (4, 'k2', 'pin')
ON CONFLICT (id) DO UPDATE SET name = 'pin';
----
error: UniqueViolation

# The change it makes is held to the table's rules as an UPDATE is: NOT NULL, and the other
# UNIQUE rules.
INSERT INTO items (id, code, name) VALUES (2, 'k2', 'nut')
ON CONFLICT (id) DO UPDATE SET name = NULL;
----
error: ColumnNotNullable

INSERT INTO items (id, code, name) VALUES (2, 'k2', 'nut')
ON CONFLICT (id) DO UPDATE SET code = 'k3';
----
error: UniqueViolation

SELECT id, code, name, qty, shelf, slot FROM items ORDER BY id;
----
id | code | name | qty | shelf | slot  (read 3, compared 0)
1 | k1 | bolt m5 | 0 | a | 1
2 | k2 | nut | 1 | a | 2
3 | k3 | washer | 3 | b | 1

# A NULL in a UNIQUE column meets nothing, so the row is inserted each time.
INSERT INTO items (id, code, name) VALUES (5, NULL, 'loose')
ON CONFLICT (code) DO UPDATE SET name = 'met';
INSERT INTO items (id, code, name) VALUES (6, NULL, 'loose')
ON CONFLICT (code) DO UPDATE SET name = 'met';
SELECT id, name FROM items WHERE id >= 5 ORDER BY id;
----
id | name  (read 2, compared 0)
5 | loose
6 | loose

# A key of two columns.
CREATE TABLE windows (
  machine TEXT NOT NULL,
  slot INTEGER NOT NULL,
  value INTEGER NOT NULL,
  PRIMARY KEY (machine, slot)
);
INSERT INTO windows (machine, slot, value) VALUES ('m1', 1, 10), ('m1', 2, 20);
INSERT INTO windows (machine, slot, value) VALUES ('m1', 2, 99), ('m2', 2, 22)
ON CONFLICT (machine, slot) DO UPDATE SET value = value + 1;
----
rows affected: 2  (read 1, compared 0)

SELECT machine, slot, value FROM windows ORDER BY machine, slot;
----
machine | slot | value  (read 3, compared 0)
m1 | 1 | 10
m1 | 2 | 21
m2 | 2 | 22

# Without the clause, a taken key is refused.
INSERT INTO windows (machine, slot, value) VALUES ('m1', 2, 99);
----
error: UniqueViolation

# A column named twice in the SET list is refused as well.
INSERT INTO items (id, code, name, qty) VALUES (1, 'k1', 'bolt', 0)
ON CONFLICT (id) DO UPDATE SET qty = 1, qty = 2;
----
error: ColumnWrittenTwice

# The columns must be the key or a whole UNIQUE rule: an index is not a rule, a part of a rule
# is not the rule, and neither is a rule with a column more. The refusal comes when the
# statement is planned, though the row to insert meets nothing.
CREATE TABLE stock (id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT NOT NULL, shelf TEXT, slot INTEGER, v VECTOR(2), UNIQUE (shelf, slot));
CREATE INDEX stock_name ON stock (name);
INSERT INTO stock (id, code, name, shelf, slot) VALUES (1, 'k1', 'bolt', 'a', 1);
INSERT INTO stock (id, code, name, shelf, slot) VALUES (2, 'k2', 'nut', 'b', 2) ON CONFLICT (name) DO UPDATE SET name = 'changed';
----
error: ConflictTargetNotUnique | ON CONFLICT (name) names neither the primary key nor a UNIQUE rule of stock

INSERT INTO stock (id, code, name) VALUES (2, 'k2', 'nut') ON CONFLICT (name) DO NOTHING;
----
error: ConflictTargetNotUnique | ON CONFLICT (name) names neither the primary key nor a UNIQUE rule of stock

INSERT INTO stock (id, code, name) VALUES (2, 'k2', 'nut') ON CONFLICT DO UPDATE SET name = 'changed';
----
error: UnexpectedWord

INSERT INTO stock (id, code, name, shelf, slot) VALUES (2, 'k2', 'nut', 'b', 2) ON CONFLICT (shelf) DO UPDATE SET name = 'changed';
----
error: ConflictTargetNotUnique

INSERT INTO stock (id, code, name, shelf, slot) VALUES (2, 'k2', 'nut', 'b', 2) ON CONFLICT (slot) DO UPDATE SET name = 'changed';
----
error: ConflictTargetNotUnique

INSERT INTO stock (id, code, name, shelf, slot) VALUES (2, 'k2', 'nut', 'b', 2) ON CONFLICT (id, name) DO UPDATE SET name = 'changed';
----
error: ConflictTargetNotUnique

INSERT INTO stock (id, code, name, shelf, slot) VALUES (2, 'k2', 'nut', 'b', 2) ON CONFLICT (shelf, slot, name) DO UPDATE SET name = 'changed';
----
error: ConflictTargetNotUnique

SELECT id, name FROM stock ORDER BY id;
----
id | name  (read 1, compared 0)
1 | bolt

# The key and each UNIQUE rule are accepted.
INSERT INTO stock (id, code, name, shelf, slot) VALUES (2, 'k2', 'nut', 'b', 2) ON CONFLICT (id) DO UPDATE SET name = 'changed';
----
rows affected: 1  (read 0, compared 0)

INSERT INTO stock (id, code, name, shelf, slot) VALUES (3, 'k3', 'nut', 'b', 3) ON CONFLICT (code) DO UPDATE SET name = 'changed';
----
rows affected: 1  (read 0, compared 0)

INSERT INTO stock (id, code, name, shelf, slot) VALUES (4, 'k4', 'nut', 'b', 4) ON CONFLICT (shelf, slot) DO UPDATE SET name = 'changed';
----
rows affected: 1  (read 0, compared 0)

SELECT COUNT(*) AS n FROM stock WHERE name = 'changed';
----
n  (read 0, compared 0)
0

SELECT COUNT(*) AS n FROM stock;
----
n  (read 0, compared 0)
4

# Any key can cause a skip, including one stored earlier in the same statement.
INSERT INTO items (id, code, name, shelf, slot)
VALUES (1, 'new', 'key', 'x', 1), (7, 'k2', 'code', 'x', 2), (7, 'new', 'shelf', 'a', 1),
       (7, 'k7', 'first', 'x', 3), (7, 'new', 'same key', 'x', 4), (8, 'k7', 'same code', 'x', 5),
       (8, NULL, 'second null', 'x', 6)
ON CONFLICT DO NOTHING;
----
rows affected: 2  (read 0, compared 0)

# A matching target skips even when a different row already owns another proposed key.
INSERT INTO items (id, code, name) VALUES (1, 'k2', 'both') ON CONFLICT (id) DO NOTHING;
----
rows affected: 0  (read 0, compared 0)

# A free target leaves other constraints in force and a refusal rolls back the whole statement.
INSERT INTO items (id, code, name) VALUES (9, 'k9', 'free'), (10, 'k2', 'taken')
ON CONFLICT (id) DO NOTHING;
----
error: UniqueViolation

INSERT INTO items (id, code, name) VALUES (9, 'k1', 'taken') ON CONFLICT (code) DO NOTHING;
----
rows affected: 0  (read 0, compared 0)

INSERT INTO items (id, code, name) VALUES (1, 'free', 'key taken') ON CONFLICT (code) DO NOTHING;
----
error: UniqueViolation

INSERT INTO items (id, code, name) VALUES (1, 'k2', 'both') ON CONFLICT (code) DO NOTHING;
----
rows affected: 0  (read 0, compared 0)

INSERT INTO items (id, code, name, shelf, slot) VALUES (9, 'k9', 'taken', 'a', 1)
ON CONFLICT (slot, shelf) DO NOTHING;
----
rows affected: 0  (read 0, compared 0)

SELECT id, code, name FROM items WHERE id >= 5 ORDER BY id;
----
id | code | name  (read 4, compared 0)
5 | NULL | loose
6 | NULL | loose
7 | k7 | first
8 | NULL | second null

INSERT INTO windows VALUES ('m1', 2, 99) ON CONFLICT (slot, machine) DO NOTHING;
----
rows affected: 0  (read 0, compared 0)

INSERT INTO windows VALUES ('m1', 2, 99) ON CONFLICT DO NOTHING;
----
rows affected: 0  (read 0, compared 0)

INSERT INTO windows VALUES ('m1', 2, 99), ('m2', 1, 11), ('m2', 1, 99)
ON CONFLICT (slot, machine) DO NOTHING;
----
rows affected: 1  (read 0, compared 0)

SELECT machine, slot, value FROM windows ORDER BY machine, slot;
----
machine | slot | value  (read 4, compared 0)
m1 | 1 | 10
m1 | 2 | 21
m2 | 1 | 11
m2 | 2 | 22

# Proposed values still have to meet the column rules.
INSERT INTO items (id, code, name) VALUES (1, 'k1', NULL) ON CONFLICT DO NOTHING;
----
error: ColumnNotNullable

INSERT INTO items (id, code, name, qty) VALUES (1, 'k1', 'bolt', 'many') ON CONFLICT (id) DO NOTHING;
----
error: ColumnTypeMismatch

CREATE TABLE receipts (id INTEGER PRIMARY KEY, name TEXT) IMMUTABLE;
INSERT INTO receipts VALUES (1, 'original');
INSERT INTO receipts VALUES (1, 'replacement'), (2, 'new') ON CONFLICT DO NOTHING;
----
rows affected: 1  (read 0, compared 0)

SELECT id, name FROM receipts ORDER BY id;
----
id | name  (read 2, compared 0)
1 | original
2 | new

# Only the insert and update that change stock are recorded by the triggers and routes.
CREATE TABLE stock_audit (operation TEXT, id INTEGER, name TEXT);
CREATE FUNCTION stock_inserted AS 'INSERT INTO stock_audit VALUES (''insert'', $stock.id, $stock.name)';
CREATE FUNCTION stock_updated AS 'INSERT INTO stock_audit VALUES (''update'', $stock.id, $stock.name)';
CREATE TRIGGER stock_after_insert AFTER INSERT ON stock FOR EACH ROW EXECUTE FUNCTION stock_inserted();
CREATE TRIGGER stock_after_update AFTER UPDATE ON stock FOR EACH ROW EXECUTE FUNCTION stock_updated();
CREATE EVENT TYPE stock_insert WHEN INSERT ON stock INCLUDE (id, name);
CREATE EVENT TYPE stock_update WHEN UPDATE ON stock INCLUDE (id, name);
CREATE SINK stock_sink TYPE callback;
CREATE ROUTE stock_insert_route EVENT stock_insert TO stock_sink;
CREATE ROUTE stock_update_route EVENT stock_update TO stock_sink;

INSERT INTO stock (id, code, name, v) VALUES (5, 'k5', 'added', [1.0, 0.0]) ON CONFLICT DO NOTHING;
INSERT INTO stock (id, code, name) VALUES (5, 'k5', 'edited') ON CONFLICT (id) DO UPDATE SET name = 'edited';
INSERT INTO stock (id, code, name, v) VALUES (5, 'unused', 'skipped', [0.0, 1.0]) ON CONFLICT DO NOTHING;
INSERT INTO stock (id, code, name, v) VALUES (6, 'k5', 'skipped', [-1.0, 0.0]) ON CONFLICT (code) DO NOTHING;

SELECT operation, id, name FROM stock_audit ORDER BY operation;
----
operation | id | name  (read 2, compared 0)
insert | 5 | added
update | 5 | edited

SELECT id, code, name, v FROM stock WHERE id >= 5 ORDER BY id;
----
id | code | name | v  (read 1, compared 0)
5 | k5 | edited | [1.0, 0.0]

SHOW EVENTS WHERE subject = 'stock' AND type IN ('row.insert', 'row.update');
----
commit | index | at | type | subject | principal | caused_by | cascade_depth | body  (read 52, compared 0)
* | 0 | * | row.update | stock | host | NULL | 0 | {"omitted_columns":["v"],"row":{"code":"k5","id":5,"name":"edited","shelf":null,"slot":null}}
* | 0 | * | row.insert | stock | host | NULL | 0 | {"omitted_columns":["v"],"row":{"code":"k5","id":5,"name":"added","shelf":null,"slot":null}}

# The change never gives the row it meets another key, whichever rule they met by. Setting the
# value it has goes through.
INSERT INTO items (id, code, name) VALUES (2, 'k2', 'nut')
ON CONFLICT (id) DO UPDATE SET id = 9, name = 'moved';
----
error: ImmutablePrimaryKey | the primary key of a row cannot be changed: items.id of the row (2) would become 9; leave the key out of the SET: the row that is there keeps the one it has; keep a value that changes in a column of its own

INSERT INTO items (id, code, name) VALUES (9, 'k2', 'nut')
ON CONFLICT (code) DO UPDATE SET id = 9, name = 'moved';
----
error: ImmutablePrimaryKey | the primary key of a row cannot be changed: items.id of the row (2) would become 9; leave the key out of the SET: the row that is there keeps the one it has; keep a value that changes in a column of its own

INSERT INTO items (id, code, name) VALUES (9, 'k2', 'nut')
ON CONFLICT (code) DO UPDATE SET id = 2;
----
rows affected: 1  (read 1, compared 0)

SELECT id, code, name FROM items WHERE id <= 3 ORDER BY id;
----
id | code | name  (read 3, compared 0)
1 | k1 | bolt m5
2 | k2 | nut
3 | k3 | washer
