# TRIGGER, EVENT TYPE, SINK, ROUTE and SCHEDULE, each a schema record kept with the tables. A name
# declared again otherwise is refused, so a second definition that succeeds shows the first gone.

CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);
CREATE TABLE tags (id INTEGER PRIMARY KEY, label TEXT);

# A trigger names its table and change; INCLUDING SYNC is kept for the rows sync applies.
CREATE TRIGGER on_note ON notes WHEN INSERT;
CREATE TRIGGER on_note_edit ON notes WHEN UPDATE INCLUDING SYNC;

# An event type names a change of a table. A sink is a callback, or a SQL function run on the row.
# A route sends an event type to a sink, for every row or the rows whose column holds a value.
CREATE EVENT TYPE note_added WHEN INSERT ON notes;
CREATE EVENT TYPE note_removed WHEN DELETE ON notes;
CREATE SINK audit TYPE callback;
CREATE FUNCTION tag_note AS 'INSERT INTO tags (id, label) VALUES ($notes.id, $notes.body)';
CREATE SINK hook FUNCTION tag_note;
CREATE ROUTE added_to_audit EVENT note_added TO audit;
CREATE ROUTE added_to_hook EVENT note_added TO hook WHERE body IN ('urgent', 'late');

# A schedule names its interval, its callback, and what is done with ticks missed while closed.
CREATE SCHEDULE hourly EVERY '1 hour' EXECUTE CALLBACK tidy;
CREATE SCHEDULE often EVERY '30 seconds' EXECUTE CALLBACK sweep MISSED_TICK_POLICY 'catch-up' WITHIN 120 SECONDS;
CREATE SCHEDULE strict EVERY '5 minutes' EXECUTE CALLBACK check MISSED_TICK_POLICY 'fail-and-audit';
# A schedule declared again under its name replaces the first, with no drop before it.
CREATE SCHEDULE often EVERY '1 minute' EXECUTE CALLBACK sweep;

# Names fold as a table's do: unquoted is lower-cased, quoted is as written.
CREATE ROUTE folded EVENT NOTE_ADDED TO Audit;
CREATE ROUTE quoted EVENT "Note_Added" TO audit;
----
error: DeclarationNotFound

# Another definition under a declared name is refused, and the first stays.
CREATE TRIGGER on_note ON tags WHEN INSERT;
----
error: DeclarationExists

CREATE EVENT TYPE note_added WHEN UPDATE ON notes;
----
error: DeclarationExists

CREATE SINK hook TYPE callback;
----
error: DeclarationExists

CREATE ROUTE added_to_audit EVENT note_removed TO audit;
----
error: DeclarationExists

# What a declaration names must be declared.
CREATE TRIGGER on_nothing ON nope WHEN INSERT;
----
error: TableNotFound

CREATE EVENT TYPE nothing_added WHEN INSERT ON nope;
----
error: TableNotFound

CREATE ROUTE to_nowhere EVENT note_added TO nowhere;
----
error: DeclarationNotFound

CREATE ROUTE from_nothing EVENT nothing_added TO audit;
----
error: DeclarationNotFound

CREATE ROUTE bad_column EVENT note_added TO audit WHERE missing IN ('urgent');
----
error: ColumnNotFound

# A trigger fires on an insert, an update or a delete.
CREATE TRIGGER on_delete ON notes WHEN DELETE;
CREATE TRIGGER on_delete_sync ON tags WHEN DELETE INCLUDING SYNC;

# An interval is a positive whole number of milliseconds, seconds, minutes or hours, and the
# policy for missed ticks is skip, catch-up or fail-and-audit.
CREATE SCHEDULE fortnightly EVERY '1 fortnight' EXECUTE CALLBACK tidy;
----
error: InvalidValue

CREATE SCHEDULE never EVERY '0 seconds' EXECUTE CALLBACK tidy;
----
error: InvalidValue

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'sometimes';
----
error: InvalidValue | invalid value for MISSED_TICK_POLICY: 'sometimes'; give 'skip' or 'catch-up' ALL or 'catch-up' LAST n or 'catch-up' WITHIN n SECONDS or 'catch-up' LAST n WITHIN n SECONDS or 'fail-and-audit'

# Catch-up needs an explicit range.
CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'catch-up';
----
error: InvalidValue | invalid value for MISSED_TICK_POLICY: 'catch-up'; give 'catch-up' ALL or 'catch-up' LAST n or 'catch-up' WITHIN n SECONDS or 'catch-up' LAST n WITHIN n SECONDS

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'catch-up' LAST 0;
----
error: InvalidValue | invalid value for LAST: '0'; give a whole number from 1 to 4294967295

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'catch-up' LAST 4294967296;
----
error: InvalidValue | invalid value for LAST: '4294967296'; give a whole number from 1 to 4294967295

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'catch-up' WITHIN 0 SECONDS;
----
error: InvalidValue | invalid value for WITHIN: '0'; give a whole number from 1 to 4294967295

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'catch-up' WITHIN 4294967296 SECONDS;
----
error: InvalidValue | invalid value for WITHIN: '4294967296'; give a whole number from 1 to 4294967295

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'skip' ALL;
----
error: UnexpectedWord | syntax error at line 1, column 90, at or near 'ALL'; usage: CREATE SCHEDULE name EVERY n SECONDS | 'duration' [EXECUTE CALLBACK callback  [MISSED_TICK_POLICY 'skip' | 'catch-up' ALL | 'catch-up' LAST n | 'catch-up' WITHIN n SECONDS   | 'catch-up' LAST n WITHIN n SECONDS | 'fail-and-audit'] [SUSPEND_AFTER_FAILURES n]]

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'skip' LAST 1;
----
error: UnexpectedWord | syntax error at line 1, column 90, at or near 'LAST'; usage: CREATE SCHEDULE name EVERY n SECONDS | 'duration' [EXECUTE CALLBACK callback  [MISSED_TICK_POLICY 'skip' | 'catch-up' ALL | 'catch-up' LAST n | 'catch-up' WITHIN n SECONDS   | 'catch-up' LAST n WITHIN n SECONDS | 'fail-and-audit'] [SUSPEND_AFTER_FAILURES n]]

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'skip' WITHIN 1 SECONDS;
----
error: UnexpectedWord | syntax error at line 1, column 90, at or near 'WITHIN'; usage: CREATE SCHEDULE name EVERY n SECONDS | 'duration' [EXECUTE CALLBACK callback  [MISSED_TICK_POLICY 'skip' | 'catch-up' ALL | 'catch-up' LAST n | 'catch-up' WITHIN n SECONDS   | 'catch-up' LAST n WITHIN n SECONDS | 'fail-and-audit'] [SUSPEND_AFTER_FAILURES n]]

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'fail-and-audit' ALL;
----
error: UnexpectedWord | syntax error at line 1, column 100, at or near 'ALL'; usage: CREATE SCHEDULE name EVERY n SECONDS | 'duration' [EXECUTE CALLBACK callback  [MISSED_TICK_POLICY 'skip' | 'catch-up' ALL | 'catch-up' LAST n | 'catch-up' WITHIN n SECONDS   | 'catch-up' LAST n WITHIN n SECONDS | 'fail-and-audit'] [SUSPEND_AFTER_FAILURES n]]

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'fail-and-audit' LAST 1;
----
error: UnexpectedWord | syntax error at line 1, column 100, at or near 'LAST'; usage: CREATE SCHEDULE name EVERY n SECONDS | 'duration' [EXECUTE CALLBACK callback  [MISSED_TICK_POLICY 'skip' | 'catch-up' ALL | 'catch-up' LAST n | 'catch-up' WITHIN n SECONDS   | 'catch-up' LAST n WITHIN n SECONDS | 'fail-and-audit'] [SUSPEND_AFTER_FAILURES n]]

CREATE SCHEDULE sometimes EVERY '1 hour' EXECUTE CALLBACK tidy MISSED_TICK_POLICY 'fail-and-audit' WITHIN 1 SECONDS;
----
error: UnexpectedWord | syntax error at line 1, column 100, at or near 'WITHIN'; usage: CREATE SCHEDULE name EVERY n SECONDS | 'duration' [EXECUTE CALLBACK callback  [MISSED_TICK_POLICY 'skip' | 'catch-up' ALL | 'catch-up' LAST n | 'catch-up' WITHIN n SECONDS   | 'catch-up' LAST n WITHIN n SECONDS | 'fail-and-audit'] [SUSPEND_AFTER_FAILURES n]]

# A trigger, a route and a schedule are dropped by name; the trigger's and route's names take
# another definition. An event type also goes with its table; a sink stays until it is dropped.
ALTER TABLE notes DROP COLUMN body CASCADE;
----
error: ColumnInRoute

# Renaming a column read by a function sink's INSERT route or by a SQL trigger is refused.
ALTER TABLE notes RENAME COLUMN body TO content;
----
error: RouteColumnNotFound

DROP ROUTE added_to_hook;
CREATE TRIGGER tag_on_insert AFTER INSERT ON notes FOR EACH ROW EXECUTE FUNCTION tag_note();
ALTER TABLE notes DROP COLUMN body CASCADE;
----
error: TriggerFunctionColumn

ALTER TABLE notes RENAME COLUMN body TO content;
----
error: TriggerFunctionColumn

DROP TRIGGER tag_on_insert ON notes;
CREATE ROUTE filtered_audit EVENT note_added TO audit WHERE body IN ('urgent', 'late');
ALTER TABLE notes RENAME COLUMN body TO content;
ALTER TABLE notes DROP COLUMN content;
----
error: ColumnInRoute

ALTER TABLE notes RENAME COLUMN content TO body;
DROP ROUTE filtered_audit;
DROP TRIGGER on_note;
DROP SCHEDULE hourly;
CREATE TRIGGER on_note ON tags WHEN INSERT;
CREATE ROUTE added_to_hook EVENT note_removed TO hook;

# As in Postgres, a name that is not declared is refused unless IF EXISTS is written, a trigger
# is dropped ON its own table only, and a trigger declared again exactly is refused too.
DROP SCHEDULE hourly;
----
error: DeclarationNotFound

DROP ROUTE nowhere;
----
error: DeclarationNotFound

DROP TRIGGER nothing;
----
error: DeclarationNotFound

DROP TRIGGER on_note ON notes;
----
error: DeclarationNotFoundOnTable

DROP SCHEDULE IF EXISTS hourly;
DROP ROUTE IF EXISTS nowhere;
DROP TRIGGER IF EXISTS nothing;
DROP TRIGGER IF EXISTS on_note ON notes;
CREATE TRIGGER on_note ON tags WHEN INSERT;
----
error: DeclarationExists

DROP TRIGGER on_note ON tags;
CREATE TRIGGER on_note ON tags WHEN INSERT;

# A changed column leaves the table's declarations in place.
ALTER TABLE notes ADD COLUMN extra TEXT;
CREATE TRIGGER on_note_edit ON notes WHEN INSERT;
----
error: DeclarationExists

# Dropping a table drops its triggers and event types, and the routes from those event types;
# another table's trigger and the sinks stay.
DROP TABLE notes;
CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);
CREATE TRIGGER on_note_edit ON notes WHEN INSERT;
CREATE EVENT TYPE note_added WHEN UPDATE ON notes;
CREATE EVENT TYPE note_removed WHEN UPDATE ON notes;
CREATE ROUTE added_to_audit EVENT note_added TO hook;
CREATE ROUTE added_to_hook EVENT note_removed TO audit;
CREATE TRIGGER on_note ON notes WHEN INSERT;
----
error: DeclarationExists

CREATE SINK hook TYPE callback;
----
error: DeclarationExists

# A sink a route sends to, or an event type a route sends, is refused by name until the route is
# dropped, and a sink's function until the sink is. IF EXISTS makes a name not declared a no-op;
# names fold as everywhere else, and a dropped name takes another definition.
DROP SINK hook;
----
error: DeclarationStillUsed | sink 'hook' is used by route 'added_to_audit', so it was not dropped; drop route 'added_to_audit' first

DROP EVENT TYPE note_added;
----
error: DeclarationStillUsed | event type 'note_added' is used by route 'added_to_audit', so it was not dropped; drop route 'added_to_audit' first

DROP FUNCTION tag_note;
----
error: DeclarationStillUsed | function 'tag_note' is used by sink 'hook', so it was not dropped; drop sink 'hook' first

DROP ROUTE added_to_audit;
DROP SINK HOOK;
DROP EVENT TYPE "note_added";
DROP FUNCTION tag_note;
DROP SINK hook;
----
error: DeclarationNotFound | sink 'hook' does not exist

DROP EVENT TYPE note_added;
----
error: DeclarationNotFound | event type 'note_added' does not exist

DROP SINK IF EXISTS hook;
DROP EVENT TYPE IF EXISTS note_added;
CREATE SINK hook TYPE callback;
CREATE EVENT TYPE note_added WHEN INSERT ON notes;
CREATE ROUTE added_to_audit EVENT note_added TO hook;

# The log leaves large text, vectors and excluded columns in the row.
SET EVENT_RETENTION_SIZE UNLIMITED;
SET EVENT_RETENTION_AGE '2 days';
SHOW EVENT_RETENTION_AGE;
----
milliseconds  (read 0, compared 0)
172800000

SET EVENT_RETENTION_AGE UNLIMITED;
SET CASCADE_DEPTH_LIMIT 2;
SET EVENT_INLINE_LIMIT 8;
ALTER TABLE notes ADD COLUMN token TEXT NOT IN EVENTS;
ALTER TABLE notes ADD COLUMN embedding VECTOR(2);
CREATE EVENT TYPE with_token WHEN INSERT ON notes INCLUDE (token);
----
error: IncludeNotInEvents

CREATE EVENT TYPE forgotten WHEN PURGE ON notes;
CREATE ROUTE filtered_purge EVENT forgotten TO hook WHERE body IN ('test');
----
error: RouteFiltersPurge

CREATE ROUTE purge_notice EVENT forgotten TO hook;
CREATE SINK invalid_policy OVERFLOW_POLICY 'refuse-writes';
----
error: SinkNeedsWaitingBytes

CREATE SINK invalid_attempts SUSPEND_AFTER_FAILURES 0;
----
error: NumberOutOfRange

CREATE OR REPLACE SINK hook MAX_WAITING_BYTES 1 SUSPEND_AFTER_FAILURES 3;
# A text past EVENT_INLINE_LIMIT, a NOT IN EVENTS column and a vector are named as omitted;
# under the default limit of 1,024 bytes a short text stays in the event.
INSERT INTO notes VALUES (1, 'a long body', 'a token', [1.0, 2.0]);
SET EVENT_INLINE_LIMIT 1024;
INSERT INTO notes VALUES (3, 'ok', NULL, NULL);
SHOW EVENTS WHERE type = 'row.insert' LIMIT 2;
----
commit | index | at | type | subject | principal | caused_by | cascade_depth | body  (read 6, compared 0)
* | 0 | * | row.insert | notes | host | NULL | 0 | {"omitted_columns":["token","embedding"],"row":{"body":"ok","id":3}}
* | 0 | * | row.insert | notes | host | NULL | 0 | {"omitted_columns":["body","token","embedding"],"row":{"id":1}}

SHOW SINKS;
----
name | type | connected | next_event | waiting | last_delivered_at | attempts | last_failure | missed_before | blocked_on_event | waiting_bytes | max_waiting_bytes | suspend_after_failures | overflow_policy | missed_deliveries | state | failures_in_a_row | skipped | last_skip_reason  (read 0, compared 0)
audit | callback | false | NULL | 0 | NULL | 0 | NULL | NULL | NULL | 0 | NULL | NULL | drop-oldest | 0 | waiting_for_code | 0 | 0 | NULL
hook | callback | false | * | 0 | NULL | 0 | NULL | * | NULL | 0 | 1 | 3 | drop-oldest | 2 | waiting_for_code | 0 | 0 | NULL

CREATE OR REPLACE SINK hook MAX_WAITING_BYTES 1 OVERFLOW_POLICY 'refuse-writes';
INSERT INTO notes VALUES (2, 'short', NULL, NULL);
----
error: SinkBacklogFull

ALTER SINK hook SKIP EVENT '1.0' ROUTE added_to_audit;
----
error: SinkNotAtEvent

# PURGE still commits, the purge event carries the key alone, and the purged row's insert
# event is gone while another row's stays. Crossing the erased event still counts as a read.
PURGE FROM notes WHERE id = 1;
SHOW EVENTS WHERE type = 'row.purge' LIMIT 1;
----
commit | index | at | type | subject | principal | caused_by | cascade_depth | body  (read 2, compared 0)
* | 0 | * | row.purge | notes | host | NULL | 0 | {"key":{"id":1}}

SHOW EVENTS WHERE type = 'row.insert';
----
commit | index | at | type | subject | principal | caused_by | cascade_depth | body  (read 122, compared 0)
* | 0 | * | row.insert | notes | host | NULL | 0 | {"omitted_columns":["token","embedding"],"row":{"body":"ok","id":3}}

SHOW STORE_ID;
----
store_id  (read 0, compared 0)
*

REGENERATE STORE_ID;

CREATE FUNCTION note_body AS 'SELECT $notes.body';
CREATE SINK read_note FUNCTION note_body;
CREATE ROUTE read_key EVENT forgotten TO read_note;
----
error: RouteColumnNotInKey | route 'read_key' cannot run function 'note_body' on PURGE: column 'notes.body' is outside the primary key

CREATE FUNCTION note_key AS 'SELECT $notes.id';
CREATE OR REPLACE SINK read_note FUNCTION note_key;
CREATE ROUTE read_key EVENT forgotten TO read_note;
CREATE OR REPLACE FUNCTION note_key AS 'SELECT $notes.body';
----
error: RouteColumnNotInKey | route 'read_key' cannot run function 'note_key' on PURGE: column 'notes.body' is outside the primary key

CREATE OR REPLACE SINK read_note FUNCTION note_body;
----
error: RouteColumnNotInKey | route 'read_key' cannot run function 'note_body' on PURGE: column 'notes.body' is outside the primary key

# A route's WHERE compares a column with a value of its type, and the column may be used in events.
CREATE TABLE route_filters (id INTEGER PRIMARY KEY, flag BOOLEAN, public_label TEXT, secret_label TEXT NOT IN EVENTS);
CREATE EVENT TYPE route_filter_insert WHEN INSERT ON route_filters;
CREATE ROUTE filter_integer EVENT route_filter_insert TO audit WHERE id IN ('1');
----
error: NotComparable | cannot compare INTEGER with TEXT

CREATE ROUTE filter_boolean EVENT route_filter_insert TO audit WHERE flag IN ('true');
----
error: NotComparable | cannot compare BOOLEAN with TEXT

CREATE ROUTE filter_secret EVENT route_filter_insert TO audit WHERE secret_label IN ('private');
----
error: RouteFilterNotInEvents

CREATE ROUTE filter_public EVENT route_filter_insert TO audit WHERE public_label IN ('public');
ALTER TABLE route_filters ADD COLUMN added_secret TEXT NOT IN EVENTS;
CREATE ROUTE filter_added_secret EVENT route_filter_insert TO audit WHERE added_secret IN ('private');
----
error: RouteFilterNotInEvents

ALTER TABLE route_filters RENAME COLUMN secret_label TO renamed_secret;
CREATE ROUTE filter_renamed_secret EVENT route_filter_insert TO audit WHERE renamed_secret IN ('private');
----
error: RouteFilterNotInEvents

ALTER TABLE route_filters RENAME COLUMN public_label TO renamed_public;
ALTER TABLE route_filters DROP COLUMN renamed_public;
----
error: ColumnInRoute

DROP ROUTE filter_public;
ALTER TABLE route_filters DROP COLUMN renamed_public;

# An attached trigger protects the tables and columns in its SQL statement.
CREATE TABLE dependency_source (id INTEGER PRIMARY KEY);
CREATE TABLE trigger_target (id INTEGER PRIMARY KEY, used TEXT, spare TEXT);
CREATE FUNCTION write_target AS 'UPDATE trigger_target SET used = ''written'' WHERE id = $dependency_source.id';
CREATE TRIGGER write_on_insert AFTER INSERT ON dependency_source FOR EACH ROW EXECUTE FUNCTION write_target();
DROP TABLE trigger_target;
----
error: FunctionCannotRun

ALTER TABLE trigger_target DROP COLUMN used;
----
error: FunctionCannotRun

ALTER TABLE trigger_target RENAME COLUMN used TO moved;
----
error: FunctionCannotRun

ALTER TABLE trigger_target ADD COLUMN added TEXT;
ALTER TABLE trigger_target RENAME COLUMN spare TO spare_renamed;
ALTER TABLE trigger_target DROP COLUMN spare_renamed;
DROP TRIGGER write_on_insert;
ALTER TABLE trigger_target RENAME COLUMN used TO moved;
CREATE TRIGGER write_on_insert AFTER INSERT ON dependency_source FOR EACH ROW EXECUTE FUNCTION write_target();
----
error: FunctionCannotRun

ALTER TABLE trigger_target DROP COLUMN moved;
DROP TABLE trigger_target;
CREATE TRIGGER write_on_insert AFTER INSERT ON dependency_source FOR EACH ROW EXECUTE FUNCTION write_target();
----
error: FunctionCannotRun

# A SQL sink protects its function body even before a route feeds it, including nested SELECTs.
CREATE TABLE sink_target (id INTEGER PRIMARY KEY, used TEXT, spare TEXT);
CREATE FUNCTION read_target AS 'SELECT (SELECT used FROM sink_target WHERE id = 1)';
CREATE SINK dependency_sink FUNCTION read_target;
DROP TABLE sink_target;
----
error: FunctionCannotRun

ALTER TABLE sink_target DROP COLUMN used;
----
error: FunctionCannotRun

ALTER TABLE sink_target RENAME COLUMN used TO moved;
----
error: FunctionCannotRun

ALTER TABLE sink_target ADD COLUMN added TEXT;
ALTER TABLE sink_target DROP COLUMN spare;
DROP SINK dependency_sink;
ALTER TABLE sink_target RENAME COLUMN used TO moved;
CREATE SINK dependency_sink FUNCTION read_target;
----
error: FunctionCannotRun

ALTER TABLE sink_target DROP COLUMN moved;
DROP TABLE sink_target;
CREATE SINK dependency_sink FUNCTION read_target;
----
error: FunctionCannotRun

# A table takes its own trigger with it. Other users of the same function still need the table.
CREATE TABLE own_target (id INTEGER PRIMARY KEY);
CREATE FUNCTION read_own AS 'SELECT id FROM own_target';
CREATE TRIGGER own_insert AFTER INSERT ON own_target FOR EACH ROW EXECUTE FUNCTION read_own();
CREATE TRIGGER other_insert AFTER INSERT ON dependency_source FOR EACH ROW EXECUTE FUNCTION read_own();
CREATE SINK other_sink FUNCTION read_own;
DROP TABLE own_target;
----
error: FunctionCannotRun

DROP TRIGGER other_insert;
DROP TABLE own_target;
----
error: FunctionCannotRun

DROP SINK other_sink;
DROP TABLE own_target;
DROP FUNCTION read_own;
