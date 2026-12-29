# `body @@ 'words'` is TRUE when a text holds every word asked for. A word index is not needed for
# it, only for a language: a column with a word index in English is also found by a word's other
# forms.

CREATE TABLE notes (id INTEGER PRIMARY KEY, topic TEXT, body TEXT);
INSERT INTO notes (id, topic, body)
VALUES (1, 'refund', 'The refund was sent.'), (2, 'printer', 'Refunded twice, says ERR-0042'),
       (3, 'jam', 'The PRINTER jams again'), (4, NULL, 'jams: the printer has none'),
       (5, 'refund', NULL), (6, 'refund', '');
CREATE TABLE mails (id INTEGER PRIMARY KEY, body TEXT);
INSERT INTO mails (id, body) VALUES (1, 'No refunds'), (2, 'Refund the printer'), (3, 'Hello');

# Without an index, words are found as they are written, in small letters or capitals. A question
# without a word is in no text, and a text or a question that is NULL gives NULL.
SELECT id, body @@ 'REFUND' AS refund, body @@ 'fund' AS part, body @@ 'printer the' AS both,
  body @@ '?!' AS no_word, body @@ '' AS empty, body @@ NULL AS unknown, 'x' AS last
FROM notes ORDER BY id;
----
id | refund | part | both | no_word | empty | unknown | *
1 | true | false | false | false | false | NULL | x
2 | false | false | false | false | false | NULL | x
3 | false | false | true | false | false | NULL | x
4 | false | false | true | false | false | NULL | x
5 | NULL | NULL | NULL | NULL | NULL | NULL | x
6 | false | false | false | false | false | NULL | x

# A code is found as a whole and by its parts, and not by another code with one part the same.
SELECT id FROM notes WHERE body @@ 'err-0042' AND body @@ '0042' AND NOT body @@ 'ERR-7777';
----
*
2

# plainto_tsquery asks for all words, phraseto_tsquery for the words side by side and in order.
SELECT id, body @@ plainto_tsquery('printer jams') AS plain,
  body @@ phraseto_tsquery('printer jams') AS phrase, body @@ phraseto_tsquery('jams printer') AS turned,
  body @@ phraseto_tsquery('...') AS no_word, 'x' AS last
FROM notes WHERE id IN (3, 4) ORDER BY id;
----
id | plain | phrase | turned | no_word | *
3 | true | true | false | false | x
4 | true | false | false | false | x

# The words may come from a column. A NULL in either place finds nothing.
SELECT id FROM notes WHERE body @@ topic ORDER BY id;
----
*
1

SELECT id FROM notes WHERE NOT body @@ topic ORDER BY id;
----
*
2
3
6

# It is a condition like any other: in ON, over a WITH, over the rows of a UNION, in HAVING.
SELECT n.id, m.id AS mail FROM notes n JOIN mails m ON n.id = m.id AND m.body @@ 'printer';
----
id | *
2 | 2

SELECT n.id, m.id AS mail FROM notes n JOIN mails m ON m.body @@ n.topic ORDER BY n.id, mail;
----
id | *
1 | 2
2 | 2
5 | 2
6 | 2

WITH told AS (SELECT id, body FROM notes) SELECT id FROM told WHERE body @@ 'again';
----
*
3

SELECT id FROM (SELECT id, body FROM notes UNION ALL SELECT id + 10 AS id, body FROM mails) every_text
WHERE body @@ 'refund' ORDER BY id;
----
*
1
12

SELECT body, COUNT(*) AS n FROM notes GROUP BY body HAVING body @@ 'again';
----
body | *
The PRINTER jams again | 1

# With English on both columns, "refund" finds "refunded" and "refunds" as well, and "jam" finds
# "jams". The language stays with a column through a WITH, a JOIN, a UNION and a GROUP BY.
CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english');
CREATE INDEX mails_words ON mails USING words (body) WITH (language = 'english');

SELECT id, body @@ 'refunds' AS refunds, body @@ phraseto_tsquery('printer jam') AS phrase, 'x' AS last
FROM notes ORDER BY id;
----
id | refunds | phrase | *
1 | true | false | x
2 | true | false | x
3 | false | true | x
4 | false | false | x
5 | NULL | NULL | x
6 | false | false | x

# A page by how well they fit has the notes with another form of the word too, the shorter text first.
SELECT id FROM notes ORDER BY body <@> 'refunds' LIMIT 3;
----
*
1
2

WITH told AS (SELECT id, body FROM notes) SELECT id FROM told WHERE body @@ 'refund' ORDER BY id;
----
*
1
2

WITH counted AS (SELECT body, COUNT(*) AS n FROM notes GROUP BY body)
SELECT body, n FROM counted WHERE body @@ 'refund' ORDER BY body;
----
body | *
Refunded twice, says ERR-0042 | 1
The refund was sent. | 1

SELECT n.id, m.id AS mail FROM notes n JOIN mails m ON n.id = m.id AND m.body @@ 'refund' AND n.body @@ 'refund'
ORDER BY n.id;
----
id | *
1 | 1
2 | 2

SELECT id FROM (SELECT id, body FROM notes UNION ALL SELECT id + 10 AS id, body FROM mails) every_text
WHERE body @@ 'refund' ORDER BY id;
----
*
1
2
11
12

# It stays with the greatest text of a group as well.
SELECT topic, MAX(body) AS body FROM notes GROUP BY topic HAVING MAX(body) @@ 'refund' ORDER BY topic;
----
topic | *
printer | Refunded twice, says ERR-0042
refund | The refund was sent.

# A rare word counts for more: "gate" is in one of these texts, "van" in two and "red" in three, each
# text has two words, and a smaller number of `<@>` is a better fit. A text with none of the words,
# a question without a word, and a NULL have no number.
CREATE TABLE sights (id INTEGER PRIMARY KEY, body TEXT);
CREATE INDEX sights_words ON sights USING words (body);
INSERT INTO sights (id, body)
VALUES (1, 'red gate'), (2, 'red van'), (3, 'red car'), (4, 'blue van'), (5, NULL);
SELECT id, body <@> 'gate' < body <@> 'red' AS gate_over_red, body <@> 'van' < body <@> 'red' AS van_over_red,
  body <@> 'red' < 0 AS below_zero, body <@> 'lorry' AS none, body <@> '?!' AS no_word, body <@> NULL AS unknown, 'x' AS last
FROM sights ORDER BY id;
----
id | gate_over_red | van_over_red | below_zero | none | no_word | unknown | *
1 | true | NULL | true | NULL | NULL | NULL | x
2 | NULL | true | true | NULL | NULL | NULL | x
3 | NULL | NULL | true | NULL | NULL | NULL | x
4 | NULL | NULL | NULL | NULL | NULL | NULL | x
5 | NULL | NULL | NULL | NULL | NULL | NULL | x

# Two SELECTs that read one column have its one word index, so how well a text fits is known behind
# their UNION too. Text 1 has the rarer word, and text 3 none of the two.
SELECT id FROM (SELECT id, body FROM sights WHERE id < 3 UNION ALL SELECT id, body FROM sights WHERE id > 2) every_text
ORDER BY body <@> 'gate van', id;
----
*
1
2
4

# A column without an index has no language, as an index without one: over a UNION of both, words
# are found as they are written.
SELECT id FROM (SELECT id, body FROM sights UNION ALL SELECT id + 10 AS id, topic FROM notes) every_text
WHERE body @@ 'refund' OR body @@ 'vans' ORDER BY id;
----
*
11
15
16

# RAISE stops a statement when evaluation reaches it, also when no row has the word.
SELECT id FROM notes WHERE RAISE('reached') AND body @@ 'nowhere';
----
error: Raised | reached

# A call the engine does not have is refused, also when no row has the word, and as a sort key of an IN.
SELECT id FROM notes WHERE __abs_diff(id) = 0 ORDER BY body <@> 'nowhere' LIMIT 1;
----
error: FunctionNotSupported

SELECT id FROM notes WHERE (id <-> __add()) < 5 ORDER BY body <@> 'nowhere' LIMIT 1;
----
error: FunctionNotSupported

SELECT id FROM notes WHERE id IN (SELECT id FROM notes ORDER BY id, __abs_diff(id));
----
error: FunctionNotSupported

# An UPDATE and a DELETE take the condition as a SELECT does.
UPDATE notes SET topic = 'money' WHERE body @@ 'refund';
DELETE FROM notes WHERE body @@ 'printer';
SELECT id, topic FROM notes ORDER BY id;
----
id | *
1 | money
2 | money
5 | refund
6 | refund

# A DELETE by words fires the triggers of a DELETE.
CREATE TABLE removed (id INTEGER PRIMARY KEY);
CREATE FUNCTION keep_removed AS 'INSERT INTO removed VALUES ($mails.id)';
CREATE TRIGGER on_mail AFTER DELETE ON mails FOR EACH ROW EXECUTE FUNCTION keep_removed();
DELETE FROM mails WHERE body @@ 'printer';
SELECT id FROM removed;
----
*
2

# The rows that follow a changed one are found by what the table declares, not by the words.
CREATE TABLE plans (id INTEGER PRIMARY KEY, status TEXT NOT NULL, body TEXT) STATE MACHINE (status: active -> [ended]);
CREATE INDEX plans_words ON plans USING words (body);
CREATE TABLE tasks (id INTEGER PRIMARY KEY, status TEXT NOT NULL, plan INTEGER REFERENCES plans(id) ON STATE ended PROPAGATE SET dropped)
STATE MACHINE (status: open -> [dropped]);
INSERT INTO plans VALUES (1, 'active', 'move the office'), (2, 'active', 'buy chairs');
INSERT INTO tasks VALUES (2, 'open', 1), (3, 'open', 1), (4, 'open', 2);
UPDATE plans SET status = 'ended' WHERE body @@ 'office';
SELECT id FROM tasks WHERE status = 'dropped' ORDER BY id;
----
*
2
3
