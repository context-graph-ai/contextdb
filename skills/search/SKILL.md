---
name: search
description: Use when you have to find something in a contextdb store, such as a code or a name, what was said or decided about something, whether it happened before, how often, who else, what led to it along the links of a graph, or a picture or a sound like this one. It says which question needs words, meaning, a picture, a fact or a graph, and gives the statement. Read it before you write SQL with @@, <@>, <=> or best_match, and when a search finds nothing, finds the wrong rows or is slow.
---

# Search in contextdb

## 1. Look at the table first

In the shell `.tables` lists the tables, and `.schema notes` prints how one was made. What you can ask follows from it:

```sql
CREATE TABLE notes (
  id UUID PRIMARY KEY,
  author TEXT,
  body TEXT,
  approved BOOLEAN,
  created_at TIMESTAMP,
  status TEXT DEFAULT 'active',
  embedding VECTOR(384)
) STATE MACHINE (status: active -> [replaced]) PROPAGATE ON STATE replaced EXCLUDE VECTOR;
CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english');
CREATE INDEX notes_by_time ON notes (created_at);
```

- **`USING words (body)`**: you can order by how well `body` fits some words, `<@>`. The condition `@@` works on every `TEXT` column.
- **`VECTOR(384)`**: you can search by meaning, or by likeness for a picture or a sound, `<=>`. The vector to compare with comes from the
  model that made the column, or from another row.
- **`EXCLUDE VECTOR`**: a search leaves out the rows in this state until you name it: `WHERE status IN ('active', 'replaced')`.

## 2. Does a condition decide, or an order?

- **What must be true goes into `WHERE`**: `body @@ 'ERR-0042'` (the text has the word), `embedding <=> $question < 0.3` (near enough),
  `=`, `<`. Take it for "every", "how many", "ever", "first", "last", "must", "not", and for a time that is named.
- **What should come first goes into `ORDER BY`**, with a `LIMIT`: `body <@> $text` (how well the words fit), `embedding <=> $question`
  (how near), `best_match(..)` (several of these at once). Take it for "the best few".

By words, that is:

| The question | Write |
|---|---|
| has all of the words | `WHERE body @@ 'refund printer'` |
| the best few with any of the words, "this or that" too | `ORDER BY body <@> 'refund printer' LIMIT 10` |
| every row with any of the words | the same with `LIMIT 1000`: when fewer come, these are all, else raise it |
| has the words side by side | `WHERE body @@ phraseto_tsquery('paper jam')` |

Write only the words you look for: "refund or printer" becomes `'refund printer'`, for inside the quotes "or" is one more word to find.

A statement can have both. `WHERE` comes first: the best are chosen among the rows that pass it.

**An order by `<@>`, `<=>` or `best_match` leaves out the rows it can say nothing of:** those with none of the words and no vector. The
vector of a new row is often not made yet. So:

- "What did I tell you a minute ago?" goes by the time: `WHERE created_at <-> NOW() < 600 ORDER BY created_at DESC`.
- "Every note that says so", asked by meaning, also needs a look at the rows `WHERE embedding IS NULL`.

**A number, a code or a name that the answer must be about goes into `WHERE` with `@@`.** `$text` in the order stays the whole question,
with the number in it: of a note without a vector, that can be the only word the question has. Asked "Did we already refund order 4711?",
an order alone can put a note on order 4717 first, because it is as near and has "already" and "refund" too. A name may be written in
another way in the notes: when nothing comes, ask again without it.

## 3. The usual statements

`$text` is the question as text, and `$question` is its vector.

```sql
-- "Where did we see ERR-0042?" An exact code or name. Whole words, in upper or lower case: 4711 does not find 47110.
SELECT id, body FROM notes WHERE body @@ 'ERR-0042' ORDER BY created_at DESC LIMIT 20;
-- "How many notes speak of a refund?" With a language on the index also refunded and refunds, without one only refund.
SELECT COUNT(*) FROM notes WHERE body @@ 'refund';
-- "Did we already refund order 4711 this month?" The number and the time are musts. A note without a vector stays in: it has the 4711.
SELECT id, body FROM notes WHERE body @@ '4711' AND created_at >= '2026-12-01T00:00:00Z'
ORDER BY best_match(body <@> $text, embedding <=> $question) LIMIT 5;
-- "Why does the badge printer jam?" No number, code or name in it: words and meaning in one order.
SELECT id, body FROM notes ORDER BY best_match(body <@> $text, embedding <=> $question) LIMIT 5;
-- "What do we know about this? Rather approved notes, rather new ones." If only approved notes will do, write WHERE approved.
SELECT id, body FROM notes
ORDER BY best_match(body <@> $text, embedding <=> $question, approved, created_at <-> NOW()) LIMIT 5;
```

A clue of `best_match` is a `<@>`, a `<=>`, a true or false value, or `a <-> b`: how near two numbers are, or two times, in seconds. All
clues count alike, so leave out one that says little about the question. When nothing fits, the nearest rows still come.

## 4. When you have only the shell

`contextdb STORE` reads, and `--write` lets it change something. No `$name` can be bound there, so you have no vector of your question.
Search by its words, then take the vector of a row you found to find others that mean the same, in whatever words:

```sql
SELECT id, body FROM notes ORDER BY body <@> 'customer wants money back' LIMIT 5;
SELECT id, body FROM notes WHERE id <> '6f1c2b3a-0000-4000-8000-000000000001'
ORDER BY embedding <=> (SELECT embedding FROM notes WHERE id = '6f1c2b3a-0000-4000-8000-000000000001') LIMIT 5;
```

## 5. What is refused, and what to write

- `best_match` in `WHERE`: write the must with `@@` or `<=>` there, and `best_match` in `ORDER BY`.
- `to_tsvector`, `to_tsquery`, `websearch_to_tsquery`, `ILIKE`: write one of the forms of section 2. `<->` between vectors: write `<=>`.
- `ts_rank(..) DESC`: write `ORDER BY body <@> 'words'` without `DESC`, for less is better.
- `plainto_tsquery('english', 'words')`, `phraseto_tsquery('english', 'words')`: write only the words, as the word index has the language.
- `'2026-12-01'`, `INTERVAL`, `date_trunc`: write a time in full, `'2026-12-01T00:00:00Z'`, or `created_at <-> NOW() < 604800` for seven days.

## 6. Which file to open

- "Who else, which visits, how often, first and last, what did we use to think?" And search with a graph: "What led here? Which of the notes behind
  this one speak of retries?" [who-which-and-what-led-here.md](who-which-and-what-led-here.md)
- "I have a photo or a recording." [pictures-and-sound.md](pictures-and-sound.md)
- "Nothing comes, or the wrong rows, or it is slow." Also for a phrase and for signs such as `--no-cache`. [wrong-or-slow.md](wrong-or-slow.md)
- "I make the table, or save what is to be found." [make-a-table-searchable.md](make-a-table-searchable.md)
