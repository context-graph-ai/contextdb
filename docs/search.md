# Search

contextdb keeps your tables, your graph and your vectors in one database, and a single SQL query can search all of them. You can filter by
any column, follow the connections between rows, and find text by its words or by its meaning or both.

Which kind of search you need depends on the question:

| Your question | What finds the answer |
|---|---|
| "Where did we see ERR-0042?" | [Word search](#word-search) |
| "Did anybody complain about the printer?", in whatever words | [Vector similarity](#vector-similarity) |
| "Why does the badge printer jam?" | [Words and vectors in one ranking](#words-and-vectors-in-one-ranking) |
| "What did Sam write this month?" | [Relational filters](#relational-filters) |
| "What led us to this decision?" | [Graph traversal](#graph-traversal) |

You can combine all of these in one query. If a table says who may see its rows, every search
[finds only what the reader may see](#search-only-what-a-reader-may-see).

## Why one search is often not enough

Say a support agent asks "Did we already refund order 4711?" before it sends money. If it searches by meaning only, it gets three other
orders. Here `<=>` sorts by nearness in meaning, and `$question` is the question as a vector:

```text
SELECT body FROM notes ORDER BY embedding <=> $question LIMIT 3;

Order 4717 has already been refunded, the customer asked a second time.
Order 4712 refunded on 10 December, parcel lost by the carrier.
Refund for order 4706 refused, the 30 days were over.
```

If the query also asks for the number 4711, with `@@`, it gets the right one, even though that note says "money back" and not "refund":

```text
SELECT body FROM notes WHERE body @@ '4711' ORDER BY embedding <=> $question LIMIT 1;

Order 4711: sent Ms Haddad her money back on 9 December, 48 euros, she keeps the kettle.
```

## Create a table you can search

This table of notes is used in the examples below. Yours can hold anything: messages, documents, tickets, decisions.

```sql
CREATE TABLE notes (
  id UUID PRIMARY KEY,
  author TEXT,
  body TEXT,
  approved BOOLEAN,
  created_at TIMESTAMP,
  embedding VECTOR(384)
);
```

`body` is the text, and `embedding` is the same text as a vector: a list of numbers that stands for its meaning. You get it from an
embedding model of your choice, and 384 is how many numbers that model gives. contextdb builds the index for the vectors itself as the
table grows.

For the words, you create the index:

```sql
CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english');
```

With the language set, a search for "refund" also finds "refunds" and "refunded". You set it here once and never in a query. Leave it out
for names, which should be found exactly as they are written.
<!-- enforced by: word_search.sql, a_word_index_that_cannot_be_is_refused_with_what_to_write_and_declares_nothing -->

## Word search

Use word search for a name, a number, an error code, or whatever somebody types into a search box.

| You want | Write |
|---|---|
| rows with all of the words | `WHERE body @@ 'refund printer'` |
| the best rows with any of the words | `ORDER BY body <@> 'refund printer' LIMIT 10` |
| every row with any of the words | the same with `LIMIT 1000`; if 1,000 come back, raise it |
| the newest rows with a word | `WHERE body @@ 'refund' ORDER BY created_at DESC LIMIT 10` |
| how many rows have a word | `SELECT COUNT(*) FROM notes WHERE body @@ 'refund'` |
| words next to each other | `WHERE body @@ phraseto_tsquery('paper jam')` |
| to leave a word out | `WHERE NOT body @@ 'van' ORDER BY body <@> 'refund printer' LIMIT 10` |

A code like ERR-4711 is found whole, and by 4711 too. `<@>` puts the rows with more of your words first, and counts a rare word for more
than a common one. A row is found as soon as it is saved.
<!-- enforced by: word_search.sql, an_order_by_clues_or_by_nearness_reads_the_rows_that_can_still_come_onto_the_page -->

Write only the words you are looking for. "refund or printer" becomes `'refund printer'`, because inside the quotes "or" is just another
word.

## Vector similarity

Use vector similarity to find the same thing said in other words, such as "paper gets stuck in the copier" for a printer jam, or to find
similar pictures and sounds.

```sql
SELECT body FROM notes ORDER BY embedding <=> $question LIMIT 5;
```

Make the vector of the question with the same model as the column. A row that has no vector yet is not found this way, but word search and
`best_match` still find it by its words.

## Words and vectors in one ranking

For an ordinary question, such as "Why does the badge printer jam?", use both. `best_match` turns several rankings into one. `$text` is
the question as it was typed, and `$question` is its vector:

```sql
SELECT body FROM notes ORDER BY best_match(body <@> $text, embedding <=> $question) LIMIT 5;
```

A row that has the words and is near in meaning comes first. A row with only one of the two still comes, further down. Of rows with the
same `best_match` the one nearer to the vector comes first, then the next key of `ORDER BY` decides. You can also add what
you prefer, here approved rows and newer ones:

```sql
SELECT body FROM notes
ORDER BY best_match(body <@> $text, embedding <=> $question, approved, created_at <-> NOW()) LIMIT 5;
```
<!-- enforced by: best_match.sql, the_row_with_the_most_and_the_best_clues_comes_first, past_the_hundredth_of_two_vectors_the_row_that_is_nearer_on_one_comes_first -->

## Relational filters

Whatever must be true goes into `WHERE`, beside any search. You can also join tables, group rows and use `IN (SELECT ...)`.
The [library README](https://github.com/context-graph-ai/contextdb/blob/HEAD/crates/contextdb/README.md#statements) lists all the SQL you can use.

```sql
SELECT body FROM notes
WHERE author = 'sam' AND created_at >= '2026-12-01T00:00:00Z' AND body @@ '4711'
ORDER BY best_match(body <@> $text, embedding <=> $question) LIMIT 5;
```

If you often filter or sort by a column, give it an index. This one also makes it fast to ask for the newest rows with a word:

```sql
CREATE INDEX notes_by_time ON notes (created_at);
```

## Graph traversal

Use the graph for questions about what is connected: which findings a decision rests on, which parts a machine is made of, who works with
whom. You save each connection as a row in a table of edges:

```sql
CREATE TABLE edges (
  id UUID PRIMARY KEY,
  source_id UUID NOT NULL,
  target_id UUID NOT NULL,
  edge_type TEXT NOT NULL
);
INSERT INTO edges VALUES ($id, $decision, $finding, 'BASED_ON');
```

`GRAPH_TABLE` follows these edges, up to ten steps. Below, `BASED_ON` is the type you saved, `{1,3}` means one to three steps, and `depth`
is how many it took.

Search first, then traverse. This finds the decision and walks back to what it was based on:

```sql
-- "What led us to drop the retry wrapper?"
WITH behind AS (
  SELECT note_id, steps FROM GRAPH_TABLE(edges MATCH (a)-[:BASED_ON]->{1,3}(b)
    WHERE a.id IN (SELECT id FROM notes ORDER BY best_match(body <@> $text, embedding <=> $question) LIMIT 1)
    COLUMNS (b.id AS note_id, depth AS steps)))
SELECT n.body, w.steps FROM behind w JOIN notes n ON n.id = w.note_id ORDER BY w.steps;
```

Traverse first, then search. This searches only among the rows that the graph reaches from one starting point:

```sql
WITH behind AS (
  SELECT note_id FROM GRAPH_TABLE(edges MATCH (a)-[:BASED_ON]->{1,3}(b)
    WHERE a.id = $note COLUMNS (b.id AS note_id)))
SELECT n.body FROM behind w JOIN notes n ON n.id = w.note_id
ORDER BY best_match(n.body <@> 'retries', n.embedding <=> $question) LIMIT 5;
```
<!-- enforced by: graph_compose.sql -->

## Search only what a reader may see

Say in the table which column decides who may see a row, then open the store for one person, project or customer. Every search on this
page then finds only the rows they may see, without an extra condition in the query.
The [library README](https://github.com/context-graph-ai/contextdb/blob/HEAD/crates/contextdb/README.md#who-may-see-and-write-a-row) shows how to set this up.
<!-- enforced by: how_well_a_text_fits_never_moves_with_a_row_the_reader_may_not_see -->

You can also keep outdated rows out of the results. Mark them as replaced, and a search leaves them out until you ask for them.
The search skill shows [how to make such a table](https://github.com/context-graph-ai/contextdb/blob/HEAD/skills/search/make-a-table-searchable.md).
<!-- enforced by: a_search_leaves_out_the_rows_in_an_excluded_state_that_it_does_not_name -->

## Speed

Typical times over a million notes, on one desktop computer:

| Search | Time |
|---|---|
| the five nearest rows by vector | 3 ms |
| the ten best rows by words | 24 ms |
| the ten best rows by words and vectors together | 44 ms |

You can find more figures, and how we measured them, on the [performance page](https://github.com/context-graph-ai/contextdb/blob/HEAD/docs/performance/README.md).

## Compared with Postgres and SQLite

| | contextdb | Postgres with pgvector | SQLite with FTS5 and sqlite-vec |
|---|---|---|---|
| runs inside your program | yes | no, it is a server | yes |
| word search, best first | `ORDER BY body <@> 'words'` | `ts_rank` | `ORDER BY rank` |
| vector similarity | `ORDER BY embedding <=> $question` | the same | `ORDER BY vec_distance_cosine(..)`, or a separate `vec0` table |
| words and vectors in one ranking | `best_match` | you write the SQL that merges two searches | you write the SQL that merges two searches |
| graph traversal over several steps | `GRAPH_TABLE` | you write a recursive query | you write a recursive query |

If you know the text search of Postgres, you know most of this already: `@@`, `plainto_tsquery` and `phraseto_tsquery` mean the same here.
Pass only the words, without `'english'`, because the index already has the language.

## Good to know

- **To find any of several words, use `<@>`.** `body @@ 'refund' OR body @@ 'printer'` gives the right rows too, but reads the whole table.
  <!-- enforced by: a_statement_reads_the_rows_with_the_words_or_the_fewer_that_another_condition_names -->
- **Words are matched whole.** For a part of a word, use `LIKE '%refun%'`, which reads the whole table.
- **Vector similarity always gives the nearest rows, even when none is an answer.** To get only close ones, add a condition such as
  `WHERE embedding <=> $question < 0.3`. The right number depends on your model, so try a few questions whose answer you know.
- **From 100,000 vectors on, a search uses an index and can miss a near row.** To compare every vector, write
  `ORDER BY embedding <=> $question USE VECTOR EXACT LIMIT 5`. It takes longer.

## Read more

- [The search skill](https://github.com/context-graph-ai/contextdb/blob/HEAD/skills/search/SKILL.md) has the statement for each kind of question. Give it to your agent.
- The library README has the exact rules for [word search](https://github.com/context-graph-ai/contextdb/blob/HEAD/crates/contextdb/README.md#word-search) and
  [vector search](https://github.com/context-graph-ai/contextdb/blob/HEAD/crates/contextdb/README.md#vector-search).
