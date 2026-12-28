# Who else, which visits, how often, and what led here

The answer is not the rows a search finds but something made of them: people, visits, a number, or the notes behind a note.

```sql
CREATE TABLE notes (
  id UUID PRIMARY KEY, author TEXT, body TEXT, status TEXT DEFAULT 'active', embedding VECTOR(384)
) STATE MACHINE (status: active -> [replaced]) PROPAGATE ON STATE replaced EXCLUDE VECTOR;
CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english');
CREATE TABLE sightings (id INTEGER PRIMARY KEY, visit_id INTEGER, at TIMESTAMP, face VECTOR(384));
CREATE TABLE edges (id UUID PRIMARY KEY, source_id UUID NOT NULL, target_id UUID NOT NULL, edge_type TEXT NOT NULL);
```

## How often, when first, when last

Every match counts, so near enough is a condition, and there is no `LIMIT`. Every row that the rest of `WHERE` leaves is compared.

```sql
-- "Has this man been here before? How often, when first, when last?"
SELECT COUNT(*), MIN(at), MAX(at) FROM sightings WHERE face <=> $photo < 0.15;
-- "How many notes a person on refunds?"
SELECT author, COUNT(*) FROM notes WHERE body @@ 'refund' GROUP BY author;
```

"Week by week" is one such count for each week, with `at >= '..' AND at < '..'`: the SQL has no function that cuts a time down to its week.

## One row per person or visit

Take the nearest rows in a `WITH`, then group them. 500 is how many rows are looked at: take more when few people wrote most of them.

```sql
-- "Who else has worked on the billing migration?"
WITH found AS (SELECT author, embedding <=> $question AS distance FROM notes WHERE author <> 'sam' ORDER BY distance LIMIT 500)
SELECT author, MIN(distance) AS nearest FROM found GROUP BY author ORDER BY nearest;
-- "Which visits of the last seven days look most like this man?"
WITH found AS (SELECT visit_id, at, face <=> $photo AS distance FROM sightings WHERE at <-> NOW() < 604800 ORDER BY distance LIMIT 500)
SELECT visit_id, MIN(at) AS first_seen, MIN(distance) AS nearest FROM found GROUP BY visit_id ORDER BY nearest;
```

Do not order by `best_match` here. It puts a note with any of the words before one that says it in other words, and can miss people.

## What we used to think

A note that no longer holds is in a state that the table keeps out of searches. Name the state to get it, beside those that hold or alone.

```sql
-- "What did we use to think about logins?"
SELECT id, status, body FROM notes WHERE status IN ('active', 'replaced')
ORDER BY best_match(body <@> $text, embedding <=> $question) LIMIT 5;
```
<!-- enforced by: a_search_leaves_out_the_rows_in_an_excluded_state_that_it_does_not_name -->

## What led here

Edges say what a note was based on. The search finds the note, and `GRAPH_TABLE` walks from it: `{1,3}` is one to three steps, and `depth`
is how many it took. `GRAPH_TABLE` stands alone in its `FROM`, so what it gives is joined to a table through a `WITH`.

```sql
-- "What led us to drop the retry wrapper?" The nearest step comes first.
WITH behind AS (SELECT note_id, depth FROM GRAPH_TABLE(edges MATCH (a)-[:BASED_ON]->{1,3}(b) WHERE a.id IN
  (SELECT id FROM notes ORDER BY best_match(body <@> $text, embedding <=> $question) LIMIT 1) COLUMNS (b.id AS note_id, depth AS depth)))
SELECT n.body, w.depth FROM behind w JOIN notes n ON n.id = w.note_id ORDER BY w.depth;
-- "Which of the things behind this note speak of retries?" The walk gives the ids, and the search orders among them.
WITH behind AS (SELECT note_id FROM GRAPH_TABLE(edges MATCH (a)-[:BASED_ON]->{1,3}(b) WHERE a.id = $note COLUMNS (b.id AS note_id)))
SELECT n.body FROM behind w JOIN notes n ON n.id = w.note_id ORDER BY best_match(n.body <@> 'retries', n.embedding <=> $question) LIMIT 5;
```
<!-- enforced by: graph_compose.sql -->

A walk passes through a replaced note. Whether the second statement shows it follows the rule above, because it searches.
<!-- enforced by: a_walk_passes_through_a_node_that_a_search_leaves_out_for_its_state -->

With `b.body AS body` in `COLUMNS`, what the walk gives is searched directly, with `WHERE body @@ 'retries'` behind the
`GRAPH_TABLE(..)`, by the same rule.
<!-- enforced by: a_search_in_what_a_graph_gives_leaves_out_a_state_it_does_not_name -->
