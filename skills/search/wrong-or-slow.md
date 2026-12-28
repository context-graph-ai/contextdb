# Nothing comes, or the wrong rows, or it is slow

```sql
CREATE TABLE notes (
  id UUID PRIMARY KEY, author TEXT, body TEXT, created_at TIMESTAMP, status TEXT DEFAULT 'active', embedding VECTOR(384)
) STATE MACHINE (status: active -> [replaced]) PROPAGATE ON STATE replaced EXCLUDE VECTOR;
CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english');
```

## Nothing comes

- **The whole question stands behind `@@`.** `body @@ 'why does the printer jam'` asks for every one of these words. Write `body <@> $text`
  in `ORDER BY`, and keep behind `@@` only what must be there.
- **Half a word.** `@@` finds whole words: `refun` finds nothing. Letters inside a word are found by `LIKE '%refun%'`, in the case written.
- **The row is in a state that searches leave out.** `SELECT status, COUNT(*) FROM notes GROUP BY status` shows the states.
  <!-- enforced by: a_search_leaves_out_the_rows_in_an_excluded_state_that_it_does_not_name -->
- **A name is written in another way in the notes**, or a word is misspelled there. Leave the `@@` out and order by the meaning.
- **A limit on the distance where the best few are meant.** `WHERE embedding <=> $question < 0.3` drops every note that is farther or has
  no vector yet. Write `ORDER BY .. LIMIT 5`. The limit is for "every", "how many" and "is there any".
- **There is no vector.** `SELECT COUNT(*) FROM notes WHERE embedding IS NULL` counts the rows without one. A `(SELECT embedding ..)` that
  finds no row, or a row without a vector, gives an empty answer and no error.
<!-- enforced by: word_search.sql, best_match.sql -->

## Too much comes, or the wrong rows

When the first rows are about another order or another person, the number or the name stands only in the order. Put it into `WHERE`.

```sql
-- "Anything on order 4711 or 4712?" One condition for each.
SELECT id, body FROM notes WHERE body @@ '4711' OR body @@ '4712';
-- "The phrase red house, never for sale." Words side by side, and words that must not be there.
SELECT id, body FROM notes WHERE body @@ phraseto_tsquery('red house') AND NOT body @@ phraseto_tsquery('for sale');
-- "Every time I typed exactly --no-cache." @@ compares words and not these signs; LIKE compares every character.
SELECT id, body FROM notes WHERE body @@ 'no cache' AND body LIKE '%--no-cache%';
-- How near is near? Select the number, and read where the rows stop being what you meant.
SELECT id, body, embedding <=> $question AS distance FROM notes ORDER BY distance LIMIT 30;
```

- How near is near enough depends on the model. Take the number from such a list, made with a few questions whose answer you know.
- The value of `best_match` says how a row stands beside the others, not how well it fits: 0 is the best row on every clue. Select the
  `<=>` beside it to see whether anything is near.
- The hundredth nearest row and all behind it get nothing for their distance from `best_match`. For a long list, order by the distance alone.
<!-- enforced by: a_vector_scores_up_to_the_hundredth_row_and_orders_all_of_them -->

## It is slow

A session that only reads ends a statement after five seconds: `canceling statement due to statement timeout`. The shell raises this with
`--read-statement-timeout-ms`, a program with `ReadLimits::statement_timeout`. Before you do, put `EXPLAIN` before
the `SELECT`. It says how the statement would be answered and does not run it. These are the lines to look for:

```text
by_words: index notes_words, in place of this path when that costs less
rows: every row that passes WHERE (has no LIMIT)
may_miss: a row that the vector index of notes.embedding passed over; USE VECTOR EXACT compares every vector
```

- **`by_words`** says whether a word index may find the rows of an `@@`. `none (no word index on notes.author)` asks for a `CREATE INDEX`.
- **`rows`** stands under an order by `<@>` or `best_match`. `only those that can still come onto the page` is the quick way. `every row that
  passes WHERE` gives its reason in brackets, such as no `LIMIT` or a `JOIN`. Take the reason away, or let `WHERE` leave fewer rows.
- **`may_miss`** names what the answer can lack. Where nothing may be missing, write `ORDER BY .. USE VECTOR EXACT LIMIT 5`; it takes longer.
<!-- enforced by: a_word_search_says_under_its_path_whether_a_word_index_may_serve_it, an_order_of_clues_says_how_many_they_are_and_why_every_row_is_read -->

What makes a search slow, and what to do:

- **The vector of another row inside `best_match`**, `embedding <=> (SELECT ..)`: every row that passes `WHERE` is read. Order by it alone.
- **A word that very many rows have.** Counting them is quick, but to list the newest of them each of these rows is read. Put a second must
  beside it that few rows meet, or order by `body <@> 'word'`.
- **A phrase of frequent words.** The index knows which texts have the words and not where, so each of these texts is read and searched.
  `LIKE '%two words%'` can be faster when many rows have all the words. It can also be for one such word beside another condition, over
  short texts.
- **A reader whose rows a label or a grant decides on.** The word index does not serve it: its answers are right, and every row that the
  rest of `WHERE` leaves is read for them. Narrow by a time, a project or a key.
<!-- enforced by: how_well_a_text_fits_never_moves_with_a_row_the_reader_may_not_see -->
