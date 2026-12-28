# Make a table that can be searched

Much of finding is decided when a row is saved: what is not in a column can neither be asked for nor put first.

```sql
CREATE TABLE notes (
  id UUID PRIMARY KEY, project_id UUID NOT NULL, author TEXT, body TEXT, approved BOOLEAN, created_at TIMESTAMP,
  status TEXT DEFAULT 'active', embedding VECTOR(384) PARTITION_KEY (project_id)
) STATE MACHINE (status: active -> [replaced]) PROPAGATE ON STATE replaced EXCLUDE VECTOR;
CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english');
CREATE INDEX notes_authors ON notes USING words (author);
```

## Words

- Each `TEXT` column that is to be ordered by `<@>` gets one word index of its own. A column cannot have two.
- **Give the language of the texts** where people write sentences: then a word is found in its other forms. The list of languages comes with
  the refusal of one that is unknown. Another language later means `DROP INDEX notes_words ON notes`, then `CREATE INDEX` again.
- **Give no language for names.** With English, `@@ 'jone'` finds Jones. Names and codes that you will ask for get columns of their own.
- A letter with an accent is a letter of its own: `muller` does not find Müller. Save the plain spelling too where people will type it.
<!-- enforced by: word_search.sql, a_word_index_that_cannot_be_is_refused_with_what_to_write_and_declares_nothing -->

## Vectors

- The application makes the vectors; the store compares them. The number in `VECTOR(384)` is the length that the model gives.
- **One column for one model**, for the rows and for the questions alike. Write the model's name down where the questions are asked, too.
  Another model later means another column.
- A row may be saved before its vector is made, with NULL in its place. It is found by its words as soon as it is saved, also inside the
  transaction that saves it. Until the vector is there, `embedding <=> $question` alone does not find it, and `best_match` finds it by
  its words.

```sql
INSERT INTO notes (id, project_id, author, body) VALUES ($id, $project, 'sam', 'The badge printer jams again');
SELECT author, body FROM notes WHERE body @@ 'printer jam';
-- author  body
-- sam  The badge printer jams again
UPDATE notes SET embedding = $embedding WHERE id = $id;
```
<!-- enforced by: word_search.sql, best_match.sql -->

## Pictures and sounds

Beside the vector of a picture or a sound, save the words that a camera or a model has for it, in a `TEXT` column with a word index. Then
it is found by words too, and by the words of somebody who has no photo to show.

## Facts and times

Save as columns what a question will name: who, when, which project, which visit, whether it was approved. A condition on a column is exact,
where the same thing said in the text is a guess. Rows that belong together, such as the pictures and the sounds of one visit, need a
column that says so.

## Rows that no longer hold

Do not delete what was replaced. Move it to a state that the table keeps out of searches, `replaced` above: `UPDATE notes SET status =
'replaced' WHERE id = $id`. Then a search shows what holds, and what we used to think can still be asked for.

## Partitions

`PARTITION_KEY (project_id)` keeps the vectors of each project apart. Take it when nearly every search names one project,
`WHERE project_id = $project`: then only that part is read. It changes the work and not the answer. The key column is `NOT NULL`, and a
column holds 256 different keys at most unless it says `MAX_PARTITIONS`.
<!-- enforced by: vector_partitions.sql -->
