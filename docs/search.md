# Finding things again

A memory is worth what can be found in it. contextdb finds a row in three ways, and one statement can use all of them at once.

- **By its words.** "Where did we see error ERR-0042?" The text has this code or it has not. A word index finds it.
- **By its meaning.** "Did somebody complain about the printer?" The note says that paper gets stuck in the copier, and has none of these
  words. A model turns each text into a vector, a list of numbers, such that texts which mean the same lie near each other. The same works
  for a picture or a sound.
- **By a fact.** Who wrote it, when, whether it was approved. That is a column and an ordinary condition.

## Why words and meaning, and not one of them

Each fails where the other is strong. A search by words does not see that "money sent back" is a refund. A search by meaning takes
ERR-0042 and ERR-0043 for nearly the same thing, and always gives the nearest rows, also when nothing in the store is an answer.

| What you know | What to take |
|---|---|
| a number, a code, a name or a phrase that the answer must be about | words, as a condition; the meaning orders what is left |
| what it was about, with no such word | words and meaning, as one order |
| a picture or a sound that is like it | the vector of that picture or sound |
| that it must be so: this month, this project, approved | a fact, as a condition |
| that you would rather have it so: newer, approved | a fact, as one part of the order |

Asked "Did we already refund order 4711?", a search by meaning may well show a note on order 4717 first. With the condition that the note
has 4711 in it, the meaning chooses among the notes on that order, also one that says "money back".

## One order out of several clues

A number for how well words fit and a distance between two vectors cannot be added: they are on different scales. `best_match` brings each
clue to a scale from 0 to 1 and adds them up. Every clue counts the same. A number or a name in the
question is one word among the others here, only a rarer one, which is why it belongs in the condition.

Take four notes, and vectors of two numbers so that they can be written down. The question is "printer jam", and its vector is `[1.0, 0.0]`.

```sql
CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, embedding VECTOR(2));
CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english');
INSERT INTO notes (id, body, embedding) VALUES
  (1, 'The printer jams on every second page', [0.8, 0.6]),
  (2, 'Paper gets stuck in the copier again', [1.0, 0.0]),
  (3, 'We bought a printer for the front desk', [0.0, 1.0]),
  (4, 'Lunch is at noon', [0.0, 1.0]);
SELECT id, best_match(body <@> 'printer jam', embedding <=> [1.0, 0.0]) AS lacks FROM notes ORDER BY lacks;
-- id  lacks
-- 1  0.2000000071525574
-- 2  1.0
-- 3  1.6365650350778251
-- 4  2.0
```

The number says what a row lacks, so the smallest comes first.

- Note 1 has the words that fit best, and is near: it lacks 0.2 of the full score for its vector.
- Note 2 is the nearest, and has none of the words: it lacks all of one clue.
- Note 3 has one word of the two, the commoner one, and is the farthest.
- Note 4 has nothing.

By words alone note 2 would be missing. By meaning alone it would stand before note 1. A row that lacks a clue is not thrown out, so a note
whose vector is not made yet is still found by its words.
<!-- enforced by: best_match.sql, the_row_with_the_most_and_the_best_clues_comes_first -->

## What it costs

The vectors come from a model that you run or pay for; contextdb stores and compares them.

A word index is saved with the row, in one commit, so a search is current with the last commit, and in a transaction with its own writes.
A new or changed text waits at first, and a search reads the text itself. The commit that finds 250 waiting puts their words into the index
and takes longer for it. The words take room in the store's file `data`, and `PURGE` erases them with the row.

Among a million notes the ten best by words came in 24 ms, and the ten best by words and meaning in 44 ms, on a desktop-class machine.
[How fast contextdb is](performance/README.md) has these and the other figures, with the machine and what was measured.

## Where it stops

- **It does not say that nothing fits.** An order gives the best rows there are. Look at the distance, or set a limit in a condition.
- **How near is near is not the same for two models.** You find the number by trying questions whose answer you know.
- **A misspelled word is not found by words.** Meaning often finds it all the same.
- **Words within a given distance of each other** cannot be asked for, only words side by side.
- **A search by meaning in a large store looks at the vectors that are likely to be near**, and can pass one over. It can be told to compare
  all of them, which takes longer.

## Where to go on

The [search skill](../skills/search/SKILL.md) has the statement for each kind of question, for an agent or a person who writes SQL. The library
guide has the exact rules: [word search](../crates/contextdb/README.md#word-search), [vector search](../crates/contextdb/README.md#vector-search).
