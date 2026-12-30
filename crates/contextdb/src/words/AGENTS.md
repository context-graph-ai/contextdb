# words: finding a text by its words

## What it does

It splits a text and a question into words by one rule, says which texts have the words and how well a text fits, and
keeps the blocks of a word index. The opening of [`mod.rs`](mod.rs) shows how a text becomes words.

**`vector` and `words` are siblings, and neither knows the other.** Each answers one question with one raw number: how
near, or how well it fits. The two numbers are on unlike scales. They become one order in one place,
[`query/best_match.rs`](../query/best_match.rs), and only there.

| Both do it alike | How |
|---|---|
| who may see a row | `query` says it. A word index keeps the Context of each row, and asks `query` which Contexts the reader sees |
| what a commit must save for them | `commit/write_parts.rs` calls `stage_records` of each |
| what a `PURGE` takes out | `commit/purge.rs` calls `erase` of each |
| whether their records are whole | `maintenance/verify.rs` asks each |
| their numbers and limits | `search` in `src/policy.rs` |

One thing differs: a vector index is built by background jobs, and a word index is written by the commit itself. So
`words` has no job.

A new way to search is a third sibling: a module of its own, called from these same places, and one more clue in
`best_match.rs`.

## What it never does

- It never uses `vector`, and `vector` never uses it. The compiler does not stop you; `strata` in CI does.
- It never adds its number to a distance.
- It never decides who may see a row, and never reads a clock.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| what counts as a word, or how well a text fits | `text.rs`, which reads no record | `src/words/tests.rs`, `sql/word_search.sql` |
| a language | `types/language.rs`, then `text.rs` | `src/words/tests.rs` |
| how the index is searched | `search.rs` | `operation_counts/counted_work.rs`, `behaviour/table_source.rs` |
| how a text gets into a block and out again | `write.rs` | `behaviour/purge.rs`, `crash/purge.rs`, `limits/memory_ceiling.rs` |
| `@@`, `<@>`, and when the index is used | not here: `query/question.rs`, `query/table.rs` | `behaviour/explain.rs`, `sql/word_search.sql` |
| one order out of several clues | not here: `query/best_match.rs` | `behaviour/best_match.rs`, `sql/best_match.sql` |

## What must stay true

- A code is found by itself and by its pieces, and by no other code.
  `a_code_is_found_by_itself_and_by_its_pieces_and_by_no_other_code`
- A phrase is found only where its words stand side by side.
  `a_phrase_is_found_only_where_its_words_stand_side_by_side`
- A language finds the forms of a word and throws no word out.
  `a_language_finds_the_forms_of_a_word_and_throws_no_word_out`, `each_language_joins_the_forms_of_a_word_by_its_own_rules`
- A block says of a word what the text itself says. `a_block_is_told_each_word_once_as_strong_as_a_search_of_the_row_finds_it`
- More words, and rarer ones, fit better. `more_words_and_rarer_ones_fit_better`
- A cancel stops the reading of a text, and a text that needs too much memory is refused before it takes it.
  `a_reading_is_told_every_byte_and_a_cancel_stops_it`,
  `a_text_of_many_words_is_refused_before_it_takes_more_memory_than_allowed`
- A search that uses the vector index still finds a row by its words.
  `a_row_the_vector_index_passed_over_is_found_by_its_words_and_counts_as_past_the_hundredth`
