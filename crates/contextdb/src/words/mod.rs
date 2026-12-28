//! Word search: which texts hold a word, and how well a text fits several.
//!
//! A text and a question are split into words by one rule, so a search finds what is written. In
//! English, `Two refunds for ERR-0042` is
//!
//! ```text
//! place   0     1        2     3               4
//! word    two   refund   for   err-0042, err   0042
//! ```
//!
//! A word is brought to its stem, so `refunded` finds it too. A code is a word, and so is each of
//! its pieces: `err-0042` finds this text and `err` does, and `err-7777` does not.
//!
//! How strongly a text holds a word grows with how often the word stands in it, and falls with the
//! length of the text. A text fits a question better the more of its words it holds, the more
//! strongly, and the rarer they are among the texts.

mod search;
mod text;
mod write;

pub(crate) use search::{Found, VisibleIndex};
pub(crate) use text::{Question, contains, fit, most_word_bytes, question, strengths};
pub(crate) use write::{
    add_to_batch, erase, for_each_departed_key, indexes, number_of, stage_records,
    text_and_context, verify_block, will_build_block, write_blocks,
};

#[cfg(test)]
mod tests;
