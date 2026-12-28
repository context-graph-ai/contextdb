//! The words of a text, and what is worked out from one text and a question. Nothing here reads a
//! record.

use std::borrow::Cow;
use std::ops::Range;

use rust_stemmers::{Algorithm, Algorithm::*, Stemmer};
use unicode_normalization::UnicodeNormalization;
use unicode_segmentation::UnicodeSegmentation;

use crate::memory::Lease;
use crate::store::digest;
use crate::types::{LANGUAGES, Language, Result, beginning};

/// The library's algorithm for each name, in the order of the names.
#[rustfmt::skip]
const ALGORITHMS: [Algorithm; LANGUAGES.len()] = [
    Arabic, Armenian, Basque, Catalan, Czech, Danish, Dutch, DutchPorter,
    EarlyModernEnglish, English, Esperanto, Estonian, Finnish, French, German,
    Greek, Hindi, Hungarian, Indonesian, Irish, Italian, Lithuanian, Nepali,
    Norwegian, Persian, Polish, Porter, Portuguese, Romanian, Russian, Serbian,
    Sesotho, Spanish, Swedish, Tamil, Turkish, Ukrainian, Yiddish,
];

/// The most bytes of a code, and of a word that is kept whole. Of a longer word this much of its
/// beginning is kept.
const WHOLE_WORD_BYTES: usize = 200;
const KEPT_BYTES: usize = 160;

/// Whether a word is parted here: at every ASCII sign, at ASCII white space and at `’`.
fn parts_words(letter: char) -> bool {
    letter == '’' || letter.is_ascii() && !letter.is_ascii_alphanumeric()
}

/// Gives each word, its place, and for a code how many pieces it has, else 1. `passed` is told the
/// bytes read, words or not, and can stop it.
///
/// Pieces with one joiner between each two are a code when a digit is among them. The code comes
/// before its pieces and has the place of the first: `Fix ERR-0042` gives `fix` at 0, `err-0042`
/// at 1, `err` at 1 and `0042` at 2. A code has at most 200 bytes: a piece that no longer fits
/// begins the next one.
pub(crate) fn each_word(
    text: &str,
    language: Option<Language>,
    passed: &dyn Fn(u64) -> Result<()>,
    each: &mut dyn FnMut(&str, u32, u32) -> Result<()>,
) -> Result<()> {
    let mut joined = Joined {
        stemmer: language.map(|language| Stemmer::create(ALGORITHMS[language.at()])),
        ..Joined::default()
    };
    let (mut read, mut piece_end) = (0, None);
    // The Unicode rules alone keep `don't` and `1;500` whole. The split comes before them, so that
    // `passed` hears of a long text little by little, and a stray accent does not take the space
    // before it along.
    for stretch in text.split_inclusive(parts_words) {
        passed(stretch.len() as u64)?;
        for (at, word) in stretch.unicode_word_indices() {
            let start = read + at;
            let joiner = match piece_end.map(|end: usize| &text[end..start]) {
                Some("’") => Some("'"),
                between => between.filter(|it| ["-", "_", ".", "'", "/", ":"].contains(it)),
            };
            // The library leaves a "_" at the end of a word, and a "'" after a Hebrew letter.
            let word = word.trim_end_matches(parts_words);
            piece_end = Some(start + word.len());
            joined.spelled.extend(joiner);
            let mut piece = joined.spelled.len();
            if word.is_ascii() {
                joined.spelled.push_str(word);
                joined.spelled[piece..].make_ascii_lowercase();
            } else {
                joined.spelled.extend(word.to_lowercase().nfc());
            }
            // A piece that joins nothing, or no longer fits, begins anew behind what is given.
            if joiner.is_none() || joined.spelled.len() > WHOLE_WORD_BYTES {
                joined.give(each)?;
                joined.spelled.drain(..piece);
                piece = 0;
            }
            joined.pieces.push(piece..joined.spelled.len());
        }
        read += stretch.len();
    }
    joined.give(each)
}

/// Pieces of a text with one joiner between each two, or a single word.
#[derive(Default)]
struct Joined {
    stemmer: Option<Stemmer>,
    /// The pieces and their joiners in lower case, and an ó as one character also where the text
    /// has two.
    spelled: String,
    /// Where each piece stands in `spelled`.
    pieces: Vec<Range<usize>>,
    /// The place of the first piece among the words of the text.
    place: u32,
}

impl Joined {
    /// Gives the code, if it is one, and each piece.
    fn give(&mut self, each: &mut dyn FnMut(&str, u32, u32) -> Result<()>) -> Result<()> {
        let code = &self.spelled[..self.pieces.last().map_or(0, |piece| piece.end)];
        if self.pieces.len() > 1 && code.contains(char::is_numeric) {
            each(code, self.place, self.pieces.len() as u32)?;
        }
        for piece in self.pieces.drain(..) {
            let word = &self.spelled[piece];
            let has_forms = word.len() <= WHOLE_WORD_BYTES && !word.contains(char::is_numeric);
            let word = match &self.stemmer {
                Some(stemmer) if has_forms => stemmer.stem(word),
                _ => short_form(word),
            };
            each(&word, self.place, 1)?;
            self.place += 1;
        }
        Ok(())
    }
}

/// A word as it is kept: a long one as its beginning, a space and the digest of the whole word.
fn short_form(word: &str) -> Cow<'_, str> {
    if word.len() <= WHOLE_WORD_BYTES {
        return Cow::Borrowed(word);
    }
    let digest = u128::from_be_bytes(digest(word));
    Cow::Owned(format!("{} {digest:032x}", beginning(word, KEPT_BYTES)))
}

/// The most memory that one word of the text takes while it is cut, beside the text. In lower case
/// a letter can take half as much again, and for a moment the word stands there twice.
pub(crate) fn most_word_bytes(text: &str) -> u64 {
    let longest = text.split(parts_words).map(str::len).max();
    3 * longest.unwrap_or(0) as u64
}

/// The words of a question.
pub(crate) struct Question {
    /// Each once, in the order of their bytes. A code is one word, the code.
    pub words: Vec<String>,
    /// Which word stands where, for side by side.
    pub places: Vec<(usize, u32)>,
}

pub(crate) fn question(
    text: &str,
    language: Option<Language>,
    passed: &dyn Fn(u64) -> Result<()>,
) -> Result<Question> {
    let mut asked: Vec<(String, u32)> = Vec::new();
    let mut next_place = 0;
    each_word(text, language, passed, &mut |word, place, pieces| {
        // The pieces of a code stand at places the code has taken.
        if place >= next_place {
            asked.push((word.to_owned(), place));
            next_place = place + pieces;
        }
        Ok(())
    })?;
    let mut words: Vec<String> = asked.iter().map(|(word, _)| word.clone()).collect();
    words.sort_unstable();
    words.dedup();
    let at = |word: &String| words.partition_point(|known| known < word);
    let places = asked.iter().map(|(word, place)| (at(word), *place));
    let places = places.collect();
    Ok(Question { words, places })
}

/// Whether a text holds all words of a question, `side_by_side` as a phrase. A question without
/// a word is in no text.
pub(crate) fn contains(
    text: &str,
    language: Option<Language>,
    question: &Question,
    side_by_side: bool,
    passed: &dyn Fn(u64) -> Result<()>,
) -> Result<bool> {
    if !side_by_side {
        let mut held = Vec::new();
        strengths(text, language, question, &mut held, passed)?;
        return Ok(!held.is_empty() && !held.contains(&0));
    }
    // For each word of the phrase: where the phrase started, the last time the text had it up to
    // this word.
    let mut begun: Vec<Option<u32>> = vec![None; question.places.len()];
    each_word(text, language, passed, &mut |word, place, _| {
        // From the last word back, so that one word of the text is not taken for two.
        for (at, (asked, offset)) in question.places.iter().enumerate().rev() {
            let start = place.checked_sub(*offset);
            if question.words[*asked] == word && (at == 0 || begun[at - 1] == start) {
                begun[at] = start;
            }
        }
        Ok(())
    })?;
    Ok(begun.last().is_some_and(Option::is_some))
}

/// How strongly a text holds each word asked for, one byte a word. 0: not there.
pub(crate) fn strengths(
    text: &str,
    language: Option<Language>,
    question: &Question,
    to: &mut Vec<u8>,
    passed: &dyn Fn(u64) -> Result<()>,
) -> Result<()> {
    to.clear();
    let mut times = vec![0; question.words.len()];
    let mut words = 0;
    each_word(text, language, passed, &mut |word, _, _| {
        words += 1;
        if let Ok(asked) = question.words.binary_search_by(|asked| (**asked).cmp(word)) {
            times[asked] += 1;
        }
        Ok(())
    })?;
    to.extend(times.into_iter().map(|times| strength(times, words)));
    Ok(())
}

/// Gives each different word of a text and how strongly the text holds it. What `held` pays for
/// them is given back at the end.
pub(crate) fn each_strength(
    text: &str,
    language: Option<Language>,
    passed: &dyn Fn(u64) -> Result<()>,
    held: &mut Lease,
    each: &mut dyn FnMut(&str, u8) -> Result<()>,
) -> Result<()> {
    let mut all = Gathered::new(held.split(0));
    each_word(text, language, passed, &mut |word, _, _| all.push(word, ()))?;
    let words = all.words.len() as u32;
    all.each_different(|word, same| each(word, strength(same.len() as u32, words)))
}

/// Words one after the other in one string.
pub(super) struct Gathered<T> {
    letters: String,
    words: Vec<(Range<u32>, T)>,
    pub(super) held: Lease,
}

impl<T: Copy + Ord> Gathered<T> {
    pub(super) fn new(held: Lease) -> Gathered<T> {
        let (letters, words) = (String::new(), Vec::new());
        Gathered {
            letters,
            words,
            held,
        }
    }

    pub(super) fn push(&mut self, word: &str, with: T) -> Result<()> {
        // A string that grows holds up to twice its letters.
        self.held.grow(2 * word.len() as u64)?;
        self.held.reserve(&mut self.words)?;
        let start = self.letters.len() as u32;
        self.letters.push_str(word);
        self.words.push((start..self.letters.len() as u32, with));
        Ok(())
    }

    /// Gives each different word once, with all that is kept of it in order, and is empty then.
    pub(super) fn each_different(
        &mut self,
        mut each: impl FnMut(&str, &[(Range<u32>, T)]) -> Result<()>,
    ) -> Result<()> {
        let letters = std::mem::take(&mut self.letters);
        let mut words = std::mem::take(&mut self.words);
        let word = |at: &Range<u32>| &letters[at.start as usize..at.end as usize];
        words.sort_unstable_by_key(|(at, with)| (word(at), *with));
        for same in words.chunk_by(|(one, _), (other, _)| word(one) == word(other)) {
            each(word(&same[0].0), same)?;
        }
        self.held.shrink(self.held.bytes());
        Ok(())
    }
}

/// How strongly a text of `words` words holds one that stands `times` times in it, in 255 steps.
/// It is rounded up: 0 is a word that is not there.
///
/// This is BM25. An ordinary length of 120 words is fixed, so a saved strength stays right when
/// other texts come.
fn strength(times: u32, words: u32) -> u8 {
    let (times, length) = (f64::from(times), f64::from(words) / 120.0);
    (255.0 * times / (times + 1.2 * (0.25 + 0.75 * length))).ceil() as u8
}

/// How well a text fits: less is better, `None` when it holds none of the words.
pub(crate) fn fit(rarity: &[f64], strengths: &[u8]) -> Option<f64> {
    let held = strengths.iter().any(|strength| *strength > 0);
    let shares = rarity.iter().zip(strengths);
    let shares = shares.map(|(rarity, strength)| -rarity * f64::from(*strength) / 255.0);
    held.then(|| shares.sum())
}
