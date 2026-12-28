//! The languages of a word index. In `english`, "refund" finds "refunded".

/// The language of a word index: the place of its name in the one list of names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Language(u8);

/// The names of the languages, in the order of the alphabet.
#[rustfmt::skip]
pub(crate) const LANGUAGES: [&str; 38] = [
    "arabic", "armenian", "basque", "catalan", "czech", "danish", "dutch", "dutch_porter",
    "earlymodernenglish", "english", "esperanto", "estonian", "finnish", "french", "german",
    "greek", "hindi", "hungarian", "indonesian", "irish", "italian", "lithuanian", "nepali",
    "norwegian", "persian", "polish", "porter", "portuguese", "romanian", "russian", "serbian",
    "sesotho", "spanish", "swedish", "tamil", "turkish", "ukrainian", "yiddish",
];

impl Language {
    /// The language of this name, in upper or lower case, if there is one.
    pub(crate) fn named(name: &str) -> Option<Language> {
        let mut known = LANGUAGES.iter();
        let at = known.position(|known| known.eq_ignore_ascii_case(name))?;
        Some(Language(at as u8))
    }

    /// Its name, as `CREATE INDEX` takes it.
    pub fn name(self) -> &'static str {
        LANGUAGES[self.at()]
    }

    /// Its place in [`LANGUAGES`].
    pub(crate) fn at(self) -> usize {
        usize::from(self.0)
    }
}
