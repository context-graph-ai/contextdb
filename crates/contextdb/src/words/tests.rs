//! What a text and a question are split into, which texts hold the words of a question, and how
//! strongly: words and numbers in, words and numbers out.

use std::cell::Cell;

use super::text::{Question, contains, each_strength, each_word, fit, question, strengths};
use crate::memory::Quota;
use crate::types::{Ceiling, Error, Language, Result};

#[path = "tests/index/tests.rs"]
mod index;

thread_local! {
    /// Texts of rows that this thread has loaded to cut them into words.
    pub(super) static TEXTS_LOADED: Cell<u64> = const { Cell::new(0) };
}

fn go_on(_: u64) -> Result<()> {
    Ok(())
}

fn asked(words: &str, language: Option<Language>) -> Question {
    question(words, language, &go_on).expect("a question")
}

fn strengths_of(text: &str, words: &str) -> Vec<u8> {
    let mut to = vec![9];
    strengths(text, None, &asked(words, None), &mut to, &go_on).expect("strengths");
    to
}

/// Each line: a text, the words asked for (in quotes: as a phrase), whether it is found, and why.
fn each_case(language: &str, cases: &str) {
    let language = Language::named(language);
    for line in cases.lines() {
        let case: Vec<&str> = line.split('|').map(str::trim).collect();
        let question = asked(case[1], language);
        let phrase = case[1].starts_with('"');
        let found = contains(case[0], language, &question, phrase, &go_on).expect("an answer");
        assert_eq!(found, case[2] == "yes", "{line}");
    }
}

#[test]
fn a_code_is_found_by_itself_and_by_its_pieces_and_by_no_other_code() {
    each_case(
        "english",
        "The printer shows ERR-0042. | err-0042 | yes | upper or lower case
        The printer shows ERR-0042. | ERR-7777 | no | another code
        Order 47110 | 4711 | no | a word counts whole
        Two errors-42 | error | yes | a piece is brought to its stem
        Two errors-42 | error-42 | no | a code is kept as written
        Two mp3s | mp3 | no | a word with a digit is kept as written
        Known, and well | well-known | yes | no digit, so two words
        From 1 to 500 | 1,500 | yes | a comma parts words and joins no code
        From 1 to 500 | 1;500 | yes | a semicolon parts words and joins no code
        See ERR--0042 | ERR-0042 | no | two joiners in a row join no code
        See 0042, err | ERR--0042 | yes | so these are two words
        See ab and ٤٢ | ab-٤٢ | no | a digit of any script makes a code
        See ab’42 | ab'42 | yes | a curly apostrophe is an apostrophe
        They don’t know | don't | yes | a curly apostrophe is an apostrophe",
    );
    for joint in ['-', '_', '.', '\'', '/', ':'] {
        let code = format!("ab{joint}42");
        let words = asked(&code, None).words;
        assert_eq!(words, [&*code], "a code in a question is one word");
        let cases = "see CODE here | CODE | yes | the code
            see CODE here | 42 | yes | its piece
            see ab 42 here | CODE | no | the pieces are not the code";
        each_case("", &cases.replace("CODE", &code));
    }
}

#[test]
fn a_phrase_is_found_only_where_its_words_stand_side_by_side() {
    each_case(
        "",
        r#"jam on the paper | paper jam | yes | both words are there
        only paper | paper jam | no | every word is asked for
        a paper jam | "paper jam" | yes | side by side
        jam on the paper | "paper jam" | no | not side by side
        a very very good day | "very good day" | yes | from the second "very" on
        a very good day | "very very good" | no | "very" stands there once
        please fix ERR-0042 again | "fix ERR-0042 again" | yes | the code at its place
        please fix ERR-0042 again | "fix again" | no | the code stands between
        fix the ERR-0042 again | "fix ERR-0042 again" | no | a word before the code
        fix ERR-0042 once again | "fix ERR-0042 again" | no | a word after the code"#,
    );
}

#[test]
fn a_language_finds_the_forms_of_a_word_and_throws_no_word_out() {
    each_case(
        "english",
        r#"They refunded it | refund | yes | a form of the word
        Two refunds | refunded | yes | a form of the word
        We went home | go | no | the rules are of endings, as in Postgres
        This is not the printer | "not the" | yes | no word is thrown out of a text
        This is a printer | not | no | no word is thrown out of a question
        This is not a printer | the | no | no word is thrown out of a question"#,
    );
    each_case(
        "",
        "They refunded it | refund | no | without a language a word is as written
        nach Krak\u{f3}w | krako\u{301}w | yes | both spellings of the letter look alike
        nach Krako\u{301}w | KRAK\u{d3}W | yes | both spellings of the letter look alike",
    );
}

#[test]
fn long_words_that_differ_only_at_the_end_are_two_words() {
    // 200 bytes each, and how many of them the short form keeps: `ó` has two bytes.
    let accents = format!("a{}b", "\u{f3}".repeat(99));
    for (same, kept) in [("a".repeat(200), 160), (accents, 159)] {
        let accents_apart = same.replace('\u{f3}', "o\u{301}").to_uppercase();
        for spelled in [&same, &accents_apart] {
            let words = asked(spelled, None).words;
            assert_eq!(words, [&*same], "200 bytes in lower case and one spelling");
        }
        let cases = "SAME1 | SAME1 | yes | a long word finds itself
            SAME1 | SAME2 | no | it is another word";
        each_case("", &cases.replace("SAME", &same));
        let words = asked(&format!("{same}1"), None).words;
        let (front, digest) = words[0].split_once(' ').expect("a space");
        assert_eq!(front, &same[..kept], "its first bytes, whole characters");
        let hex = digest.bytes().all(|byte| byte.is_ascii_hexdigit());
        assert!(hex && digest.len() == 32, "16 bytes of digest: {digest}");
    }
    let cases = "192refunded | 192refund | yes | 200 bytes are brought to the stem
        193refunded | 193refund | no | 201 bytes are kept as written";
    let cases = cases.replace("192", &"x".repeat(192));
    each_case("english", &cases.replace("193", &"x".repeat(193)));

    let code = format!("err-{}", "0".repeat(196));
    assert_eq!(asked(&code, None).words, [&*code], "a code of 200 bytes");
    let chain = "err-42-".repeat(43);
    let words = asked(&chain, None).words;
    let whole = |word: &String| word.len() <= 200 && !word.contains(' ');
    assert!(words.iter().all(whole), "a longer one is parted: {words:?}");
    let cases = r#"see CHAINend | CHAINend | yes | a long chain finds itself
        see CHAINend | "see CHAINend" | yes | parted alike in a text and a question
        see CHAINend | end | yes | its last piece
        see CHAINend | CHAINold | no | it is another chain"#;
    each_case("", &cases.replace("CHAIN", &chain));
}

#[test]
fn no_word_finds_nothing() {
    let none = asked("?! ...", None);
    assert!(none.words.is_empty() && none.places.is_empty(), "no word");
    each_case(
        "",
        r#"a text | ?! | no | a question without a word
        a text | "?!" | no | a question without a word
        ?! | text | no | a text without a word"#,
    );
    let fit_of_none = fit(&[], &strengths_of("a text", "?!"));
    assert_eq!(fit_of_none, None, "a question without a word has no fit");
    assert_eq!(strengths_of("?!", "a text"), [0, 0], "0 is: not there");
    assert_eq!(fit(&[1.0, 2.0], &[0, 0]), None, "none of the words, no fit");
}

/// A language, two forms of a word and their stem, from the vocabularies that the Snowball project
/// publishes for its rules. The rules of no other language bring both forms to one stem.
const FORMS: &str = "arabic كتاب الكتاب كتاب
    armenian քաղաք քաղաքներ քաղ
    basque mendi mendiak mendi
    catalan imaginar imaginant imagin
    czech město města měst
    danish kronen kronerne kron
    dutch huis huizen huis
    dutch_porter lichaam lichamelijk licham
    earlymodernenglish give giveth give
    english honest honestly honest
    esperanto nokto noktajn nokt
    estonian raamat raamatud raama
    finnish talo talossa talo
    french cheval chevaux cheval
    german haus häuser haus
    greek δρόμος δρόμοι δρομ
    hindi किताब किताबें किताब
    hungarian könyv könyvek könyv
    indonesian baca membaca baca
    irish bord mbord bord
    italian abbandonare abbandonato abbandon
    lithuanian knyga knygos knyg
    nepali नेता नेताले नेता
    norwegian plan planane plan
    persian شهر شهرهای شهر
    polish klub klubach klub
    porter universe universal univers
    portuguese afirmando afirmação afirm
    romanian casă case cas
    russian важный важная важн
    serbian južne južnih južn
    sesotho motho batho tho
    spanish símbolos simbólico simbol
    swedish häst hästar häst
    tamil வீடு வீடுகள் வீடு
    turkish kitap kitaplar kitap
    ukrainian місто міста міст
    yiddish קינד קינדער קינד";

#[test]
fn each_language_joins_the_forms_of_a_word_by_its_own_rules() {
    for line in FORMS.lines() {
        let case: Vec<&str> = line.split_whitespace().collect();
        let language = Language::named(case[0]);
        assert!(language.is_some(), "{} is a language", case[0]);
        for form in &case[1..3] {
            let words = asked(form, language).words;
            assert_eq!(words, [case[3]], "the rules of {} for {form}", case[0]);
        }
    }
}

#[test]
fn a_reading_is_told_every_byte_and_a_cancel_stops_it() {
    let told = Cell::new(0);
    let count = |bytes| {
        told.set(told.get() + bytes);
        Ok(())
    };
    let cancel_second = |bytes| match told.get() {
        0 => count(bytes),
        _ => count(bytes).and(Err(Error::QueryCanceled)),
    };
    let quota = Quota::for_request(Ceiling::Unlimited);
    let mut held = quota.lease(0, "a test").expect("a lease");
    let word = asked("word", None);
    let words: String = (0..2_000).map(|word| format!("x{word:04}!")).collect();
    for text in [",".repeat(1 << 20), "!".repeat(1 << 20), words] {
        let (all, shown) = (text.len() as u64, &text[..12]);
        each_word(&text, None, &count, &mut |_, _, _| Ok(())).expect("words");
        assert_eq!(told.take(), all, "{shown}: each byte is told, word or not");

        let stopped = |what: &str, end: Result<()>| {
            let canceled = matches!(end, Err(Error::QueryCanceled));
            let early = (1..all).contains(&told.take());
            assert!(canceled && early, "{what} stops within {shown}");
        };
        let end = each_word(&text, None, &cancel_second, &mut |_, _, _| Ok(()));
        stopped("each_word", end);
        let end = question(&text, None, &cancel_second);
        stopped("question", end.map(drop));
        let end = contains(&text, None, &word, false, &cancel_second);
        stopped("contains", end.map(drop));
        let end = strengths(&text, None, &word, &mut Vec::new(), &cancel_second);
        stopped("strengths", end);
        let end = each_strength(&text, None, &cancel_second, &mut held, &mut |_, _| Ok(()));
        stopped("each_strength", end);
    }
}

#[test]
fn a_word_counts_by_how_often_it_stands_in_a_text_and_how_long_the_text_is() {
    let held = |times, filler: &str, others| {
        let text = "jam ".repeat(times) + &filler.repeat(others);
        f64::from(strengths_of(&text, "jam")[0])
    };
    // times / (times + 1.2 * (0.25 + 0.75 * words / 120)), in 255 steps. A code and its two
    // pieces are three words.
    for (times, filler, others, share) in [
        (1, "filler ", 7, 1.0 / 1.36),
        (2, "filler ", 6, 2.0 / 2.36),
        (3, "filler ", 117, 3.0 / 4.2),
        (1, "err-0042 ", 133, 1.0 / 4.3),
    ] {
        let (held, right) = (held(times, filler, others), 255.0 * share);
        let why = format!("{times} and {others} {filler}: {held}, not {right}");
        assert!((held - right).abs() <= 1.0, "{why}");
    }
    assert!(
        held(1, "filler ", 100_000) > 0.0,
        "0 would say it is not there"
    );
}

#[test]
fn a_block_is_told_each_word_once_as_strong_as_a_search_of_the_row_finds_it() {
    let text = "The printer jams, and the printer shows ERR-0042.";
    let quota = Quota::for_request(Ceiling::Unlimited);
    let mut held = quota.lease(0, "a test").expect("a lease");
    let mut told = Vec::new();
    let mut each = |word: &str, strength| {
        told.push((word.to_owned(), strength));
        Ok(())
    };
    each_strength(text, None, &go_on, &mut held, &mut each).expect("strengths");
    told.sort();
    let words = [
        "0042", "and", "err", "err-0042", "jams", "printer", "shows", "the",
    ];
    let found = words.map(|word| (word.to_owned(), strengths_of(text, word)[0]));
    assert_eq!(told, found, "each different word of the text, once");
}

#[test]
fn more_words_and_rarer_ones_fit_better() {
    // Rarity among these three texts: ln(1 + (3 - n + 0.5) / (n + 0.5)) for a word that n have.
    let rarity = |word: &str| match word {
        "kowalski" | "the" => 0.470,
        "printer" | "about" => 0.981,
        _ => 2.079,
    };
    let full = fit(&[1.0], &[255]);
    assert_eq!(full, Some(-1.0), "a word at full strength adds its rarity");
    let words = "Did Kowalski complain about the printer?";
    let rarity: Vec<f64> = asked(words, None).words.iter().map(|w| rarity(w)).collect();
    let of = |text| fit(&rarity, &strengths_of(text, words)).expect("a fit");
    let best = of("Kowalski says the printer jams again");
    assert!(
        best < 0.0,
        "less is better, and a text with a word is below zero"
    );
    let man = of("The man from Kraków is angry about streaks on every page");
    let paid = of("Kowalski paid his invoice");
    for (fit, share) in [(man, 0.73), (paid, 0.25)] {
        let part = fit / best;
        assert!(
            (part - share).abs() < 0.01,
            "{part} of the best, not {share}"
        );
    }
}

#[test]
fn a_text_of_many_words_is_refused_before_it_takes_more_memory_than_allowed() {
    // 10,000 different words. One and its count take more than four bytes.
    let text: String = (10_000..20_000).map(|word| format!("{word} ")).collect();
    let run = |ceiling| {
        let quota = Quota::for_request(ceiling);
        let mut held = quota.lease(0, "a test").expect("a lease");
        let end = each_strength(&text, None, &go_on, &mut held, &mut |_, _| Ok(()));
        (end, quota.peak_bytes(), held.bytes())
    };
    let (end, peak, _) = run(Ceiling::Bytes(40_000));
    let refused = matches!(end, Err(Error::MemoryLimitExceeded { .. }));
    assert!(
        refused && peak <= 40_000,
        "the limit holds: {peak}, {end:?}"
    );
    let (end, peak, kept) = run(Ceiling::Unlimited);
    assert!(
        end.is_ok() && peak > 40_000,
        "its words are charged: {peak}"
    );
    assert_eq!(kept, 0, "and given back at the end");
}
