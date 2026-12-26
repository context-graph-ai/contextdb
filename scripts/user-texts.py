#!/usr/bin/env python3
"""Fails for each sentence that a user could read and that stands outside `user_texts.rs`.

    python3 scripts/user-texts.py

It reads every string of the library's and the shell's shipped code, not of comments and tests:

  * four lower-case words in a row are a sentence, and a `{gap}` is a word. What a developer reads
    is left out (`expect`, `unreachable!`, `assert!`, `reason =`, `must_use =`), and so are the
    names of steps that are given to `lease`;
  * two words are enough inside what makes an error, such as `Error::X { .. }`;
  * the functions that took a sentence for an error have no successor, and the shell prints to
    the error stream only through `Output`.

It tries its rules on the cases at its end first, and fails when one of them is not told.
"""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent / "crates"
# Each is no sentence for a user, or is one that has to stand where it is.
ALLOWED = {
    ("contextdb/src/types/store_format.rs", "contextdb store format {number} marked by contextdb {release}"),
    ("contextdb/src/types/principal.rs", " (on behalf of {subject})"),
    ("contextdb/src/reader/writer_sock.rs", "writer request"),
    ("contextdb/src/settings.rs", "{verb} {name}"),
    ("contextdb/src/sql/parser/select.rs", "{other} JOIN"),
}
TOKEN = re.compile(
    r"""(?P<skip>//[^\n]*|'(?:\\(?:x..|u\{[^}]*\}|.)|[^\\'])'|\s+)
      | (?P<block>/\*)
      | b?r(?P<hash>\#*)"(?P<raw>.*?)"(?P=hash)
      | b?"(?P<text>(?:[^"\\]|\\.)*)"
      | (?P<word>(?:\w+::)*\w+!?)
      | (?P<mark>.)""",
    re.X | re.S,
)
WORD = r"(?:[a-z][a-z'-]*|\{[^{}]*\})"
SENTENCE = re.compile(rf"(?<![\w{{}}]){WORD}(?:[,;:]?\s+{WORD}){{3}}(?![\w{{}}])")
FOR_DEVELOPERS = {
    "expect", "unreachable!", "assert!", "assert_eq!", "assert_ne!", "debug_assert!",
    "debug_assert_eq!", "lease", "peak_lease",
}
MAKES_AN_ERROR = re.compile(
    r"(?:.*::)?(?:(?:Error|Damage|Refusal|Notice|DiskHelp|MemoryHelp|Takes)::[A-Z]\w*"
    r"|Diagnostic|Error::invalid_value|io::Error::(?:other|new))"
)
TOOK_A_SENTENCE = {"invalid", "not_supported", "not_carried", "plan_error"}


def sentences(code, shell=False):
    """Each string or call in `code` that the rules refuse, with the place it begins at."""
    at, words, open_, found = 0, ["", ""], [], []
    while at < len(code):
        token = TOKEN.match(code, at)
        start, at = at, token.end()
        kind = token.lastgroup
        if kind == "skip":
            continue
        if kind == "block":
            depth = 1
            while depth:
                step = re.compile(r"/\*|\*/").search(code, at)
                depth, at = depth + (1 if step[0] == "/*" else -1), step.end()
            continue
        if kind == "word":
            word = token["word"]
            if word in ("eprintln!", "eprint!") and shell:
                found.append((start, word))
            took = word in TOOK_A_SENTENCE and (word != "invalid" or words[1] == "fn")
            if took and code[at : at + 1] == "(":
                found.append((start, word))
            words = [words[1], word]
        elif kind == "mark":
            mark = token["mark"]
            if mark in "([{":
                open_.append(words[1])
            elif mark in ")]}" and open_:
                open_.pop()
            words = [words[1], mark]
        else:
            text = token["raw"]
            if text is None:
                text = re.sub(r"\\\n\s*|\\n", " ", token["text"])
            called = {name.rpartition("::")[2] for name in open_}
            if called & FOR_DEVELOPERS or words in (["reason", "="], ["must_use", "="]):
                pass
            elif SENTENCE.search(text) or (
                any(MAKES_AN_ERROR.fullmatch(name) for name in open_)
                and re.search(r"\S\s+\S", text)
                and re.search(r"[a-z]", text)
            ):
                found.append((start, text))
            words = ["", ""]
    return found


CASES = {
    'let said = "drop the index first"; Err(said)': 1,
    'let said = r#"drop the "index" first of all things"#;': 1,
    'say("drop \\\n   the index \\\n   first");': 1,
    'format!("{table} has {n} rows")': 1,
    'Error::NotSupported { what: "FULL JOIN".into() }': 0,
    'Error::NotSupported { what: "a FULL JOIN".into() }': 1,
    'fn missing(name: &str) -> Refusal { Refusal::Missing { what: format!("table {name}") } }': 1,
    'io::Error::other("no room")': 1,
    'fn invalid(text: &str) {}': 1,
    'let invalid = |id| id == 0; if invalid(next) {}': 0,
    'x.expect("a table that was checked before"); // drop the index first': 0,
    'quota.lease(bytes, "rows of the removed parent")?': 0,
    '#[allow(clippy::panic, reason = "the one place that does it")]': 0,
    'Error::TableNotFound { .. } => "table_not_found", \'"\' => "no index"': 0,
}


def main():
    wrong = [code for code, count in CASES.items() if len(sentences(code)) != count]
    wrong += [] if sentences('eprintln!("x")', shell=True) else ["eprintln!"]
    for code in wrong:
        print(f"this check does not judge as it should: {code}")
    failed = bool(wrong)
    for crate in ("contextdb", "contextdb-cli"):
        for path in sorted((ROOT / crate / "src").resolve(strict=True).rglob("*.rs")):
            name = path.relative_to(ROOT).as_posix()
            if path.name in ("tests.rs", "user_texts.rs") or "/tests/" in name:
                continue
            code = path.read_text()
            for at, text in sentences(code, shell=crate == "contextdb-cli"):
                if (name, text) not in ALLOWED:
                    failed = True
                    print(f"crates/{name}:{code.count(chr(10), 0, at) + 1}: {text}")
    if failed:
        print("a text for a user stands in user_texts.rs, once, and is named here")
    sys.exit(failed)


if __name__ == "__main__":
    main()
