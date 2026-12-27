//! Finds where a SQL statement ends in the text typed or piped so far.
use contextdb::BlockComment;

/// What the text gathered so far holds.
#[derive(Debug, PartialEq, Eq)]
pub enum Scan {
    /// A whole statement: the text up to this byte offset, which is just past its `;`. A comment
    /// that holds others too deep is one too when it stands alone, so that SQL refuses it.
    Ends(usize),
    /// The start of a statement that the next line continues.
    Open,
    /// Nothing but spaces and closed comments: no statement has begun.
    Blank,
}

/// Looks for the first statement in a text that comes line by line, as `psql` and `sqlite3` do: a
/// statement ends at the first `;` that is not inside a quoted string, a quoted name, a `--`
/// comment or a `/* */` comment, however many lines it spans. Block comments nest, as in
/// PostgreSQL. What was read is not read again.
#[derive(Default)]
pub struct Scanner {
    /// How far the text is read.
    at: usize,
    /// Whether a word or a quote stands there, and a comment that holds others too deep.
    begun: bool,
    refused: bool,
    inside: Inside,
}

/// What the text is in the middle of, where a line ends.
#[derive(Default)]
enum Inside {
    #[default]
    Statement,
    Quotes(char),
    Comment(BlockComment),
}

impl Scanner {
    /// Reads on in `text`, which is the text of the last call with whole lines behind it.
    pub fn scan(&mut self, text: &str) -> Scan {
        while let Some(c) = text[self.at..].chars().next() {
            let rest = &text[self.at..];
            // ONE of these three
            let end = match &mut self.inside {
                Inside::Quotes(quote) => rest.find(*quote).map(|at| at + 1),
                Inside::Comment(comment) => comment.end_in(rest),
                Inside::Statement => {
                    self.at += c.len_utf8();
                    match c {
                        ';' => return Scan::Ends(self.at),
                        '-' if rest.starts_with("--") => {
                            self.at += rest.find('\n').unwrap_or(rest.len() - 1);
                        }
                        '/' if rest.starts_with("/*") => {
                            self.at -= 1;
                            self.inside = Inside::Comment(BlockComment::default());
                        }
                        // A quote written twice inside its own quotes closes and opens again,
                        // which reads the same as staying inside.
                        '\'' | '"' => (self.begun, self.inside) = (true, Inside::Quotes(c)),
                        _ => self.begun |= !c.is_whitespace(),
                    }
                    continue;
                }
            };
            let Some(end) = end else {
                self.at = text.len();
                return Scan::Open;
            };
            self.at += end;
            if let Inside::Comment(comment) = std::mem::take(&mut self.inside) {
                self.refused |= comment.too_deep().is_some();
            }
        }
        match (&self.inside, self.begun) {
            (Inside::Statement, false) if self.refused => Scan::Ends(text.len()),
            (Inside::Statement, false) => Scan::Blank,
            _ => Scan::Open,
        }
    }
}
