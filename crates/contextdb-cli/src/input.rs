//! Finds where a SQL statement ends in the text typed or piped so far.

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

/// Looks for the first statement in `text`, as `psql` and `sqlite3` do: a statement ends at the
/// first `;` that is not inside a quoted string, a quoted name, a `--` comment or a `/* */`
/// comment, however many lines it spans.
///
/// Block comments nest, as in PostgreSQL. A `/*` that is not closed yet is [`Scan::Open`]: the next line continues the comment.
pub fn scan(text: &str) -> Scan {
    let mut chars = text.char_indices().peekable();
    let mut blank = true;
    let mut refused = false;
    while let Some((at, c)) = chars.next() {
        let next = chars.peek().map(|(_, next)| *next);
        match c {
            ';' => return Scan::Ends(at + 1),
            '-' if next == Some('-') => {
                chars.by_ref().find(|(_, c)| *c == '\n');
            }
            '/' if next == Some('*') => {
                let (Some(end), too_deep) = contextdb::block_comment(&text[at..]) else {
                    return Scan::Open;
                };
                refused |= too_deep.is_some();
                while chars.next_if(|(i, _)| *i < at + end).is_some() {}
            }
            '\'' | '"' => {
                blank = false;
                // A quote written twice inside its own quotes closes and opens again, which
                // reads the same as staying inside.
                chars.by_ref().find(|(_, close)| *close == c);
            }
            _ => blank &= c.is_whitespace(),
        }
    }
    match blank {
        true if refused => Scan::Ends(text.len()),
        true => Scan::Blank,
        false => Scan::Open,
    }
}
