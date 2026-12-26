//! Staged records laid over stored ones, in key order.
use super::*;

/// The staged records of one table or index inside a span, in key order or, `back`, the reverse.
pub(super) fn staged_in<C>(
    staged: &Staged<C>,
    id: u32,
    (start, end): Span,
    back: bool,
) -> Box<dyn Iterator<Item = (&Key, &C)> + '_> {
    let records = staged.get(&id);
    let records = records.map(|records| records.range(Key(start)..Key(end)));
    let records = records.into_iter().flatten();
    if back {
        Box::new(records.rev())
    } else {
        Box::new(records)
    }
}

/// Stored records with a transaction's staged changes laid over them, in key order or, `back`,
/// both given and merged from the last key down: `laid` gives what a key holds from its stored
/// record, if any, and its staged change, and a key it gives nothing for is hidden.
pub(super) fn overlay<'a, T: 'a, C: 'a>(
    stored: impl Iterator<Item = Result<(Key, T)>> + 'a,
    staged: impl Iterator<Item = (&'a Key, C)> + 'a,
    back: bool,
    mut laid: impl FnMut(Option<T>, C) -> Result<Option<T>> + 'a,
) -> Box<dyn Iterator<Item = Result<(Key, T)>> + 'a> {
    let (mut stored, mut staged) = (stored.peekable(), staged.peekable());
    Box::new(std::iter::from_fn(move || {
        loop {
            let stored_is = match (stored.peek(), staged.peek()) {
                (None, None) => return None,
                (Some(Ok((key, _))), Some((staged_key, _))) if back => {
                    key.cmp(staged_key).reverse()
                }
                (Some(Ok((key, _))), Some((staged_key, _))) => key.cmp(staged_key),
                // A failed read, or nothing staged from here on.
                (Some(_), _) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
            };
            let before = match stored_is {
                Ordering::Less => return stored.next(),
                Ordering::Equal => stored.next()?.ok().map(|(_, record)| record),
                Ordering::Greater => None,
            };
            let (key, change) = staged.next()?;
            match laid(before, change) {
                Ok(Some(record)) => return Some(Ok((key.clone(), record))),
                Err(error) => return Some(Err(error)),
                Ok(None) => {}
            }
        }
    }))
}
