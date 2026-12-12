//! What the database did, saved: the events a commit saves are `EVENT` records in `data`,
//! numbered from `LAST_EVENT` and written in the commit's own write, so they are there after a
//! kill exactly when the commit is. The oldest give way, never a commit's own: past
//! `EVENT_LOG_MAX`, and for the room a write needs at a full disk limit.

use std::io;
use std::ops::{Bound, RangeBounds};

use super::disk::{EVENT, EVENT_BYTES, LAST_EVENT, OLDEST_EVENT, number};
use redb::ReadableTable as _;

use super::failure::Stored;
use super::{ChangeSet, Key, Read as _, View, record};
use crate::memory::Lease;
use crate::types::{Actor, Error, Event, EventKind, MIB, Moment, Result, TxId, Value};

/// The most bytes of saved events `data` keeps (counted as `EVENT_BYTES` counts them); the
/// oldest are retired past it. A guesstimate: months of commits of a busy store.
/// TODO:user-knobs a store that is audited may want more history, and 0 none.
pub(crate) const EVENT_LOG_MAX: u64 = 64 * MIB;
/// The most saved events one commit retires before a write, or in a setting's commit: each
/// adds at most a page number to the storage library's list of freed pages, so the memory a
/// batch takes is bounded however large its events. A guesstimate; one at the least.
pub(crate) const RETIRE_BATCH_KEYS: u64 = 64;
/// The storage library's page number in memory: two `u32` and a `u8`, aligned to four bytes.
const PAGE_NUMBER: u64 = 12;
/// The storage library's deepest tree (its `MAX_BTREE_DEPTH`), whose path a removal rewrites.
const TREE_DEPTH: u64 = 128;
/// The bytes a saved event's key takes, counted in `EVENT_BYTES` with its value: the `EVENT`
/// tag and the event's 8-byte big-endian number.
pub(crate) const EVENT_KEY_BYTES: u64 = 9;

/// The memory removing `keys` saved events takes in the storage library, a derived bill. It
/// frees at most `n` pages, a leaf and a branch a key and two boundary paths, a page number each
/// in its own list, which holds up to `3n` while it doubles. The transaction's list holds under
/// 4,096 (written out at 4,096, by `checkpoint` after every put) and grows past the 8,192 that
/// `DRAIN_BYTES` charges only when `4,095 + n` is more, to its next power of two.
pub(crate) const fn retire_bill(keys: u64) -> u64 {
    let n = 2 * keys + 2 * TREE_DEPTH;
    let held = 4_095 + n;
    let shared = if held > 8_192 {
        held.next_power_of_two()
    } else {
        0
    };
    PAGE_NUMBER * (3 * n + shared)
}

fn key(id: u64) -> Key {
    Key([&[EVENT][..], &id.to_be_bytes()].concat())
}

/// The layout of an encoded event: its head (its form, kind, moment, actor, which fields it has,
/// and `at`), then the texts it has (action, name, source, origin, error, cause), its
/// commit and depth when it has them, and its detail. The bytes after the head may be one LZ4
/// block instead, after their length; an event succeeded unless it has an error.
const PLAIN: u8 = 1;
const PACKED: u8 = 2;
/// The head's bytes: the form, kind, moment, actor and field flags, one byte each, and the
/// 8-byte `at`.
const HEAD: usize = 13;
const NAME: u8 = 1;
const SOURCE: u8 = 2;
const ORIGIN: u8 = 4;
const ERROR: u8 = 8;
const CAUSE: u8 = 16;
const COMMIT: u8 = 32;
const DEPTH: u8 = 64;

fn put_text(out: &mut impl io::Write, text: &str) -> io::Result<()> {
    out.write_all(&(text.len() as u32).to_le_bytes())?;
    out.write_all(text.as_bytes())
}

/// One value of an event's detail, lent by whoever notes it. `Json` is JSON text already
/// written once; `Value` is a value that holds nothing outside its cell.
pub(crate) enum Field<'a> {
    Int(i64),
    Text(&'a str),
    Json(&'a str),
    Value(Value),
}

impl Field<'_> {
    fn put(&self, out: &mut impl io::Write) {
        match self {
            Field::Int(number) => record::put_value(out, &Value::Int64(*number)),
            Field::Text(text) => record::put_text(out, text),
            Field::Json(text) => record::put_json(out, text),
            Field::Value(value) => record::put_value(out, value),
        }
    }
}

/// What a saved event of this engine can differ in, lent by whoever notes it; it succeeded
/// unless it has an `error`.
pub(crate) struct Fields<'a> {
    pub(crate) kind: EventKind,
    pub(crate) action: &'a str,
    pub(crate) name: Option<&'a str>,
    pub(crate) at: i64,
    pub(crate) moment: Option<Moment>,
    pub(crate) actor: Actor,
    pub(crate) commit: Option<TxId>,
    pub(crate) error: Option<&'a str>,
    pub(crate) detail: &'a [(&'a str, Field<'a>)],
}

/// The bytes [`encode`] writes for `event`, counted as it writes them.
pub(crate) fn encoded_len(event: &Fields<'_>) -> usize {
    let mut len = record::Length(0);
    encode(event, &mut len).expect("counting bytes never fails");
    len.0
}

/// Writes one event's plain bytes: its head, then its action, name and error, its
/// commit, and its detail. It has no source, origin, cause or depth.
pub(crate) fn encode(event: &Fields<'_>, out: &mut impl io::Write) -> io::Result<()> {
    let has = |field: bool, bit: u8| u8::from(field) * bit;
    let fields = has(event.name.is_some(), NAME) | has(event.error.is_some(), ERROR);
    let fields = fields | has(event.commit.is_some(), COMMIT);
    let moment = event.moment.map_or(0, |moment| moment as u8 + 1);
    out.write_all(&[PLAIN, event.kind as u8, moment, event.actor as u8, fields])?;
    out.write_all(&event.at.to_le_bytes())?;
    for text in [Some(event.action), event.name, event.error]
        .into_iter()
        .flatten()
    {
        put_text(out, text)?;
    }
    if let Some(commit) = event.commit {
        out.write_all(&commit.get().to_le_bytes())?;
    }
    out.write_all(&(event.detail.len() as u16).to_le_bytes())?;
    for (key, value) in event.detail {
        put_text(out, key)?;
        value.put(out);
    }
    Ok(())
}

fn take_text<'a>(bytes: &mut &'a [u8]) -> Option<&'a str> {
    let (len, rest) = bytes.split_first_chunk::<4>()?;
    let (text, rest) = rest.split_at_checked(u32::from_le_bytes(*len) as usize)?;
    *bytes = rest;
    std::str::from_utf8(text).ok()
}

/// Puts an event's bytes after its head in one LZ4 block, when they are 256 bytes or more and
/// that saves an eighth, and answers the compressor's room `lease` holds until it is staged.
pub(crate) fn pack(event: &mut Vec<u8>, lease: &mut Lease) -> u64 {
    let len = event.len() - HEAD;
    if len < record::PACK_FROM {
        return 0;
    }
    let front = [&[PACKED][..], &event[1..HEAD], &(len as u32).to_le_bytes()].concat();
    record::squeeze(event, HEAD, &front, lease)
}

/// Reads the event saved as number `id` back, its texts and detail charged to `lease` before
/// they are made, and its packed bytes too while it is read: a refusal is
/// `MemoryLimitExceeded`, and bytes no event was written as are `Ok(None)`.
pub(crate) fn decode(id: u64, bytes: &[u8], lease: &mut Lease) -> Result<Option<Event>> {
    let Some((head, rest)) = bytes.split_at_checked(HEAD) else {
        return Ok(None);
    };
    match (head[0], rest.split_first_chunk::<4>()) {
        (PLAIN, _) => read(id, head, rest, lease),
        (PACKED, Some((len, block))) => {
            let len = u64::from(u32::from_le_bytes(*len));
            let Some(plain) = record::unsqueeze(block, len, |len| lease.grow(len))? else {
                return Ok(None);
            };
            let event = read(id, head, &plain, lease);
            lease.shrink(len);
            event
        }
        _ => Ok(None),
    }
}

fn read(id: u64, head: &[u8], mut rest: &[u8], lease: &mut Lease) -> Result<Option<Event>> {
    let (Some(&kind), Some(&actor)) = (
        EventKind::ALL.get(usize::from(head[1])),
        Actor::ALL.get(usize::from(head[3])),
    ) else {
        return Ok(None);
    };
    let moment = match head[2] {
        0 => None,
        at => match Moment::ALL.get(usize::from(at) - 1) {
            Some(moment) => Some(*moment),
            None => return Ok(None),
        },
    };
    let has = |bit: u8| head[4] & bit != 0;
    let mut texts = [const { None }; 6];
    for (text, bit) in texts
        .iter_mut()
        .zip([0, NAME, SOURCE, ORIGIN, ERROR, CAUSE])
    {
        if bit == 0 || has(bit) {
            let Some(read) = take_text(&mut rest) else {
                return Ok(None);
            };
            lease.grow(read.len() as u64)?;
            *text = Some(read.to_owned());
        }
    }
    let [action, name, source, origin, error, cause] = texts;
    let mut number = |bit: u8, len: usize| {
        let mut number = [0; 8];
        if has(bit) {
            let (bytes, more) = rest.split_at_checked(len)?;
            number[..len].copy_from_slice(bytes);
            rest = more;
        }
        Some(u64::from_le_bytes(number))
    };
    let (Some(commit), Some(depth)) = (number(COMMIT, 8), number(DEPTH, 4)) else {
        return Ok(None);
    };
    let Some((count, more)) = rest.split_first_chunk::<2>() else {
        return Ok(None);
    };
    rest = more;
    let count = u16::from_le_bytes(*count) as usize;
    // Each entry takes at least its key's 4-byte length and a null's 1-byte tag: a count the
    // bytes left cannot hold is damage, found before room is taken for it.
    if rest.len() < count * 5 {
        return Ok(None);
    }
    lease.grow((count * size_of::<(String, Value)>()) as u64)?;
    let mut detail = Vec::with_capacity(count);
    for _ in 0..count {
        let Some(key) = take_text(&mut rest) else {
            return Ok(None);
        };
        lease.grow(key.len() as u64)?;
        let key = key.to_owned();
        let Some(value) = record::read_value(&mut rest, lease)? else {
            return Ok(None);
        };
        detail.push((key, value));
    }
    let (Some(action), true) = (action, rest.is_empty()) else {
        return Ok(None);
    };
    lease.grow(u64::from(id.checked_ilog10().unwrap_or(0)) + 1)?;
    Ok(Some(Event {
        id: id.to_string(),
        at: i64::from_le_bytes(head[5..].try_into().expect("eight bytes")),
        moment,
        kind,
        action,
        name,
        actor,
        source,
        origin,
        commit: has(COMMIT).then_some(TxId(commit)),
        ok: error.is_none(),
        error,
        cause,
        depth: depth as u32,
        detail,
    }))
}

impl View {
    /// Hands `each` the saved `EVENT` records whose numbers are in `range`, newest first when
    /// `newest_first`, until `each` answers false. The bytes are lent from the page cache.
    pub(crate) fn events(
        &self,
        range: impl RangeBounds<u64>,
        newest_first: bool,
        each: &mut dyn FnMut(u64, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let key = |n: &u64| [&[EVENT][..], &n.to_be_bytes()].concat();
        let from = match range.start_bound() {
            Bound::Included(n) => Bound::Included(key(n)),
            Bound::Excluded(n) => Bound::Excluded(key(n)),
            Bound::Unbounded => Bound::Included(vec![EVENT]),
        };
        let to = match range.end_bound() {
            Bound::Included(n) => Bound::Included(key(n)),
            Bound::Excluded(n) => Bound::Excluded(key(n)),
            Bound::Unbounded => Bound::Excluded(vec![EVENT + 1]),
        };
        let range = (
            from.as_ref().map(Vec::as_slice),
            to.as_ref().map(Vec::as_slice),
        );
        let number = |key: &[u8]| key.get(1..).and_then(|n| n.try_into().ok());
        let damaged = || self.damaged("an invalid event key");
        if !newest_first {
            return self.deliveries(range, &mut |key, value| {
                each(
                    number(key).map(u64::from_be_bytes).ok_or_else(damaged)?,
                    value,
                )
            });
        }
        for record in self.told(self.moment.vectors.range(range))?.rev() {
            let (key, value) = self.told(record)?;
            let number = number(key.value())
                .map(u64::from_be_bytes)
                .ok_or_else(damaged)?;
            if !each(number, value.value())? {
                break;
            }
        }
        Ok(())
    }
}

impl View {
    /// The saved events' interval and bill: the oldest kept, the newest ever, and the bytes of
    /// those kept.
    pub(crate) fn saved_events(&self) -> Result<(u64, u64, u64)> {
        let at = |n| self.number(n);
        Ok((at(OLDEST_EVENT)?, at(LAST_EVENT)?, at(EVENT_BYTES)?))
    }
}

/// The hint of a write refused for room that retiring every saved event cannot make fit.
pub(crate) const NEVER_FITS: &str =
    "the write needs more room than retiring every saved event makes; raise the disk limit";

impl ChangeSet {
    /// Tells a refusal for room what the saved events can do for it, and answers `error` with
    /// that hint. While a reader of `data` holds back freed pages, the refusal names that reader.
    /// It is `NEVER_FITS` when the bytes of a large value left unwritten take more pages than
    /// every page the saved events can hold: their leaves are at least half full, under one
    /// branch more. Any other refusal keeps in `short` the pages it missed: those of the value
    /// left unwritten, or twice its staged bytes' pages.
    pub(super) fn refused(&mut self, data: &redb::Database, mut error: Error) -> Error {
        let rest = std::mem::take(&mut self.unwritten).div_ceil(super::PAGE_BYTES);
        let events = self.first().saved_events();
        let held = events.map(|(.., bytes)| 2 * bytes.div_ceil(super::PAGE_BYTES) + 1);
        if let Error::DiskLimitExceeded { hint, .. } = &mut error {
            let staged: u64 = self.calls.iter().map(|(_, bytes)| bytes).sum();
            match held {
                _ if super::space::readers_hold(data) => *hint = super::READERS,
                Ok(held) if rest > held => *hint = NEVER_FITS,
                Ok(_) => self.short = rest.max(2 * staged.div_ceil(super::PAGE_BYTES)).max(1),
                Err(_) => {}
            }
        }
        error
    }

    /// Retires the oldest saved events from before this commit's own, none newer than `last`,
    /// until those kept take at most `keep` bytes or `keys` of them have gone: one range the
    /// commit removes, whatever its length, with the storage library's memory for it charged
    /// first. Answers whether any went.
    pub(crate) fn stage_event_retirement(
        &mut self,
        keep: u64,
        keys: u64,
        last: u64,
    ) -> Result<bool> {
        let staged = self.vectors.range(key(0)..=key(u64::MAX));
        let staged: u64 = staged
            .flat_map(|(_, v)| v)
            .map(|v| EVENT_KEY_BYTES + v.len() as u64)
            .sum();
        let (oldest, _, kept) = self.base.saved_events()?;
        let (range, mut gone) = self.retiring.clone().unwrap_or((oldest..oldest, 0));
        let (mut bytes, mut count, mut to) = (kept + staged - gone, 0, range.end);
        let until = self.first().number(LAST_EVENT)?.min(last) + 1;
        self.base
            .events(range.end..until, false, &mut |id, value| {
                if bytes <= keep || count == keys {
                    return Ok(false);
                }
                let bill = EVENT_KEY_BYTES + value.len() as u64;
                (bytes, gone, count, to) = (bytes - bill, gone + bill, count + 1, id + 1);
                Ok(true)
            })?;
        if count > 0 {
            self.write_room(retire_bill(count))?;
            self.retiring = Some((range.start..to, gone));
        }
        Ok(count > 0)
    }
}

/// Writes what a commit does to the saved events: removes the range it retires, and keeps
/// `OLDEST_EVENT` and `EVENT_BYTES` the interval and bill of those left with its own.
pub(super) fn settle(
    vectors: &mut redb::Table<&[u8], &[u8]>,
    numbers: &mut redb::Table<u64, u64>,
    changes: &mut ChangeSet,
) -> Stored<()> {
    let staged = changes.vectors.range(key(0)..=key(u64::MAX));
    let mut staged = staged.filter_map(|(k, v)| Some((k, v.as_ref()?)));
    let first = staged.next();
    let first_id = first.map(|(k, _)| u64::from_be_bytes(k.0[1..].try_into().expect("8 bytes")));
    let added: u64 = first
        .into_iter()
        .chain(staged)
        .map(|(_, v)| EVENT_KEY_BYTES + v.len() as u64)
        .sum();
    let retiring = changes.retiring.take();
    if first_id.is_none() && retiring.is_none() {
        return Ok(());
    }
    let (mut oldest, mut bytes) = (
        number(numbers, OLDEST_EVENT)?,
        number(numbers, EVENT_BYTES)?,
    );
    if let Some((range, gone)) = retiring {
        let (from, to) = (key(range.start), key(range.end));
        vectors.retain_in(from.0.as_slice()..to.0.as_slice(), |_, _| false)?;
        (oldest, bytes) = (range.end, bytes.saturating_sub(gone));
    }
    if bytes == 0 {
        oldest = first_id.unwrap_or(oldest);
    }
    numbers.insert_discard(OLDEST_EVENT, oldest)?;
    numbers.insert_discard(EVENT_BYTES, bytes + added)?;
    Ok(())
}
