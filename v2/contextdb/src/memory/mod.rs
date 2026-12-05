//! Memory quotas, page cache sizing, and lease accounting.
//!
//! # One quota per session
//! contextdb does not allocate on another part's behalf. It counts what parts declare they are
//! about to take, and refuses with `MemoryLimitExceeded` before the allocation happens.
//!
//! Every open session operates under one [`Quota`]: a limit, the [`Ceiling`], and a count of the
//! bytes in use against it. A writer and every handle cloned from it share one quota; each read
//! session has its own. The quota is a single pot split between:
//! - **Page cache:** 4 KiB file pages held in memory for rows, index entries, and vector blocks.
//! - **Plan cache:** Prepared statement plans (1 to 8 MiB).
//! - **Base cushion:** 1 MiB set aside at open. It pays for the separate small quota that
//!   [`Quota::standing`] gives, which fixed things that hold no lease of their own draw on.
//! - **Storage bookkeeping:** Page maps for a writer (768 KiB per started 4 GiB of file) or
//!   check room for a reader.
//! - **Working memory:** Dynamic query execution (sorts, joins, vector candidate lists).
//!
//! # The life of a session's memory
//!
//! 1. **Open (`ensure_ceiling_covers_baseline`):**
//!    The session's [`MemoryLimit`] is resolved to a [`Ceiling`] ([`reader_ceiling`],
//!    [`writer_ceiling`]). [`writer_page_cache_bytes`] or [`reader_page_cache_bytes`] sizes the
//!    page cache, [`StartupBaseline`] adds the four fixed amounts, and
//!    [`ensure_ceiling_covers_baseline`] refuses the open when a numeric ceiling is below them,
//!    before the data file is opened. The page cache keeps its size for the life of the open
//!    store.
//!
//! 2. **Running (`Lease`, `PeakLease`):**
//!    A statement counts into a child of the session's quota ([`Quota::for_statement`]), which
//!    has no limit of its own: every byte it takes is also counted against the session, whose
//!    limit is the one that says no, and the child reports what that one statement used. Memory
//!    that grows with data holds a [`Lease`], grown before the data grows; a pass over values
//!    holds a [`PeakLease`] that grows only to its largest item. A request that would cross the
//!    ceiling fails cleanly and committed data stays intact. Answers returned to users are
//!    wrapped in [`Owned`], holding their lease until the host drops them.
//!
//! 3. **`SET MEMORY_LIMIT`:**
//!    Moves the ceiling at once, refusing one below what is in use, and for a session opened
//!    with a limit, one above that limit. It cannot shrink or grow the page cache or the plan
//!    cache: both keep their open-time sizes until the store is opened again.
//!
//! 4. **Close:**
//!    Every lease gives its bytes back when it is dropped, so when the session's handles, its
//!    statements and the answers it handed out are gone, everything it took is given back.

use std::collections::{BinaryHeap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use crate::types::{Ceiling, Error, MemoryLimit, Result};

/// How many bytes of page cache a writer session reserves from its memory limit.
///
/// A session's memory limit is one shared quota, split between the store's page cache
/// and working memory (sorts, vector candidates, and change sets). The page cache size
/// is fixed for the lifetime of the open store because the storage library fixes its
/// cache when the data file is opened.
///
/// Writers cannot customize their cache proportion: they receive a fixed quarter (25%)
/// of a declared byte ceiling, with an 8 MiB floor. Uncapped and default sessions
/// take the 8 MiB minimum.
pub(crate) fn writer_page_cache_bytes(limit: MemoryLimit) -> u64 {
    match limit {
        MemoryLimit::Bytes(b) => (b / 4).max(8 << 20),
        MemoryLimit::Default | MemoryLimit::Unlimited => 8 << 20,
    }
}

/// The default memory ceiling for a read session when [`MemoryLimit::Default`] is given.
pub(crate) const READER_DEFAULT_MEMORY: u64 = 16 << 20;

/// A read session's ceiling. "You choose" is 16 MiB.
pub(crate) const fn reader_ceiling(limit: MemoryLimit) -> Ceiling {
    match limit {
        MemoryLimit::Default => Ceiling::Bytes(READER_DEFAULT_MEMORY),
        MemoryLimit::Bytes(bytes) => Ceiling::Bytes(bytes),
        MemoryLimit::Unlimited => Ceiling::Unlimited,
    }
}

/// A writer's ceiling. "You choose" is the machine's default, which the caller supplies.
pub(crate) fn writer_ceiling(limit: MemoryLimit, machine_default: impl FnOnce() -> u64) -> Ceiling {
    match limit {
        MemoryLimit::Default => Ceiling::Bytes(machine_default()),
        MemoryLimit::Bytes(bytes) => Ceiling::Bytes(bytes),
        MemoryLimit::Unlimited => Ceiling::Unlimited,
    }
}

/// How many bytes of page cache a read session reserves from its memory limit.
///
/// Unlike writers, readers may tune their page cache proportion via `ReadLimits::cache_share`
/// (0 to 100 percent) to trade file cache capacity against query working memory:
/// - `Some(0)`: Disables the page cache entirely (0 bytes), maximizing working memory.
/// - `Some(p)` under a byte ceiling: Allocates exactly `p%` of the declared limit.
/// - `None` under a byte ceiling: Uses the default quarter (25%), never less than 8 MiB.
/// - Unlimited sessions: Receive the 8 MiB floor (unless share is `Some(0)`).
///
/// A `Default` limit is resolved by [`reader_ceiling`] (16 MiB) before it reaches here.
pub(crate) fn reader_page_cache_bytes(ceiling: Ceiling, share: Option<u64>) -> u64 {
    match (ceiling, share) {
        (_, Some(0)) => 0,
        (Ceiling::Bytes(b), Some(p)) => b / 100 * p + b % 100 * p / 100,
        (Ceiling::Bytes(b), None) => (b / 4).max(8 << 20),
        (Ceiling::Unlimited, _) => 8 << 20,
    }
}

#[cfg(test)]
mod tests;

/// Bytes every quota sets aside for small fixed allocations. Data-sized work holds its own
/// lease. The figure is guarded by the test that counts every byte the engine takes
/// (`tests/memory_ceiling.rs`).
const BASE_CUSHION_BYTES: u64 = 1 << 20;

/// Memory for the cache of prepared statements: a thirty-second of a numeric limit, between
/// 1 and 8 MiB, and 1 MiB with no number.
pub(crate) fn statement_plan_cache_bytes(limit: Option<u64>) -> u64 {
    limit.map_or(1 << 20, |bytes| (bytes / 32).clamp(1 << 20, 8 << 20))
}

/// The four fixed amounts a session sets aside when it opens. A price check, not the payment:
/// the quota takes the cushion, the store its page cache and bookkeeping, and the statement
/// cache its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StartupBaseline {
    pub(crate) base_cushion_bytes: u64,
    pub(crate) page_cache_bytes: u64,
    pub(crate) plan_cache_bytes: u64,
    pub(crate) storage_bookkeeping_bytes: u64,
}

impl StartupBaseline {
    pub(crate) const fn new(
        plan_cache_bytes: u64,
        page_cache_bytes: u64,
        storage_bookkeeping_bytes: u64,
    ) -> Self {
        Self {
            base_cushion_bytes: BASE_CUSHION_BYTES,
            page_cache_bytes,
            plan_cache_bytes,
            storage_bookkeeping_bytes,
        }
    }

    /// The four added together, saturating rather than overflowing.
    pub(crate) const fn total_bytes(&self) -> u64 {
        self.base_cushion_bytes
            .saturating_add(self.page_cache_bytes)
            .saturating_add(self.plan_cache_bytes)
            .saturating_add(self.storage_bookkeeping_bytes)
    }
}

/// Refuses the open when a numeric ceiling is below the baseline's total, naming that total.
pub(crate) fn ensure_ceiling_covers_baseline(
    ceiling: Ceiling,
    baseline: &StartupBaseline,
) -> Result<()> {
    let Ceiling::Bytes(limit) = ceiling else {
        return Ok(());
    };
    let required = baseline.total_bytes();
    if limit < required {
        return Err(refused("open", required, limit, limit));
    }
    Ok(())
}

/// A writer's "you choose" limit: a quarter of the memory the process may use, never below
/// `minimum`, and 2 GiB where that is unknown.
pub(crate) fn default_writer_memory_limit_bytes(allowed: Option<u64>, minimum: u64) -> u64 {
    allowed.map_or(2 << 30, |bytes| (bytes / 4).max(minimum))
}

/// How "no ceiling" is kept: a limit that no count of bytes can pass.
const NO_CEILING: u64 = u64::MAX;

/// The declared memory limit of one open store, and how much of it is spoken for.
///
/// Every figure is in bytes. One quota belongs to one writer or one reading session, and
/// cloning gives another handle to the same quota. A writer takes its remembered ceiling
/// or the machine default; a reader takes the one its open names, or 16 MiB. With
/// [`Ceiling::Unlimited`] there is no ceiling, and what is reserved is still counted.
///
/// Three kinds of memory are counted against it: small fixed things, covered by a cushion
/// of 1 MiB set aside in [`Quota::new`]; fixed caches reserved once at open; and everything
/// that grows with data, which must hold a [`Lease`]. The page cache is a quarter of
/// a declared limit, at least 8 MiB; the plan cache is a thirty-second, between 1 and 8 MiB.
/// Without a declared limit both take their minima. A limit below an open's [`StartupBaseline`] is
/// refused with `MemoryLimitExceeded`, naming that floor.
#[derive(Clone)]
pub(crate) struct Quota {
    counts: Arc<Counts>,
}

/// What the handles of one quota share.
///
/// Every read and write of the two numbers is sequentially consistent, because the limit and
/// the count are judged together: a lease counts its bytes and then looks at the limit
/// again, a change of the limit publishes it and then looks at the count again, and so one of
/// the two always sees the other.
struct Counts {
    /// The limit in bytes, `NO_CEILING` when none is declared.
    limit: AtomicU64,
    /// Bytes spoken for, to the byte.
    used: AtomicU64,
    /// Highest successful total charge since this quota's measurement began.
    peak: AtomicU64,
    /// Bytes held outside this transaction when its statement began; zero for reads.
    outside: AtomicU64,
    /// A statement charges its handle through the same admission gate.
    parent: Option<Quota>,
    /// Held while the limit changes, so that one change is settled before the next begins.
    /// Asking for memory and giving it back never take it.
    changing_limit: Mutex<()>,
    /// The opening cushion as standing memory draws on it, before it asks for fresh room.
    standing: OnceLock<Quota>,
}

impl Quota {
    /// A quota under this ceiling.
    ///
    /// Refuses with `MemoryLimitExceeded` a limit too small to hold the base cushion.
    pub(crate) fn new(ceiling: Ceiling) -> Result<Quota> {
        let quota = Self::empty(ceiling, None);
        quota.take(BASE_CUSHION_BYTES, "open")?;
        Ok(quota)
    }

    fn empty(ceiling: Ceiling, parent: Option<Quota>) -> Quota {
        Quota {
            counts: Arc::new(Counts {
                limit: AtomicU64::new(ceiling.bytes().unwrap_or(NO_CEILING)),
                used: AtomicU64::new(0),
                peak: AtomicU64::new(0),
                outside: AtomicU64::new(0),
                parent,
                changing_limit: Mutex::new(()),
                standing: OnceLock::new(),
            }),
        }
    }

    pub(crate) fn session(&self) -> &Quota {
        self.counts.parent.as_ref().map_or(self, Quota::session)
    }

    /// What standing memory, such as the shared newest view, draws on before fresh room.
    pub(crate) fn standing(&self) -> &Quota {
        (self.counts.standing).get_or_init(|| Self::empty(Ceiling::Bytes(BASE_CUSHION_BYTES), None))
    }

    /// A statement shares its handle's ceiling, without a second base cushion.
    pub(crate) fn for_statement(&self) -> Quota {
        Self::empty(Ceiling::Unlimited, Some(self.clone()))
    }

    pub(crate) fn peak_bytes(&self) -> u64 {
        self.counts.outside.load(SeqCst) + self.counts.peak.load(SeqCst)
    }

    /// A write adds the handle's other leases at entry to its own high-water.
    pub(crate) fn reset_peak(&self, outside: u64) {
        self.counts.outside.store(outside, SeqCst);
        self.counts.peak.store(self.used(), SeqCst);
    }

    /// Asks for `bytes` before they are allocated.
    ///
    /// Refuses with `MemoryLimitExceeded`, naming `operation`, when the bytes would pass the
    /// limit; nothing is counted on refusal. Never waits and never allocates: it costs a few
    /// atomic operations, so it is cheap enough to call per row but is meant to be called per
    /// batch.
    pub(crate) fn lease(&self, bytes: u64, operation: &'static str) -> Result<Lease> {
        self.take(bytes, operation)?;
        Ok(Lease {
            quota: self.clone(),
            bytes,
            operation,
        })
    }

    /// A high-water cover kept for one pass through values.
    pub(crate) fn peak_lease(&self, operation: &'static str) -> Result<PeakLease> {
        Ok(PeakLease(self.lease(0, operation)?))
    }

    /// The limit in force.
    pub(crate) fn ceiling(&self) -> Ceiling {
        match self.counts.limit.load(SeqCst) {
            NO_CEILING => Ceiling::Unlimited,
            limit => Ceiling::Bytes(limit),
        }
    }

    /// Bytes spoken for now: the cache, the cushion and every live lease.
    pub(crate) fn used(&self) -> u64 {
        self.counts.used.load(SeqCst)
    }

    /// Changes the limit. Refuses a limit below what is already spoken for.
    /// A charge racing a decrease may be refused even if it fit the previous limit.
    pub(crate) fn set_ceiling(&self, ceiling: Ceiling) -> Result<()> {
        let counts = &*self.counts;
        let new = ceiling.bytes().unwrap_or(NO_CEILING);
        // The lock guards no data, so a holder that panicked left nothing half done.
        let _one_change_at_a_time = counts
            .changing_limit
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let old = counts.limit.load(SeqCst);
        let mut used = counts.used.load(SeqCst);
        if used <= new {
            counts.limit.store(new, SeqCst);
            // Bytes granted against the old limit since the look above are counted by now;
            // bytes counted from here on are judged against the new limit.
            used = counts.used.load(SeqCst);
            if used <= new {
                return Ok(());
            }
            counts.limit.store(old, SeqCst);
        }
        Err(refused("set_limit", used, new, new))
    }

    /// Restores a stored setting under the writer's commit lock; live charges are retained.
    pub(crate) fn restore_ceiling(&self, ceiling: Ceiling) {
        self.counts
            .limit
            .store(ceiling.bytes().unwrap_or(NO_CEILING), SeqCst);
    }

    /// Counts `bytes` as spoken for, or refuses and counts nothing.
    ///
    /// With no ceiling the only request refused is one that would carry the count past what a
    /// `u64` holds, which no machine has.
    fn take(&self, bytes: u64, operation: &'static str) -> Result<()> {
        let counts = &*self.counts;
        let mut used = counts.used.load(SeqCst);
        loop {
            let limit = counts.limit.load(SeqCst);
            let available = limit.saturating_sub(used);
            if bytes > available {
                return Err(refused(operation, bytes, available, limit));
            }
            match counts
                .used
                .compare_exchange_weak(used, used + bytes, SeqCst, SeqCst)
            {
                Ok(_) if counts.limit.load(SeqCst) == limit => {
                    if let Some(parent) = &counts.parent
                        && let Err(refused) = parent.take(bytes, operation)
                    {
                        counts.used.fetch_sub(bytes, SeqCst);
                        return Err(refused);
                    }
                    counts.peak.fetch_max(used + bytes, SeqCst);
                    return Ok(());
                }
                // The limit changed between the look and the count: uncount, and ask again.
                Ok(_) => used = counts.used.fetch_sub(bytes, SeqCst) - bytes,
                Err(now) => used = now,
            }
        }
    }

    fn give_back(&self, bytes: u64) {
        self.counts.used.fetch_sub(bytes, SeqCst);
        if let Some(parent) = &self.counts.parent {
            parent.give_back(bytes);
        }
    }
}

/// The refusal of this part. Its labels are fixed words, so making it allocates nothing.
fn refused(operation: &'static str, requested: u64, available: u64, limit: u64) -> Error {
    Error::MemoryLimitExceeded {
        subsystem: "memory",
        operation,
        requested_bytes: requested,
        available_bytes: available,
        limit_bytes: limit,
        hint: "select or write less at once, or raise the limit with SET MEMORY_LIMIT or the \
               memory_limit open option",
    }
}

/// Bytes a caller was granted and has not given back.
///
/// The holder of memory that grows with data (a result, a sort, a transaction's changes) keeps
/// one of these beside the container and grows it before the container grows. Dropping it
/// gives everything back.
pub(crate) struct Lease {
    quota: Quota,
    bytes: u64,
    /// What the holder is doing, as a refusal to grow names it.
    operation: &'static str,
}

impl Lease {
    pub(crate) fn peak_lease(&self) -> PeakLease {
        PeakLease(self.quota.lease(0, self.operation).unwrap())
    }

    /// Makes room for one more entry in a list that has no place left: the list is made again
    /// with as many more, and never past `most` entries, the bytes of the new one taken from
    /// `self` before it is made and those of the old one given back once it is gone. What an
    /// entry points at is the caller's to take.
    pub(crate) fn room<T>(&mut self, list: &mut impl Grows<T>, most: usize) -> Result<()> {
        if list.len() == list.capacity() {
            let more = list.capacity().max(4).min(most - list.len());
            self.grow(((list.len() + more) * size_of::<T>()) as u64)?;
            list.reserve_exact(more);
            self.shrink((list.len() * size_of::<T>()) as u64);
        }
        Ok(())
    }

    /// Asks for `bytes` more. On refusal the lease keeps what it had.
    pub(crate) fn grow(&mut self, bytes: u64) -> Result<()> {
        self.quota.take(bytes, self.operation)?;
        self.bytes += bytes;
        Ok(())
    }

    /// Gives `bytes` back early, or everything held if that is less.
    pub(crate) fn shrink(&mut self, bytes: u64) {
        let bytes = bytes.min(self.bytes);
        self.quota.give_back(bytes);
        self.bytes -= bytes;
    }

    /// Transfers an existing charge without changing this quota's used bytes.
    pub(crate) fn split(&mut self, bytes: u64) -> Self {
        assert!(bytes <= self.bytes);
        self.bytes -= bytes;
        Self {
            quota: self.quota.clone(),
            bytes,
            operation: self.operation,
        }
    }

    /// Bytes held now.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.quota.give_back(self.bytes);
    }
}

/// One pass's largest allocation, kept separately from all other charges.
pub(crate) struct PeakLease(Lease);

impl PeakLease {
    pub(crate) fn peak_lease(&self) -> PeakLease {
        self.0.peak_lease()
    }

    pub(crate) fn cover(&mut self, bytes: u64) -> Result<()> {
        if bytes > self.0.bytes() {
            self.0.grow(bytes - self.0.bytes())?;
        }
        Ok(())
    }
}

/// An engine answer whose memory stays charged until it is dropped.
pub struct Owned<T> {
    value: T,
    _held: Lease,
}

impl<T> Owned<T> {
    pub(crate) fn charged(value: T, held: Lease) -> Self {
        Self { value, _held: held }
    }

    pub(crate) fn bytes(&self) -> u64 {
        self._held.bytes()
    }

    /// The value shared, charged `held` and the allocation that holds it with its counts.
    pub(crate) fn shared(value: T, mut held: Lease) -> Result<Arc<Self>> {
        held.grow(size_of::<(usize, usize, Self)>() as u64)?;
        Ok(Arc::new(Self::charged(value, held)))
    }
}

impl<T> std::ops::Deref for Owned<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}

pub(crate) trait Grows<T> {
    fn len(&self) -> usize;
    fn capacity(&self) -> usize;
    fn reserve_exact(&mut self, additional: usize);
}
macro_rules! grows {
    ($name:ident $(: $bound:ident)?) => {
        impl<T $(: $bound)?> Grows<T> for $name<T> {
            fn len(&self) -> usize { self.len() }
            fn capacity(&self) -> usize { self.capacity() }
            fn reserve_exact(&mut self, additional: usize) { self.reserve_exact(additional) }
        }
    };
}
grows!(Vec);
grows!(VecDeque);
grows!(BinaryHeap: Ord);

pub(crate) const fn node<T>() -> u64 {
    (4 * size_of::<T>() + 64) as u64
}

impl<T: fmt::Debug> fmt::Debug for Owned<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.value.fmt(f)
    }
}

impl<T: fmt::Display> fmt::Display for Owned<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.value.fmt(f)
    }
}
