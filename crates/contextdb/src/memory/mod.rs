//! How contextdb keeps each session inside its memory limit.
//!
//! # The idea
//!
//! A user tells contextdb "use at most 64 MiB", and contextdb holds to it strictly. It does this
//! with bookkeeping, not by watching the operating system. contextdb does not replace the global
//! allocator or hook `malloc`, so from the outside it is an honor system: an accounting ledger the
//! engine keeps about itself. Inside the engine that honor system is enforced everywhere.
//!
//! Every part of the engine that is about to allocate memory that grows with the data asks the
//! session's [`Quota`] for a [`Lease`] of that many bytes first. The quota keeps two numbers: the
//! limit, and the bytes in use. If `used + requested` would pass the limit, the request is refused
//! with `MemoryLimitExceeded` and nothing is allocated; the session stays usable and committed
//! data is untouched. If the request fits, the bytes are counted and the allocation goes ahead.
//! When a lease is dropped, its bytes go back to the quota automatically.
//!
//! # Whose limit it is: one quota per session
//!
//! A memory limit belongs to a session, not to a store. (A disk limit is different: it belongs to
//! the store.) Picture each session as one quota of bytes:
//!
//! - A writer [`Database`](crate::Database) and every handle made from it (`Database::clone`, a
//!   [`ScopedDatabase`](crate::ScopedDatabase)) share **one** quota. A clone gets no memory of its
//!   own.
//! - Every [`ReadSession`](crate::ReadSession) has **its own** quota, separate from the writer's and
//!   from every other reader's. Ten readers at 16 MiB each may use up to 160 MiB between them.
//!
//! The user chooses a [`MemoryLimit`]. When the session opens, that choice is turned into either a
//! number of bytes or "unlimited" (inside the engine this is called the [`Ceiling`]). An unlimited
//! quota still counts every byte; it just never says no.
//!
//! # What is in the quota
//!
//! Draw the quota as a bar that fills from the bottom. The lower part is fixed when the session
//! opens and does not move until it closes. The upper part rises and falls as statements run.
//!
//! **Fixed at open.** Before the data file is opened, contextdb adds up four amounts (the
//! [`StartupBaseline`]) and refuses the open if a byte limit cannot hold them:
//!
//! 1. **Page cache.** Pages of the database file, 4 KiB each, kept in RAM so repeated reads do not
//!    go to disk. A writer gets a quarter of a byte limit, never less than 8 MiB
//!    ([`writer_page_cache_bytes`]). A reader also gets a quarter by default, or the percentage it
//!    asks for with `ReadLimits::cache_share` ([`reader_page_cache_bytes`]).
//! 2. **Plan cache.** Compiled SQL statements kept for reuse: a thirty-second of a byte limit,
//!    kept between 1 and 8 MiB ([`statement_plan_cache_bytes`]).
//! 3. **Storage bookkeeping.** For a writer, the maps that find pages in the file: 768 KiB for
//!    every started 4 GiB of file. For a reader, the room it needs to check one commit.
//! 4. **Base cushion.** 1 MiB taken once at open ([`Quota::new`]) for small fixed internal
//!    structures that are too small to carry a lease each. Long-lived shared things, such as the
//!    newest view of the data that statements share, spend this reserved 1 MiB first
//!    ([`Quota::standing`]) and only then ask the quota for more.
//!
//! **Moving while running.** Everything above the fixed part is working memory, and every byte of
//! it is held by a lease: sort buffers, join tables, vector-search candidate lists, a
//! transaction's uncommitted changes, and the answers handed back to the caller. An answer is
//! wrapped in [`Owned`], which keeps its lease until the caller drops the answer, so an answer the
//! caller holds on to keeps counting against the quota.
//!
//! # The life of a session's memory, in four steps
//!
//! 1. **Open.** The user's [`MemoryLimit`] becomes a number of bytes or "unlimited"
//!    ([`writer_ceiling`], [`reader_ceiling`]). The four fixed amounts are added up, and
//!    [`ensure_ceiling_covers_baseline`] refuses the open with `MemoryLimitExceeded`, naming the
//!    total needed, when the limit is smaller. Only then is the file opened and the fixed amounts
//!    taken from the quota.
//! 2. **Run.** Each statement gets its own counter, [`Quota::for_statement`], tied to the
//!    session's quota. The counter has no limit of its own: every byte the statement takes is also
//!    taken from the session's quota, and the session's limit is the one that says no. The counter
//!    exists so contextdb can report the most that one statement used. Memory that grows with data
//!    holds a [`Lease`] and grows it before the data grows. A pass that handles one value at a time
//!    holds a [`PeakLease`], which grows to fit the largest value seen and does not shrink during
//!    the pass.
//! 3. **Change the limit with `SET MEMORY_LIMIT`.** The new limit takes effect only after the
//!    setting's commit succeeds. It must leave room for what is already in use plus the memory
//!    the commit of one setting needs (`SETTING_COMMIT_BYTES`), and for a session opened with an
//!    explicit limit it cannot go above that limit. The page cache and plan cache keep the sizes
//!    they got at open; they change only when the store is opened again.
//! 4. **Close.** Every lease gives its bytes back when it is dropped. Once the session's handles,
//!    its running statements and every answer it handed out are gone, everything the session took
//!    has been given back.

mod limit;
pub(crate) use limit::{Notice, OuterLocks, Place};

use std::collections::{BinaryHeap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};

use crate::types::{Ceiling, Error, GIB, MIB, MemoryLimit, Result};
use crate::user_texts::MemoryHelp;

/// Default minimum page-cache budget (8 MiB; `store::pages` passes 1,971 × 4 KiB of page payload
/// after its 160-byte per-page allowance) used when no explicit reader `cache_share` percentage
/// applies (all writers, readers with `cache_share: None`, and `Unlimited` readers with a non-zero
/// share). A reader that sets `ReadLimits::cache_share` to `Some(0)` gets 0 bytes, and a reader
/// with a finite limit and `Some(p)` gets `p%` directly. Guesstimate: keeps hot B-tree roots and
/// recent pages warm on small sessions.
/// TODO:user-knobs allow writers to set `cache_share` (readers already have it via `ReadLimits`)
/// if write-heavy vs read-heavy workloads need a different page-cache split.
const PAGE_CACHE_FLOOR: u64 = 8 * MIB;

/// Default share of a session's byte limit given to the page cache: one quarter (25%).
/// Guesstimate: balances read caching against working memory for sorts, joins, and transactions.
const PAGE_CACHE_DIVISOR: u64 = 4;

/// The page cache a writer sets aside out of its memory limit, in bytes.
///
/// The page cache keeps 4 KiB pages of the database file in RAM. Its size is chosen once, when the
/// store opens, because the storage library fixes its cache size when it opens the file. It does
/// not grow or shrink after that, even when `SET MEMORY_LIMIT` changes the limit.
///
/// A writer cannot choose its share: it always gets a quarter (25%) of a byte limit, never less
/// than 8 MiB. With `Default` or `Unlimited` it gets 8 MiB.
pub(crate) fn writer_page_cache_bytes(limit: MemoryLimit) -> u64 {
    match limit {
        MemoryLimit::Bytes(b) => (b / PAGE_CACHE_DIVISOR).max(PAGE_CACHE_FLOOR),
        MemoryLimit::Default | MemoryLimit::Unlimited => PAGE_CACHE_FLOOR,
    }
}

/// The memory limit a read session gets when it asks for [`MemoryLimit::Default`]: 16 MiB.
///
/// Guesstimate: default admission leaves ~5.49 MiB after the 11,018,240-byte startup baseline
/// (8 MiB page-cache budget + 1 MiB plan cache + 1 MiB cushion + commit check); that is headroom
/// for working memory, not a guaranteed distance to first spill. Callers that want a different
/// limit pass it per session at open.
pub(crate) const READER_DEFAULT_MEMORY: u64 = 16 * MIB;

/// Turns a reader's [`MemoryLimit`] into the bytes it may use, or unlimited. `Default` means
/// 16 MiB.
pub(crate) const fn reader_ceiling(limit: MemoryLimit) -> Ceiling {
    match limit {
        MemoryLimit::Default => Ceiling::Bytes(READER_DEFAULT_MEMORY),
        MemoryLimit::Bytes(bytes) => Ceiling::Bytes(bytes),
        MemoryLimit::Unlimited => Ceiling::Unlimited,
    }
}

/// The least memory a read session gets when it asks for [`MemoryLimit::Default`]: enough to open
/// and sort on the disk without a page cache.
const READER_LEAST_MEMORY: u64 = 4 * MIB;

/// The memory limit of a read session that a writer opens with [`MemoryLimit::Default`]: 16 MiB,
/// and a quarter of the writer's limit where that is less, so that a small program keeps most of
/// its memory for its writes.
pub(crate) fn reader_default_beside(writer: Ceiling) -> u64 {
    writer.bytes().map_or(READER_DEFAULT_MEMORY, |limit| {
        (limit / 4).clamp(READER_LEAST_MEMORY, READER_DEFAULT_MEMORY)
    })
}

/// Turns a writer's [`MemoryLimit`] into the bytes it may use, or unlimited. `Default` (nothing
/// given at open and nothing remembered by the store) means the machine default, which
/// `machine_default` works out only when it is needed.
pub(crate) fn writer_ceiling(limit: MemoryLimit, machine_default: impl FnOnce() -> u64) -> Ceiling {
    match limit {
        MemoryLimit::Default => Ceiling::Bytes(machine_default()),
        MemoryLimit::Bytes(bytes) => Ceiling::Bytes(bytes),
        MemoryLimit::Unlimited => Ceiling::Unlimited,
    }
}

/// The page cache a read session sets aside out of its memory limit, in bytes.
///
/// Unlike a writer, a reader chooses how to split its quota between page cache and working memory,
/// with `ReadLimits::cache_share` (a percentage, 0 to 100):
/// - `Some(0)`: no page cache at all; the whole quota is left for working memory.
/// - `Some(p)` with a byte limit: exactly `p` percent of the limit.
/// - `None` with a byte limit: a quarter of the limit, never less than 8 MiB.
/// - No limit: 8 MiB, unless the share is `Some(0)`.
///
/// A `Default` limit has already become 16 MiB in [`reader_ceiling`] by the time it gets here.
pub(crate) fn reader_page_cache_bytes(ceiling: Ceiling, share: Option<u64>) -> u64 {
    match (ceiling, share) {
        (_, Some(0)) => 0,
        (Ceiling::Bytes(b), Some(p)) => b / 100 * p + b % 100 * p / 100,
        (Ceiling::Bytes(b), None) => (b / PAGE_CACHE_DIVISOR).max(PAGE_CACHE_FLOOR),
        (Ceiling::Unlimited, _) => PAGE_CACHE_FLOOR,
    }
}

#[cfg(test)]
mod tests;

/// Bytes every quota sets aside for small fixed allocations. Data-sized work holds its own
/// lease. Guesstimate (aggregate ceiling tests in `tests/limits/memory_ceiling.rs` exercise it,
/// rather than proving a measured minimum).
const BASE_CUSHION_BYTES: u64 = MIB;

/// Bounds and share for the prepared-statement plan cache: ~3% (`limit / 32`) of a byte limit,
/// clamped between 1 MiB and 8 MiB. Guesstimate: enough to cache common SQL plans without letting
/// huge memory limits waste hundreds of MiB on parsed ASTs.
const PLAN_CACHE_MIN: u64 = MIB;
const PLAN_CACHE_MAX: u64 = 8 * MIB;
const PLAN_CACHE_DIVISOR: u64 = 32;

/// Memory for the cache of prepared statements: a thirty-second of a numeric limit, between
/// 1 and 8 MiB, and 1 MiB with no number.
pub(crate) fn statement_plan_cache_bytes(limit: Option<u64>) -> u64 {
    limit.map_or(PLAN_CACHE_MIN, |bytes| {
        (bytes / PLAN_CACHE_DIVISOR).clamp(PLAN_CACHE_MIN, PLAN_CACHE_MAX)
    })
}

/// The four fixed amounts a session needs before it can open: the base cushion, the page cache,
/// the plan cache and the storage bookkeeping.
///
/// This only adds up the bill, so that an open that cannot afford it is refused before the file
/// is touched. It takes nothing from the quota itself: the quota takes the cushion, the store takes
/// its page cache and bookkeeping, and the plan cache takes its own share.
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
    help: MemoryHelp,
) -> Result<()> {
    let Ceiling::Bytes(limit) = ceiling else {
        return Ok(());
    };
    let required = baseline.total_bytes();
    if limit < required {
        return Err(refused("open", required, limit, limit, help));
    }
    Ok(())
}

/// Default writer ceiling when no limit is given: `max(process_allowed / 4, startup_minimum)`
/// when the process allowance is known, or exactly 2 GiB when unreadable. Guesstimate for an
/// embedded database sharing a host process (a ceiling on the writer, not a guarantee that 75% of
/// host RAM stays free); callers that want a specific ceiling declare it via `MemoryLimit::Bytes`
/// or `SET MEMORY_LIMIT`.
const WRITER_DEFAULT_RAM_DIVISOR: u64 = 4;
const WRITER_DEFAULT_FALLBACK_MEMORY: u64 = 2 * GIB;

/// A writer's "you choose" limit: a quarter of the memory the process may use, never below
/// `minimum`, and 2 GiB where that is unknown.
pub(crate) fn default_writer_memory_limit_bytes(allowed: Option<u64>, minimum: u64) -> u64 {
    allowed.map_or(WRITER_DEFAULT_FALLBACK_MEMORY, |bytes| {
        (bytes / WRITER_DEFAULT_RAM_DIVISOR).max(minimum)
    })
}

/// How "no ceiling" is kept: a limit that no count of bytes can pass.
const NO_CEILING: u64 = u64::MAX;

/// One session's memory quota: its limit, and the bytes in use against it.
///
/// Every figure is in bytes. A writer and every handle cloned from it share one quota (cloning a
/// `Quota` gives another handle to the same quota); every read session has its own. A writer's limit
/// is the one the store remembers, else the machine default; a reader's is the one it opened
/// with, else 16 MiB. With [`Ceiling::Unlimited`] nothing is ever refused, but every byte is still
/// counted.
///
/// Three kinds of memory are counted: the 1 MiB base cushion taken in [`Quota::new`]; the fixed
/// caches taken once at open; and everything that grows with data, which must hold a [`Lease`].
/// The page cache is a quarter of a byte limit, at least 8 MiB; the plan cache is a
/// thirty-second, between 1 and 8 MiB; with no limit both take their minimums. An open whose limit
/// is below its [`StartupBaseline`] is refused with `MemoryLimitExceeded`, naming the amount
/// needed.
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
    /// Which limit that is, as a refusal under it says how to raise it.
    help: MemoryHelp,
    /// A lower limit being committed, which leases are held under and the limit does not
    /// show; `NO_CEILING` when none is.
    pending: AtomicU64,
    /// Bytes spoken for, to the byte.
    used: AtomicU64,
    /// Highest successful total charge since this quota's measurement began.
    peak: AtomicU64,
    /// Bytes held outside this transaction when its statement began; zero for reads.
    outside: AtomicU64,
    /// A statement charges its handle through the same admission gate.
    parent: Option<Quota>,
    /// The opening cushion as standing memory draws on it, before it asks for fresh room.
    standing: OnceLock<Quota>,
    notice: OnceLock<Arc<Notice>>,
    waiting: AtomicBool,
}

impl Quota {
    /// A quota under this ceiling.
    ///
    /// Refuses with `MemoryLimitExceeded` a limit too small to hold the base cushion.
    pub(crate) fn new(ceiling: Ceiling) -> Result<Quota> {
        Self::with_cushion(ceiling, MemoryHelp::RaiseMemoryLimit)
    }

    /// A read session's own quota: `ReadLimits::memory` raises its limit.
    pub(crate) fn for_reads(ceiling: Ceiling) -> Result<Quota> {
        Self::with_cushion(ceiling, MemoryHelp::RaiseReadMemory)
    }

    fn with_cushion(ceiling: Ceiling, help: MemoryHelp) -> Result<Quota> {
        let quota = Self::empty(ceiling, help, None);
        quota.take(BASE_CUSHION_BYTES, "open")?;
        Ok(quota)
    }

    /// A quota for one request to a writer, which opens no store and so holds no base cushion.
    pub(crate) fn for_request(ceiling: Ceiling) -> Quota {
        Self::empty(ceiling, MemoryHelp::RaiseReadMemory, None)
    }

    fn empty(ceiling: Ceiling, help: MemoryHelp, parent: Option<Quota>) -> Quota {
        Quota {
            counts: Arc::new(Counts {
                limit: AtomicU64::new(ceiling.bytes().unwrap_or(NO_CEILING)),
                help,
                pending: AtomicU64::new(NO_CEILING),
                used: AtomicU64::new(0),
                peak: AtomicU64::new(0),
                outside: AtomicU64::new(0),
                parent,
                standing: OnceLock::new(),
                notice: OnceLock::new(),
                waiting: false.into(),
            }),
        }
    }

    pub(crate) fn session(&self) -> &Quota {
        self.counts.parent.as_ref().map_or(self, Quota::session)
    }

    /// What standing memory, such as the shared newest view, draws on before fresh room.
    pub(crate) fn standing(&self) -> &Quota {
        let cushion = Ceiling::Bytes(BASE_CUSHION_BYTES);
        (self.counts.standing).get_or_init(|| Self::empty(cushion, self.counts.help, None))
    }

    /// A statement shares its handle's ceiling, without a second base cushion.
    pub(crate) fn for_statement(&self) -> Quota {
        Self::empty(Ceiling::Unlimited, self.counts.help, Some(self.clone()))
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

    /// Sets the limit at open, where nothing else runs. Refuses a limit below what is already
    /// spoken for.
    pub(crate) fn set_ceiling(&self, ceiling: Ceiling) -> Result<()> {
        let new = ceiling.bytes().unwrap_or(NO_CEILING);
        self.check_used_fits(new)?;
        self.counts.limit.store(new, SeqCst);
        Ok(())
    }

    /// Puts a committed limit in force, under the writer's commit lock; it refuses nothing, and
    /// live charges are kept.
    pub(crate) fn commit_ceiling(&self, ceiling: Ceiling) {
        self.counts
            .limit
            .store(ceiling.bytes().unwrap_or(NO_CEILING), SeqCst);
    }

    /// Holds leases under `next` while it commits, the limit shown as it was: refused, with
    /// nothing held, below what is spoken for. The hold ends when the guard drops.
    pub(crate) fn enforce_during_save(&self, next: Ceiling) -> Result<Lowering> {
        let next = next.bytes().unwrap_or(NO_CEILING);
        self.counts.pending.store(next, SeqCst);
        let lowering = Lowering(self.clone());
        self.check_used_fits(next)?;
        Ok(lowering)
    }

    /// Refuses a limit below what is spoken for.
    fn check_used_fits(&self, limit: u64) -> Result<()> {
        match self.used() {
            used if used > limit => Err(refused("set_limit", used, limit, limit, self.counts.help)),
            _ => Ok(()),
        }
    }

    /// The limit a lease is held under: the one in force, or a lower one being committed.
    fn held_under(&self) -> u64 {
        let counts = &*self.counts;
        counts.limit.load(SeqCst).min(counts.pending.load(SeqCst))
    }

    #[cold]
    fn available_limit(&self, limit: u64) -> u64 {
        self.counts
            .notice
            .get()
            .map_or(limit, |notice| notice.available_limit(limit))
    }

    /// Counts `bytes` as spoken for, or refuses and counts nothing.
    ///
    /// With no ceiling the only request refused is one that would carry the count past what a
    /// `u64` holds, which no machine has.
    fn take(&self, bytes: u64, operation: &'static str) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let counts = &*self.counts;
        let mut used = counts.used.load(SeqCst);
        loop {
            let limit = self.held_under();
            let next = used.saturating_add(bytes);
            // Runs are never held to less than half of the limit.
            if next > limit / 2 {
                let allowed = self.available_limit(limit);
                let available = allowed.saturating_sub(used);
                if bytes > available {
                    if let Some(run) = self.of_run() {
                        run.refused
                            .store(run.own.load(SeqCst).wrapping_add(bytes), SeqCst);
                    }
                    return Err(refused(operation, bytes, available, allowed, counts.help));
                }
            }
            match counts
                .used
                .compare_exchange_weak(used, next, SeqCst, SeqCst)
            {
                Ok(_) if self.held_under() == limit => {
                    if let Some(parent) = &counts.parent
                        && let Err(refused) = parent.take(bytes, operation)
                    {
                        counts.used.fetch_sub(bytes, SeqCst);
                        return Err(refused);
                    }
                    counts.peak.fetch_max(next, SeqCst);
                    if let Some(run) = self.of_run() {
                        run.own.fetch_add(bytes, SeqCst);
                    }
                    return Ok(());
                }
                // The limit changed between the look and the count: uncount, and ask again.
                Ok(_) => used = counts.used.fetch_sub(bytes, SeqCst) - bytes,
                Err(now) => used = now,
            }
        }
    }

    fn give_back(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.counts.used.fetch_sub(bytes, SeqCst);
        if let Some(run) = self.of_run() {
            run.own.fetch_sub(bytes, SeqCst);
        }
        if self.counts.waiting.load(SeqCst)
            && let Some(notice) = self.counts.notice.get()
        {
            notice.changed();
        }
        if let Some(parent) = &self.counts.parent {
            parent.give_back(bytes);
        }
    }
}

/// The refusal of this part. Its labels are fixed words, so making it allocates nothing.
fn refused(
    operation: &'static str,
    requested: u64,
    available: u64,
    limit: u64,
    help: MemoryHelp,
) -> Error {
    Error::MemoryLimitExceeded {
        operation,
        requested_bytes: requested,
        available_bytes: available,
        limit_bytes: limit,
        help,
    }
}

/// Bytes the quota has granted to one holder and not yet taken back.
///
/// Whatever holds memory that grows with data (a result, a sort, a transaction's changes) keeps a
/// lease next to its container and grows the lease before it grows the container, so a refusal
/// comes before the allocation. Dropping the lease gives all its bytes back to the quota.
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

    /// Reserves a place for one more entry in a list that has none left: the list is made again
    /// with as many more, the bytes of the new one taken from `self` before it is made and those
    /// of the old one given back once it is gone. What an entry points at is the caller's to take.
    pub(crate) fn reserve<T>(&mut self, list: &mut impl Grows<T>) -> Result<()> {
        self.reserve_at_most(list, usize::MAX)
    }

    /// As [`Lease::reserve`] for a list that never holds more than `most` entries.
    pub(crate) fn reserve_at_most<T>(
        &mut self,
        list: &mut impl Grows<T>,
        most: usize,
    ) -> Result<()> {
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

    /// Moves `bytes` of its charge to `to`, of the same quota, whose count does not move.
    pub(crate) fn give(&mut self, to: &mut Lease, bytes: u64) {
        self.bytes -= bytes;
        to.bytes += bytes;
    }

    /// The bytes this lease's quota, and every quota above it, could still give.
    pub(crate) fn free(&self) -> u64 {
        let quotas = std::iter::successors(Some(&self.quota), |q| q.counts.parent.as_ref());
        quotas
            .map(|q| q.available_limit(q.held_under()).saturating_sub(q.used()))
            .min()
            .unwrap_or(u64::MAX)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.quota.give_back(self.bytes);
    }
}

/// A lease for a pass that handles one value at a time. It grows to fit the largest single value
/// seen so far and does not shrink during the pass, so the quota counts the pass's high point
/// rather than the sum of every value.
pub(crate) struct PeakLease(Lease);

impl PeakLease {
    pub(crate) fn peak_lease(&self) -> PeakLease {
        self.0.peak_lease()
    }

    pub(crate) fn lease(&mut self) -> Lease {
        self.0.split(0)
    }

    pub(crate) fn cover(&mut self, bytes: u64) -> Result<()> {
        if bytes > self.0.bytes() {
            self.0.grow(bytes - self.0.bytes())?;
        }
        Ok(())
    }
}

/// A lower limit leases are held under while it commits.
pub(crate) struct Lowering(Quota);

impl Drop for Lowering {
    fn drop(&mut self) {
        self.0.counts.pending.store(NO_CEILING, SeqCst);
    }
}

/// An answer from the engine whose memory keeps counting against the session's memory limit
/// until the caller drops it.
///
/// It dereferences to the answer itself. Holding on to an `Owned` answer keeps its bytes in use,
/// so a long-lived answer leaves less room for the session's next statements.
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

/// Conservative per-entry quota charge for a collection entry holding `T` (used for B-tree nodes
/// and `Vec`-backed caches such as the JSON literal cache).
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
