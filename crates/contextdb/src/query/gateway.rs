//! The gateway: every row that a statement reads, changes or deletes comes through here.
//!
//! ```text
//! Work        one for each statement: who asks, what he may spend, what stops it
//!   .gateway(..)
//! Gateway     goes with every read, and counts each row and each comparison
//!   Visible   leaves out the rows this reader may not see       row_visibility.rs
//!     Source  gives the rows that are left                      table.rs
//! ```
//!
//! Reading a row straight from the store goes around it, and nothing fails to say so: a user is
//! shown rows he may not see, a cancel or a time limit does not stop the read, and no count has it.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::sync::Arc;

use super::{Breaker, Measurements, Work, check_read_limit};
use crate::schema::Catalog;
use crate::types::{ContextId, Error, Principal, Result, ScopeLabel};
use crate::user_texts::{OpenOption, WhyUnused};

/// Who is asking. Each rule a reader declares narrows what it is shown; `None` declares
/// nothing for that rule. A reader with no principal acts as [`Principal::HOST`]; one that
/// declares a principal, even the host, is held to that principal's grants. Administrative
/// authority is its own bit, never read from the rules: a narrowed handle that declares none
/// of them still sees every row and is no administrator.
#[derive(Clone)]
pub(crate) struct Reader {
    pub contexts: Option<Arc<BTreeSet<ContextId>>>,
    pub scope_labels: Option<Arc<BTreeSet<ScopeLabel>>>,
    pub principal: Option<Arc<Principal>>,
    pub admin: bool,
}

impl Reader {
    /// The reader that declares nothing, sees everything and administers the store.
    pub(crate) const fn admin() -> Reader {
        Reader {
            contexts: None,
            scope_labels: None,
            principal: None,
            admin: true,
        }
    }

    /// True when some rule can keep a row from this reader.
    pub(super) fn is_narrowed(&self) -> bool {
        self.contexts.is_some() || self.scope_labels.is_some() || self.principal.is_some()
    }

    /// True for the store's administrator.
    pub(crate) fn is_admin(&self) -> bool {
        self.admin
    }
}

/// Refuses `statement`, by its name, to a handle that declared a narrowing.
pub(crate) fn admin(reader: &Reader, statement: Option<&str>) -> Result<()> {
    let statement = statement.filter(|_| !reader.is_admin()).map(str::to_owned);
    statement.map_or(Ok(()), |statement| Err(Error::AdminRequired { statement }))
}

/// What every row is reached through: who asks, the declarations its rules are read from, what
/// stops the read and what it is counted in. It names no view, because a write changes the rows
/// while a filter made from it lives.
#[derive(Clone, Copy)]
pub(crate) struct Gateway<'a> {
    identity: &'a Reader,
    policy: &'a Catalog,
    breaker: &'a Breaker<'a>,
    measurements: &'a Measurements,
}

impl Work<'_> {
    /// The one way a gateway is made: for the reader of this statement, by the rules of `policy`.
    pub(crate) fn gateway<'g>(&'g self, policy: &'g Catalog) -> Gateway<'g> {
        Gateway {
            identity: self.reader,
            policy,
            breaker: &self.breaker,
            measurements: &self.measurements,
        }
    }
}

/// What a table is read for, which says to whose sum its rows go.
#[derive(Clone, Copy)]
pub(super) enum Purpose {
    /// The rows the caller asked for.
    Asked,
    /// A rule a table declares, or the grants that say what a narrowed caller sees.
    Rule,
}

impl<'a> Gateway<'a> {
    pub(crate) fn identity(self) -> &'a Reader {
        self.identity
    }

    pub(crate) fn policy(self) -> &'a Catalog {
        self.policy
    }

    pub(crate) fn breaker(self) -> &'a Breaker<'a> {
        self.breaker
    }

    /// The tables a session may read; `None` for every table.
    pub(super) fn tables(self) -> Option<&'a BTreeSet<String>> {
        self.breaker.limits.tables.as_ref()
    }

    /// Whether a row read for `purpose` is the caller's, by whether he is shown it. One whom no
    /// rule narrows may know of every row a rule reads.
    pub(super) fn is_callers(self, purpose: Purpose, shown: bool) -> bool {
        match purpose {
            Purpose::Asked => shown,
            Purpose::Rule => !self.identity.is_narrowed(),
        }
    }

    /// Counts rows the caller asked for and is shown, before what they hold is looked at.
    pub(super) fn examined(self, rows: u64) -> Result<()> {
        self.count(&self.measurements.examined, rows)
    }

    /// Counts distances worked out for the caller.
    pub(super) fn compared(self, distances: u64) -> Result<()> {
        self.count(&self.measurements.evaluations, distances)
    }

    /// Counts a row that is not the caller's, of `bytes`.
    pub(super) fn beside(self, bytes: u64) -> Result<()> {
        let others = &self.measurements.others;
        others.set(others.get() + 1);
        self.breaker.passed(1, bytes)
    }

    /// Counts an old version of a row, of `bytes`, that a `PURGE` read. Only a caller whom no rule
    /// narrows may learn that it is there.
    pub(crate) fn old_version(self, bytes: u64) -> Result<()> {
        if !self.is_callers(Purpose::Rule, true) {
            return self.beside(bytes);
        }
        self.examined(1)?;
        self.breaker.passed(1, bytes)
    }

    /// Adds `amount` to one of the caller's two counters, and holds them to his limit.
    fn count(self, counter: &Cell<u64>, amount: u64) -> Result<()> {
        let before = self.measurements.work();
        counter.set(counter.get().saturating_add(amount));
        let total = before.saturating_add(amount);
        check_read_limit(OpenOption::Work, total, self.breaker.limits.work)?;
        // A cancel is observed on the next row. Progress is reported every 1024.
        if total / 1024 != before / 1024 {
            self.breaker.report_progress(self.measurements);
            self.breaker.look()?;
        }
        self.breaker.check_not_canceled()
    }

    /// The work the statement may still do; `u64::MAX` under no limit.
    pub(super) fn remaining(self) -> u64 {
        let work = self.breaker.limits.work;
        work.map_or(u64::MAX, |work| {
            work.saturating_sub(self.measurements.work())
        })
    }

    /// Counts one row of the answer, of `bytes`, and holds the answer to its limits.
    pub(super) fn count_result_row(self, bytes: u64) -> Result<()> {
        let (given, limits) = (self.measurements, self.breaker.limits);
        let rows = given.rows.get().saturating_add(1);
        let bytes = given.bytes.get().saturating_add(bytes);
        check_read_limit(OpenOption::ResultRows, rows, limits.result_rows)?;
        check_read_limit(OpenOption::ResultBytes, bytes, limits.result_bytes)?;
        given.rows.set(rows);
        given.bytes.set(bytes);
        if rows.is_multiple_of(1024) {
            self.breaker.report_progress(given);
            self.breaker.check_not_canceled()?;
        }
        Ok(())
    }

    /// Keeps the first index a path left unused, with why; `index` is asked while none is kept.
    pub(super) fn left_unused(
        self,
        index: impl FnOnce() -> Result<Option<(String, WhyUnused)>>,
    ) -> Result<()> {
        let unused = &self.measurements.unused;
        if unused.get().is_none()
            && let Some(index) = index()?
        {
            let _ = unused.set(index);
        }
        Ok(())
    }
}

/// The reader the engine reads its own work through.
pub(super) static ADMIN: Reader = Reader::admin();
