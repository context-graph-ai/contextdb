//! Cursor lifetime and admission, sharing the session's query sources and work record.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Weak};
use std::time::Duration;

use super::ReadSession;
use super::session::{WriterSinks, check_purge_finished, check_still_readable};
use crate::commit::{CommittedState, KeptCommittedState};
use crate::memory::Quota;
use crate::query::{self, QueryResult, ReadLimits, ReadProgressObserver, Statements};
use crate::store::{Health, ReadStore, Stamp, Viewing};
use crate::system::{self, Clock, locked};
use crate::types::{Error, Result, Value};
use crate::user_texts::OpenOption;

/// One pinned read. Fetches move complete pages out of its charged query state.
pub struct Cursor {
    state: State,
    /// The session's record, the cursor's form, and its rows, rows examined and distance
    /// evaluations so far: a cursor is one call.
    counted: (Arc<Statements>, Option<Arc<str>>, [u64; 3]),
    quota: Quota,
    reader: query::Reader,
    limits: ReadLimits,
    clock: Arc<dyn Clock>,
    stop: Arc<AtomicU64>,
    observer: Option<Arc<dyn ReadProgressObserver>>,
    opened: u64,
    touched: u64,
    /// Through a writer, whether its store can still be read.
    writer: Option<Health>,
    /// Through a writer, its connected sinks and its status mode, which says whether it opened
    /// without code, for `SHOW SINKS` and `SHOW SCHEDULES`.
    live: Option<(Weak<crate::events::Deliveries>, crate::types::StatusMode)>,
}
/// A reading cursor holds its rows, their view with its own protection, and the store that
/// view is of; a finished one holds nothing, and every later fetch is an empty page.
enum State {
    Reading {
        rows: Box<query::CursorRows>,
        store: Arc<ReadStore>,
    },
    Finished,
}
impl Cursor {
    pub(super) fn open(
        session: &ReadSession,
        sql: &str,
        params: &HashMap<String, Value>,
    ) -> Result<Self> {
        let work = query::Work::new(
            &session.reader,
            &session.limits,
            &*session.clock,
            query::Stop::from_now(&session.stop),
            session.observer.as_deref(),
        );
        let sinks = WriterSinks::new(session.live.as_ref());
        let connected = sinks.connected();
        let reports = sinks.reports(
            (&session.statements, &session.limits),
            connected.as_ref().map(|c| c as query::Connected<'_>),
        );
        let now = system::now_millis(&*session.clock);
        let opened = system::monotonic_millis(&*session.clock);
        let mut form = None;
        let (store, quota) = (&session.store, &session.quota);
        let writer = session.writer.as_ref();
        let result = (|| {
            work.breaker.check_not_canceled()?;
            let (plan, mut parsing, formed) = session.plans.planned(sql, quota)?;
            form = formed;
            parsing.grow(crate::sql::planning(sql))?;
            session.admit(&plan, None)?;
            // A frozen session's moment, protected again for this cursor alone; otherwise the
            // newest commit, with a file of the cursor's own.
            let CommittedState { view, catalog } = match &session.pinned {
                Some(moment) => {
                    let CommittedState { view, catalog } =
                        moment.clone().newest(&**store, quota)?;
                    CommittedState {
                        view: view.held_again(store)?,
                        catalog,
                    }
                }
                None => KeptCommittedState::load(
                    store.view_on(quota, true)?,
                    &mut locked(&session.catalog),
                    quota,
                )?
                .newest(&**store, quota)?,
            };
            writer.map_or(Ok(()), Health::valid)?;
            check_purge_finished(store, &view)?;
            session.admit(&plan, Some(&catalog))?;
            query::CursorRows::open(
                (plan, parsing),
                params,
                (view, catalog, quota.clone(), now),
                (&work, &reports),
            )
        })();
        let result = work.completed(result);
        let cost = work.spent();
        let counts = cost.counts();
        session.statements.ran(form.as_deref(), cost, 0);
        let rows = result?;
        let touched = system::monotonic_millis(&*session.clock);
        let (due, _) = Self::deadline(&session.limits, opened, touched);
        rows.view.stamp(Stamp::WriteDeadline(due))?;
        Ok(Self {
            state: State::Reading {
                rows: Box::new(rows),
                store: store.clone(),
            },
            writer: writer.cloned(),
            live: session.live.clone(),
            counted: (session.statements.clone(), form, counts),
            quota: quota.for_statement(),
            reader: session.reader.clone(),
            limits: session.limits.clone(),
            clock: session.clock.clone(),
            stop: session.stop.clone(),
            observer: session.observer.clone(),
            opened,
            touched,
        })
    }
    fn deadline(limits: &ReadLimits, opened: u64, touched: u64) -> (u64, (OpenOption, u64)) {
        let at = |from: u64, option, limit: Option<Duration>| {
            let limit = limit.map_or(u64::MAX, millis);
            (from.saturating_add(limit), (option, limit))
        };
        let idle = at(touched, OpenOption::CursorIdle, limits.cursor_idle);
        idle.min(at(
            opened,
            OpenOption::CursorLifetime,
            limits.cursor_lifetime,
        ))
    }
    /// Whether scanning may continue; a full page can be followed by an empty page.
    pub fn has_more(&self) -> bool {
        matches!(self.state, State::Reading { .. })
    }
    /// Fetches a page. An excessive row request preserves position. A timeout, a failure, an
    /// erasure or the last page finishes the cursor: the fetch that met it returns it, and
    /// every later fetch returns an empty page.
    pub fn fetch(&mut self, rows: Option<NonZeroUsize>) -> Result<QueryResult> {
        let writer = self.writer.as_ref();
        let State::Reading { rows: at, store } = &mut self.state else {
            return Ok(QueryResult::affected(0).measured(&self.quota, &self.reader));
        };
        // A page asked for without a count is never longer than an answer may be.
        let most = self.limits.result_rows.map_or(u64::MAX, |most| most.max(1));
        let page = self.limits.cursor_page_rows.min(most);
        let rows = rows.map_or(page, |rows| rows.get() as u64);
        query::check_read_limit(OpenOption::ResultRows, rows, self.limits.result_rows)?;
        let now = system::monotonic_millis(&*self.clock);
        let work = query::Work::new(
            &self.reader,
            &self.limits,
            &*self.clock,
            query::Stop::from_now(&self.stop),
            self.observer.as_deref(),
        )
        .paged(store.page_cache_counts());
        let sinks = WriterSinks::new(self.live.as_ref());
        let connected = sinks.connected();
        let reports = sinks.reports(
            (&self.counted.0, &self.limits),
            connected.as_ref().map(|c| c as query::Connected<'_>),
        );
        let result = (|| {
            check_still_readable((store, writer), &at.view)?;
            query::check_read_limit(
                OpenOption::CursorIdle,
                now.saturating_sub(self.touched),
                self.limits.cursor_idle.map(millis),
            )?;
            query::check_read_limit(
                OpenOption::CursorLifetime,
                now.saturating_sub(self.opened),
                self.limits.cursor_lifetime.map(millis),
            )?;
            if !at.view.stamp(Stamp::WriteNoDeadline)? {
                let (_, (option, value)) = Self::deadline(&self.limits, self.opened, self.touched);
                return Err(Error::ReadLimitExceeded { option, value });
            }
            work.breaker.check_not_canceled()?;
            at.page((rows, self.limits.cursor_page_bytes), (&work, &reports))
        })();
        // The host clock is read before the check, so an erasure committed meanwhile is
        // refused; then the file holds the next deadline, or none at the end.
        let result = work.completed(result);
        let (result, cost) = work.finish(result, &at.quota);
        self.touched = system::monotonic_millis(&*self.clock);
        let (due, _) = Self::deadline(&self.limits, self.opened, self.touched);
        let result = check_still_readable((store, writer), &at.view).and(result);
        let next = (result.is_ok() && at.has_more()).then_some(Stamp::WriteDeadline(due));
        let result = at.view.stamp(next.unwrap_or(Stamp::Inspect)).and(result);
        let (statements, form, so_far) = &mut self.counted;
        let page = cost.counts();
        *so_far = std::array::from_fn(|at| so_far[at] + page[at]);
        statements.add_page(form.as_deref(), page, *so_far);
        if result.is_err() || !at.has_more() {
            self.state = State::Finished;
        }
        result
    }
}

/// Milliseconds of `at`, as error numbers and stored deadlines count them.
fn millis(at: Duration) -> u64 {
    u64::try_from(at.as_millis()).unwrap_or(u64::MAX)
}
