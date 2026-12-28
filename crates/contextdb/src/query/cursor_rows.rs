//! Paging owns a continuation through the same sources that answer an ordinary query.
use super::expression::{EvalContext, Kept};
use super::question::{KeptQuestion, question_bytes};
use super::result::{columns_bytes, row_bytes};
use super::select::Given;
use super::spill::Rows;
use super::{Gateway, QueryResult, Reports, Work, check_read_limit, select, show, show_events};
use crate::memory::{Lease, Quota};
use crate::schema::Catalog;
use crate::settings::MemoryLimit;
use crate::sql::Plan;
use crate::store::{Read, View};
use crate::types::{Error, Result, Value};
use crate::user_texts::OpenOption;
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) struct CursorRows {
    plan: Plan,
    _parsing: Lease,
    params: HashMap<String, Value>,
    catalog: Arc<Catalog>,
    pub(crate) view: View,
    pub(crate) quota: Quota,
    now: i64,
    walk: select::Walk,
    whole: Option<QueryResult>,
    /// The whole answer of a statement that ends before its first row, its columns, and how
    /// many of its rows are handed on: in memory or, past it, in a store in `spill/`.
    answer: Option<(Vec<String>, Rows<'static>, usize)>,
    pending: Option<(Vec<Value>, u64)>,
    held: Lease,
    /// Where a `SHOW EVENTS` stands between its pages.
    events: Option<show_events::Scan>,
    /// The questions of its word searches, paid for by `held`, so that no later page cuts a question
    /// or counts its words again.
    questions: Vec<KeptQuestion>,
}
impl CursorRows {
    pub(crate) fn open(
        (plan, parsing): (Plan, Lease),
        params: &HashMap<String, Value>,
        (view, catalog, quota, now): (View, Arc<Catalog>, Quota, i64),
        (work, reports): (&Work<'_>, &Reports<'_>),
    ) -> Result<Self> {
        let (left, offset) = match &plan {
            Plan::Select(select) => select::limits(select, params)?,
            Plan::ShowSetting(_) | Plan::ShowReport(_) => (0, 0),
            _ => return Err(Error::CursorInvalidStatement),
        };
        let bytes = params
            .iter()
            .map(|(key, value)| {
                key.len() as u64
                    + size_of::<(String, Value)>() as u64
                    + crate::types::heap_bytes(value)
            })
            .sum::<u64>();
        let whole = if matches!(&plan, Plan::ShowSetting(at) if at.start == MemoryLimit as usize) {
            show::show(
                &plan,
                work.gateway(&catalog),
                &view,
                (reports, false),
                (&quota, parsing.bytes()),
                (params, now),
            )?
        } else {
            None
        };
        let quota = quota.for_statement();
        let held = quota.lease(bytes, "cursor")?;
        let events = match &plan {
            Plan::ShowReport(show) => show_events::Scan::of(show),
            _ => None,
        };
        Ok(Self {
            plan,
            _parsing: parsing,
            params: params.clone(),
            catalog,
            view,
            quota,
            now,
            walk: select::Walk {
                left: Cell::new(left),
                offset: Cell::new(offset),
                ..Default::default()
            },
            whole,
            answer: None,
            pending: None,
            held,
            events,
            questions: Vec::new(),
        })
    }
    pub(crate) fn has_more(&self) -> bool {
        self.pending.is_some()
            || (self.answer.as_ref()).is_some_and(|(_, answer, next)| *next < answer.len())
            || match (&self.whole, &self.events) {
                (Some(whole), _) => !whole.rows.is_empty(),
                (None, Some(events)) => events.more(),
                (None, None) => self.walk.left.get() > 0 && self.walk.more.get(),
            }
    }
    pub(crate) fn page(
        &mut self,
        (rows, bytes): (u64, u64),
        (work, reports): (&Work<'_>, &Reports<'_>),
    ) -> Result<QueryResult> {
        self.view.valid()?;
        // A page is never longer than an answer may be.
        let full = bytes.min(work.breaker.limits.result_bytes.unwrap_or(u64::MAX));
        let gateway = work.gateway(&self.catalog);
        if self.whole.is_none() && self.events.is_none() && !matches!(self.plan, Plan::Select(_)) {
            self.whole = show::show(
                &self.plan,
                gateway,
                &self.view,
                (reports, false),
                (&self.quota, self._parsing.bytes()),
                (&self.params, self.now),
            )?;
        }
        if let Some(whole) = &mut self.whole {
            return whole.take_page(rows, (bytes, full), gateway);
        }
        if let Some((columns, answer, next)) = &mut self.answer {
            let (mut page, mut held, mut published) =
                (Vec::new(), self.quota.lease(0, "cursor")?, 0);
            held.grow(columns_bytes(
                columns.capacity(),
                columns.iter().map(String::capacity),
            ))?;
            // A row is moved out of the answer with its charge; the page stops at its last row.
            answer.take(*next, &mut held, &mut |row, _, held| {
                let charge = row_bytes(row);
                if rows == 0 || !page.is_empty() && published + charge > full {
                    return Ok((false, false));
                }
                check_read_limit(OpenOption::CursorPageBytes, charge, Some(bytes))?;
                gateway.count_result_row(charge)?;
                published += charge;
                held.reserve(&mut page)?;
                page.push(std::mem::take(row));
                Ok((true, (page.len() as u64) < rows))
            })?;
            if rows == 0 && *next < answer.len() {
                check_read_limit(OpenOption::CursorPageRows, 1, Some(rows))?;
            }
            *next += page.len();
            return Ok(QueryResult::answer(columns.clone(), page, held));
        }
        let kept = Kept::new(self.quota.peak_lease("cursor expression")?);
        let charged = self.questions.len();
        kept.questions.replace(std::mem::take(&mut self.questions));
        // The room in `spill/` the statement's holders and its answer share.
        let room = crate::store::StatementSpill::new(&self.view);
        let mut ctx = EvalContext::new(&self.params, self.now, &kept, gateway.breaker());
        ctx.disk = Some(&room);
        let given = Given {
            params: &self.params,
            gateway,
            read: &self.view,
            quota: &self.quota,
            ctx,
            named: None,
            bound: None,
        };
        let mut filter_lease = self.quota.lease(0, "query")?;
        let mut graph_columns = Vec::new();
        // Every other statement a cursor takes was answered whole above.
        let (columns, source) = match &self.plan {
            Plan::Select(select) => {
                select::prepare(select, &given, &mut graph_columns, &mut filter_lease)
                    .map(|(columns, source)| (columns, Some(source)))?
            }
            Plan::ShowReport(_) if self.events.is_some() => (
                crate::sql::plan::EVENT_FIELDS.map(str::to_owned).into(),
                None,
            ),
            _ => return Err(Error::CursorInvalidStatement),
        };
        if let Some(whole) = source.as_ref().filter(|source| !source.streaming()) {
            let mut lease = self.quota.lease(0, "materialize_answer")?;
            let mut answer = Rows::new(&mut lease, Some(&room), (&[], "cursor"));
            let done = whole.rows(&mut lease, &mut |row, bytes, lease| {
                answer.push(lease, row, bytes).map(|()| true)
            });
            answer.prefer_disk_refusal(done)?;
            drop(source);
            self.answer = Some((columns, answer.finished()?, 0));
            return self.page((rows, bytes), (work, reports));
        }
        let columns_bytes = columns_bytes(columns.capacity(), columns.iter().map(String::capacity));
        self.held.grow(columns_bytes)?;
        let mut page = Vec::new();
        let mut published = 0;
        let pending = self.pending.take();
        let mut take = |row: Vec<Value>, charge: u64, held: &mut Lease| -> Result<bool> {
            if !page.is_empty() && published + charge > full {
                self.pending = Some((row, charge));
                return Ok(false);
            }
            check_read_limit(OpenOption::CursorPageBytes, charge, Some(bytes))?;
            check_read_limit(
                OpenOption::CursorPageRows,
                page.len() as u64 + 1,
                Some(rows),
            )?;
            gateway.count_result_row(charge)?;
            published += charge;
            held.reserve(&mut page)?;
            page.push(row);
            Ok((page.len() as u64) < rows)
        };
        let more = match pending {
            Some((row, charge)) => take(row, charge, &mut self.held)?,
            None => true,
        };
        match (more, &source, &mut self.events, &self.plan) {
            (true, Some(source), ..) => source.page(&self.walk, &mut self.held, &mut take)?,
            (true, None, Some(scan), Plan::ShowReport(show)) => {
                scan.rows(show.filter.as_ref(), &given, &mut self.held, &mut take)?;
            }
            _ => {}
        }
        self.questions = kept.questions.take();
        // What the page held for them is let go before the cursor pays.
        drop(source);
        drop(kept);
        let new = self.questions[charged..].iter();
        self.held
            .grow(new.map(|new| question_bytes(&new.text)).sum())?;
        let moved = published + columns_bytes + (page.capacity() * size_of::<Vec<Value>>()) as u64;
        Ok(QueryResult::answer(columns, page, self.held.split(moved)))
    }
}

impl QueryResult {
    fn take_page(
        &mut self,
        rows: u64,
        (bytes, full): (u64, u64),
        gateway: Gateway<'_>,
    ) -> Result<Self> {
        let (mut count, mut published) = (0, 0);
        for row in self
            .rows
            .iter()
            .take(usize::try_from(rows).unwrap_or(usize::MAX))
        {
            let charge = row_bytes(row);
            if count > 0 && published + charge > full {
                break;
            }
            check_read_limit(OpenOption::CursorPageBytes, charge, Some(bytes))?;
            gateway.count_result_row(charge)?;
            published += charge;
            count += 1;
        }
        if rows == 0 && !self.rows.is_empty() {
            check_read_limit(OpenOption::CursorPageRows, 1, Some(rows))?;
        }
        let copied = columns_bytes(self.columns.len(), self.columns.iter().map(String::len))
            + (count * size_of::<Vec<Value>>()) as u64;
        let held = self._lease.as_mut().expect("a charged answer");
        // An answer held at no charge, as a fixed SHOW is, hands out its pages at no charge.
        let moved = u64::from(held.bytes() != 0) * (published + copied);
        held.grow(moved.saturating_sub(published))?;
        let rows = self.rows.drain(..count).collect();
        Ok(Self::answer(self.columns.clone(), rows, held.split(moved)))
    }
}
