//! A setting is set, saved and comes into force.

use super::*;
use crate::settings::Setting;
use crate::store::DiskMeasurement;

/// Hard representation bound: `u64::MAX` takes at most 20 ASCII decimal digits.
const MAX_U64_DECIMAL_DIGITS: u64 = 20;

impl OpenStore {
    pub(crate) fn set_sql(&self, at: Setting, n: Declared, quota: &Quota) -> Result<QueryResult> {
        let mut held = if at == DiskLimit {
            // Reserve the returned row's maximum possible size before committing.
            let worst = query::row_overhead(query::MEMORY_FIELDS.len())
                + (query::MEMORY_FIELDS.len() as u64) * MAX_U64_DECIMAL_DIGITS
                + query::MEMORY_FIELDS
                    .iter()
                    .map(|f| (size_of::<String>() + f.len()) as u64)
                    .sum::<u64>();
            quota.lease(worst, "materialize_answer")?
        } else {
            quota.lease(0, "query")?
        };
        Ok(match self.set_and_delete_old_events(at, n, true)? {
            // The row of the limit committed, from the folder as it committed.
            Some(measured) => {
                let fields = query::MEMORY_FIELDS.map(str::to_owned).to_vec();
                let row = query::disk_row(crate::settings::disk_ceiling(n).bytes(), measured);
                let actual = query::row_overhead(row.len())
                    + row.iter().map(crate::types::heap_bytes).sum::<u64>()
                    + fields
                        .iter()
                        .map(|f| (size_of::<String>() + f.len()) as u64)
                        .sum::<u64>();
                held.shrink(held.bytes().saturating_sub(actual));
                QueryResult::answer(fields, vec![row], held)
            }
            None => QueryResult::affected(0),
        })
    }

    /// Every setter validates, stages and commits its row; a value takes effect once committed.
    /// The saved events past the log's limits are deleted too: before the commit, or for a
    /// raised disk limit, which may be what gives a full store room, after it. A disk limit that
    /// `answers` gives the bytes of the folder and free on its disk as the commit left them.
    pub(crate) fn set_and_delete_old_events(
        &self,
        at: Setting,
        n: Declared,
        answers: bool,
    ) -> Result<Option<DiskMeasurement>> {
        let (guard, (memory_limit, raise)) = self.acquire_commit_lock_after_check(&|| {
            let current = self.last_committed_state()?.view;
            crate::settings::check(at, n, &current.settings()?)?;
            let memory_limit = if at == MemoryLimit {
                let next = memory_ceiling(n, || current.file_bytes())?;
                self.memory_limit_before_commit(next)?;
                Some(next)
            } else {
                None
            };
            let raise = (at == DiskLimit)
                .then(|| crate::settings::disk_ceiling(n))
                .filter(|next| *next > *locked(&self.disk_limit));
            Ok((raise.is_some(), (memory_limit, raise)))
        })?;
        let mut staged = guard.begin()?;
        staged.staged.memory_limit = memory_limit;
        staged.staged.changes.put_setting(at as usize, n)?;
        staged.staged.raised_disk_limit = raise;
        let reply = if at == DiskLimit && answers {
            staged.commit_measured()?
        } else {
            staged.commit(CommitKind::User)?;
            None
        };
        if at == crate::settings::MaintenancePollInterval {
            self.interval
                .store(n.number().unwrap_or(at.default()), Relaxed);
        }
        self.maintenance_signal.wake();
        Ok(reply)
    }

    /// Before the commit of a changed memory limit: refuses a limit this session cannot run
    /// under. It changes nothing.
    fn memory_limit_before_commit(&self, next: Ceiling) -> Result<()> {
        let over = |c: &u64| next.bytes().is_none_or(|l| l > *c);
        if let Some(ceiling) = self.memory_limit_at_open.filter(over) {
            return Err(Error::MemoryLimitAboveOpen {
                limit_bytes: ceiling,
            });
        }
        self.store.count_cache_under(next.bytes())
    }
}

/// The ceiling a declared memory limit puts in force for a writer; the file's bytes are read
/// for the default alone, which they size.
pub(super) fn memory_ceiling(
    declared: Declared,
    file_bytes: impl FnOnce() -> Result<u64>,
) -> Result<Ceiling> {
    let limit = declared.into();
    let least = match limit {
        crate::types::MemoryLimit::Default => minimum_writer_memory_bytes(file_bytes()?),
        _ => 0,
    };
    Ok(crate::memory::writer_ceiling(limit, || {
        crate::system::default_memory_limit(least)
    }))
}

/// The least memory a writer on a file of `file_bytes` can open with, and commit one setting.
fn minimum_writer_memory_bytes(file_bytes: u64) -> u64 {
    let least = crate::memory::StartupBaseline::new(
        crate::memory::statement_plan_cache_bytes(Some(0)),
        crate::memory::writer_page_cache_bytes(crate::types::MemoryLimit::Bytes(0)),
        crate::store::writer_file_index_bytes(file_bytes),
    );
    least.total_bytes() + crate::store::SETTING_COMMIT_BYTES
}

impl OpenStore {
    /// After the commit of a changed memory limit: puts the committed limit in force.
    pub(super) fn memory_limit_after_commit(&self, next: Ceiling) {
        self.quota.commit_ceiling(next);
    }

    /// After the commit of a changed disk limit: puts the committed limit in force.
    pub(super) fn disk_limit_after_commit(&self, next: Ceiling) {
        self.store.set_disk_ceiling(next);
        *locked(&self.disk_limit) = next;
    }
}

/// A disk limit raised for this writer alone, under the commit lock, while the commit that saves
/// the raise runs. When it is dropped, the raise is taken away, whether the commit went in or
/// not.
pub(super) struct RaisedDiskLimit<'s>(&'s Store);

impl<'s> RaisedDiskLimit<'s> {
    pub(super) fn new(store: &'s Store, next: Ceiling) -> Self {
        store.raise_disk_ceiling_for_commit(Some(next));
        RaisedDiskLimit(store)
    }
}

impl Drop for RaisedDiskLimit<'_> {
    fn drop(&mut self) {
        self.0.raise_disk_ceiling_for_commit(None);
    }
}
