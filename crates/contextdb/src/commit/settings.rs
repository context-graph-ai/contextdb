//! A setting is set, saved and comes into force: `SET DISK_LIMIT 2G`, `db.set_disk_limit(..)`,
//! `disk_limit` at open, or a `SET` in a definition. Every setting, whichever way it comes in.
//!
//! What each setting may be, and its default, is the table in `crate::settings`. A
//! `memory_limit` given at open is not saved.

use super::*;
use crate::settings::{MaintenancePollInterval, Setting, disk_ceiling};
use crate::store::DiskMeasurement;
use crate::user_texts::DiskHelp;

/// Hard representation bound: `u64::MAX` takes at most 20 ASCII decimal digits.
const MAX_U64_DECIMAL_DIGITS: u64 = 20;

// ==== A setting comes in: by `SET`, by a call of the program, or at open

/// `SET`, in its own transaction or after `BEGIN`. After `BEGIN` it is saved at once too, and a
/// `ROLLBACK` does not undo it.
pub(super) fn run_set_statement(
    open: &OpenStore,
    setting: Setting,
    value: Declared,
    quota: &Quota,
) -> Result<QueryResult> {
    if setting == DiskLimit {
        return save_disk_limit_and_answer(open, value, quota);
    }
    save(open, setting, value)?;
    Ok(QueryResult::affected(0))
}

/// `SET DISK_LIMIT` answers the row that `SHOW DISK_LIMIT` gives, from the disk as the commit
/// left it.
fn save_disk_limit_and_answer(
    open: &OpenStore,
    value: Declared,
    quota: &Quota,
) -> Result<QueryResult> {
    let fields = query::DISK_LIMIT_FIELDS;
    let names = (fields.iter())
        .map(|name| (size_of::<String>() + name.len()) as u64)
        .sum::<u64>();
    let most = query::row_overhead(fields.len()) + fields.len() as u64 * MAX_U64_DECIMAL_DIGITS;
    // Asked for before the save: a saved limit must not end in a refusal for its answer's memory.
    let mut held = quota.lease(most + names, "materialize_answer")?;
    let usage = stage_and_save(open, DiskLimit, value, OpenStore::commit_measuring_disk)?;
    open.maintenance_signal.wake();
    let usage = usage.expect("a staged setting is always written, and measured");
    let row = query::disk_row(disk_ceiling(value).bytes(), usage);
    let actual = query::row_bytes(&row);
    held.shrink(most.saturating_sub(actual));
    let fields = fields.map(str::to_owned).to_vec();
    Ok(QueryResult::answer(fields, vec![row], held))
}

/// Saves a setting. `SET DISK_LIMIT` does not come here: its answer needs the disk measured.
pub(crate) fn save(open: &OpenStore, setting: Setting, value: Declared) -> Result<()> {
    // The commit every statement has: in it the new limits come into force.
    stage_and_save(open, setting, value, OpenStore::commit_to_store)?;
    open.maintenance_signal.wake();
    Ok(())
}

/// Stages a `SET` of a definition, which is saved in the one commit of the definitions. The
/// plug-in hears `text`, when it is given.
pub(super) fn stage_from_definition(
    open: &OpenStore,
    setting: Setting,
    value: Declared,
    staged: &mut Staged,
    text: Option<&str>,
) -> Result<()> {
    let mut stage = || {
        staged.changes.put_setting(setting as usize, value)?;
        Ok(QueryResult::affected(0))
    };
    match text {
        Some(text) => open.run_with_query_hooks(text, stage)?,
        None => stage()?,
    };
    Ok(())
}

// ==== Every other way in goes on here, before the save. After a refusal the old value stays

/// Stages the setting under the commit lock and saves it. A full disk first gives up its oldest
/// saved events, but for a higher disk limit, whose own commit already uses the new room. Answers
/// the disk as the commit left it, when `to_store` measures it.
fn stage_and_save(
    open: &OpenStore,
    setting: Setting,
    value: Declared,
    to_store: ToStore,
) -> Result<Option<DiskMeasurement>> {
    let (guard, (memory_limit, raised_disk_limit)) =
        open.acquire_commit_lock_after_check(&|| {
            let checked = check_setting(open, setting, value)?;
            Ok((checked.1.is_some(), checked))
        })?;
    let saved = guard.run_until_it_fits(|guard| {
        let mut begun = guard.begin()?;
        let staged = &mut begun.staged;
        staged.changes.put_setting(setting as usize, value)?;
        staged.memory_limit = memory_limit;
        staged.raised_disk_limit = raised_disk_limit;
        begun.save_or_roll_back(Ok(()), CommitKind::User, to_store)
    })?;
    saved.1.finish_commit()
}

/// Whether this session may save this value now. It changes nothing. Answers the new memory
/// limit, for `MEMORY_LIMIT`, and the new disk limit, for a `DISK_LIMIT` above the one in force.
fn check_setting(
    open: &OpenStore,
    setting: Setting,
    value: Declared,
) -> Result<(Option<Ceiling>, Option<Ceiling>)> {
    let committed = open.last_committed_state()?.view;
    crate::settings::check(setting, value, &committed.settings()?)?;
    let memory_limit = (setting == MemoryLimit)
        .then(|| resolve_memory_limit(value, || committed.file_bytes()))
        .transpose()?;
    if let Some(limit) = memory_limit {
        check_memory_limit_fits_session(open, limit)?;
    }
    let raised = (setting == DiskLimit)
        .then(|| disk_ceiling(value))
        .filter(|limit| *limit > *locked(&open.disk_limit));
    Ok((memory_limit, raised))
}

/// Whether this session can run under `limit`: not above the one it was opened with, and enough
/// for what is in use now.
fn check_memory_limit_fits_session(open: &OpenStore, limit: Ceiling) -> Result<()> {
    let above = |at_open: &u64| limit.bytes().is_none_or(|limit| limit > *at_open);
    if let Some(limit_bytes) = open.memory_limit_at_open.filter(above) {
        return Err(Error::MemoryLimitAboveOpen { limit_bytes });
    }
    open.store.check_memory_limit_covers_use(limit.bytes())
}

/// The bytes a declared memory limit stands for in a writer. Also at open, for the limit the
/// store remembers. The length of `data` is read for the default alone, which it sizes.
pub(super) fn resolve_memory_limit(
    value: Declared,
    file_bytes: impl FnOnce() -> Result<u64>,
) -> Result<Ceiling> {
    let limit = value.into();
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

// ==== Around the save, for every commit. Called by `save::to_disk`

/// The limits a commit changes. While this lives, memory is given only below the lower of the old
/// and the new limit, and this writer's files may grow to the higher disk limit. Dropped without
/// [`Self::put_in_force`], the old limits go on.
pub(super) struct NewLimits<'a>(Option<crate::memory::Lowering>, Option<RaisedDiskLimit<'a>>);

/// Lets the new limits count early, for this save only. Refused when more memory is in use by now
/// than the new memory limit gives.
pub(super) fn use_new_limits_during_save<'a>(
    open: &'a OpenStore,
    staged: &Staged,
) -> Result<NewLimits<'a>> {
    let raised = (staged.raised_disk_limit).map(|limit| RaisedDiskLimit::new(&open.store, limit));
    let memory = (staged.memory_limit).map(|limit| open.quota.enforce_during_save(limit));
    Ok(NewLimits(memory.transpose()?, raised))
}

impl NewLimits<'_> {
    /// The commit is saved: from here on everybody runs under the new limits. Nothing refuses it.
    pub(super) fn put_in_force(self, open: &OpenStore, staged: &Staged) {
        let changed = |setting: Setting| staged.changes.changed_setting(setting as usize);
        if let Some(limit) = staged.memory_limit {
            open.quota.commit_ceiling(limit);
        }
        if let Some(limit) = changed(DiskLimit).map(disk_ceiling) {
            open.store.put_disk_limit_in_force(limit);
            *locked(&open.disk_limit) = limit;
        }
        if let Some(poll) = changed(MaintenancePollInterval) {
            let interval = poll.number().unwrap_or(MaintenancePollInterval.default());
            open.interval.store(interval, Relaxed);
        }
        if let Some(limit) = changed(StatementStatisticsLimit) {
            let limit = StatementStatisticsLimit.effective(limit);
            open.statements.set_limit(limit.unwrap_or(0));
        }
        // Only now do the early limits end, so there is no moment without a limit.
        drop((self.0, self.1));
    }
}

/// The commit is refused although it could use the higher disk limit: the refusal says so.
pub(super) fn explain_refused_raise(mut error: Error) -> Error {
    if let Error::DiskLimitExceeded { help, .. } = &mut error {
        *help = DiskHelp::RaiseFurther;
    }
    error
}

/// A disk limit raised for this writer alone, under the commit lock, while the commit that saves
/// the raise runs. When it is dropped, the raise is taken away, whether the commit went in or
/// not.
pub(super) struct RaisedDiskLimit<'s>(&'s Store);

impl<'s> RaisedDiskLimit<'s> {
    pub(super) fn new(store: &'s Store, next: Ceiling) -> Self {
        store.raise_disk_limit_for_commit(Some(next));
        RaisedDiskLimit(store)
    }
}

impl Drop for RaisedDiskLimit<'_> {
    fn drop(&mut self) {
        self.0.raise_disk_limit_for_commit(None);
    }
}
