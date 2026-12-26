//! Live job reports and their replaceable copy for a reader beside the writer.
use super::{Store, View, writer_lock};
use crate::{
    memory::Lease,
    system::{self, Opening},
    types::{Error, Result, StatusMode},
};
use std::{
    io::{self, Read, Write},
    sync::Arc,
    time::Duration,
};

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct JobRow {
    pub name: String,
    pub state: String,
    pub waits: Option<String>,
    pub overtaken: u32,
    pub failure: Option<String>,
    pub finished: u64,
    /// Whether the sink or schedule the job runs can run; `None` for any other job.
    pub can_run: Option<bool>,
}
pub(super) type Live = dyn Fn(&mut Lease) -> Result<Vec<JobRow>> + Send + Sync;

impl Store {
    pub(crate) fn report_jobs(
        &self,
        live: impl Fn(&mut Lease) -> Result<Vec<JobRow>> + Send + Sync + 'static,
    ) {
        let _ = self.marks.jobs.set(Arc::new(live));
    }
    pub(crate) fn remove_jobs(&self) -> io::Result<()> {
        for name in ["jobs", "jobs.tmp"] {
            if let Err(e) = system::unlink_in(&self.dir.0, name.as_ref())
                && e.kind() != io::ErrorKind::NotFound
            {
                return Err(e);
            }
        }
        Ok(())
    }
    pub(crate) fn write_jobs(&self, bytes: &[u8]) -> io::Result<()> {
        let dir = &self.dir;
        let temp = "jobs.tmp".as_ref();
        let rights = dir
            .open("data".as_ref(), Opening::Read)?
            .metadata()?
            .permissions();
        let mut file = dir.open(temp, Opening::New)?;
        file.set_permissions(rights)?;
        file.write_all(bytes)?;
        system::rename_in(&dir.0, temp, "jobs".as_ref())
    }
}

/// What the program that writes the store has reported of its jobs, for another program.
#[derive(Default)]
pub(crate) struct ReportedJobs(Vec<JobRow>);

impl ReportedJobs {
    /// Reads the report when `mode` has no writer to ask. It is empty when no program runs, or
    /// when its report cannot be read.
    pub(crate) fn read(view: &View, mode: StatusMode, held: &mut Lease) -> Result<Self> {
        if matches!(mode, StatusMode::Live { .. }) {
            return Ok(Self::default());
        }
        match view.jobs(held) {
            Ok(rows) => Ok(Self(rows)),
            Err(Error::JobsUnknown { .. } | Error::JobsNotWritten { .. }) => Ok(Self::default()),
            Err(refused) => Err(refused),
        }
    }

    /// Whether the `schedule` or `sink` of this name can run; `None` when the report says
    /// nothing of it.
    pub(crate) fn can_run(&self, kind: &str, name: &str) -> Option<bool> {
        let job = Some((kind, name));
        let row = self.0.iter().find(|row| row.name.split_once(' ') == job)?;
        row.can_run
    }
}

impl View {
    pub(crate) fn jobs(&self, held: &mut Lease) -> Result<Vec<JobRow>> {
        if let Some((.., marks)) = &self.tables._pin
            && let Some(report) = marks.jobs.get()
        {
            return report(held);
        }
        let dir = &self.tables.dir;
        let path = || self.folder().to_owned();
        let not_running = || Error::JobsUnknown { path: path() };
        let not_written = || Error::JobsNotWritten { path: path() };
        let running = || writer_lock::writer_running(dir).unwrap_or(false);
        for attempt in 0..=50 {
            if !running() {
                return Err(not_running());
            }
            if let Ok(file) = system::open_in(dir, "jobs".as_ref(), Opening::Read, true)
                && let Ok(info) = file.metadata()
            {
                held.grow(info.len().saturating_mul(4))?;
                let rows =
                    serde_json::from_reader(file.take(info.len())).map_err(|_| not_written())?;
                return if running() {
                    Ok(rows)
                } else {
                    Err(not_running())
                };
            }
            if attempt < 50 {
                system::pause(Duration::from_millis(20));
            }
        }
        Err(not_written())
    }
}
