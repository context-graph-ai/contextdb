//! Live job reports and their replaceable copy for a reader beside the writer.
use super::{Store, View, folder};
use crate::{
    memory::Lease,
    system::{self, Opening},
    types::{Error, Result},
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

impl View {
    pub(crate) fn jobs(&self, held: &mut Lease) -> Result<Vec<JobRow>> {
        if let Some((.., marks)) = &self.tables._pin
            && let Some(report) = marks.jobs.get()
        {
            return report(held);
        }
        let dir = &self.tables.dir;
        let unknown = |program_running| Error::JobsUnknown {
            path: self.folder().to_owned(),
            program_running,
        };
        let running = || folder::writer_running(dir).unwrap_or(false);
        for attempt in 0..=50 {
            if !running() {
                return Err(unknown(false));
            }
            if let Ok(file) = system::open_in(dir, "jobs".as_ref(), Opening::Read, true)
                && let Ok(info) = file.metadata()
            {
                held.grow(info.len().saturating_mul(4))?;
                let rows =
                    serde_json::from_reader(file.take(info.len())).map_err(|_| unknown(true))?;
                return if running() {
                    Ok(rows)
                } else {
                    Err(unknown(false))
                };
            }
            if attempt < 50 {
                system::pause(Duration::from_millis(20));
            }
        }
        Err(unknown(true))
    }
}
