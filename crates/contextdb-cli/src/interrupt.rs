//! Ctrl-C cancels the running statement through its session, or wakes a piped run's input.
use contextdb::{Database, ReadSession};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, mpsc::SyncSender};
pub enum Target {
    Reader(Arc<ReadSession>),
    Writer(Database),
    Input(SyncSender<std::io::Result<String>>),
}
static TARGET: Mutex<Option<Target>> = Mutex::new(None);
pub static FIRED: AtomicBool = AtomicBool::new(false);
fn target() -> MutexGuard<'static, Option<Target>> {
    TARGET.lock().unwrap_or_else(|e| e.into_inner())
}
pub fn install() -> Result<(), ctrlc::Error> {
    ctrlc::set_handler(fire)
}
pub fn fire() {
    FIRED.store(true, SeqCst);
    match &*target() {
        Some(Target::Reader(reader)) => reader.cancel(),
        Some(Target::Writer(db)) => db.cancel(),
        // Where a line waits already, nobody has to be woken: `FIRED` is looked at before it runs.
        Some(Target::Input(wake)) => {
            let _ = wake.try_send(Err(std::io::ErrorKind::Interrupted.into()));
        }
        None => {}
    }
}
/// Puts the target it was given back when dropped, on return or unwind; the target it displaces
/// is let go after the lock is.
struct Restore(Option<Target>);
impl Drop for Restore {
    fn drop(&mut self) {
        let displaced = std::mem::replace(&mut *target(), self.0.take());
        drop(displaced);
    }
}
pub fn with_target<T>(now: Target, call: impl FnOnce() -> T) -> T {
    let _restore = Restore(target().replace(now));
    call()
}
pub fn with_reader<T>(reader: &Arc<ReadSession>, call: impl FnOnce() -> T) -> T {
    with_target(Target::Reader(reader.clone()), call)
}
/// Through a clone of the handle that lives only while the statement runs.
pub fn with_writer<T>(db: &Database, call: impl FnOnce() -> T) -> T {
    with_target(Target::Writer(db.clone()), call)
}
