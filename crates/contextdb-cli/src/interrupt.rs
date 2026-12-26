//! Ctrl-C cancels the running statement through its session, or wakes a piped run's input.
use contextdb::{Database, ReadSession};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, mpsc::Sender};
pub enum Target {
    Reader(Arc<ReadSession>),
    Writer(Database),
    Input(Sender<std::io::Result<String>>),
}
static TARGET: Mutex<Option<Target>> = Mutex::new(None);
pub static FIRED: AtomicBool = AtomicBool::new(false);
fn active() -> MutexGuard<'static, Option<Target>> {
    TARGET.lock().unwrap_or_else(|e| e.into_inner())
}
pub fn install() -> Result<(), ctrlc::Error> {
    ctrlc::set_handler(fire)
}
pub fn fire() {
    FIRED.store(true, SeqCst);
    match &*active() {
        Some(Target::Reader(reader)) => reader.cancel(),
        Some(Target::Writer(db)) => db.cancel(),
        Some(Target::Input(wake)) => drop(wake.send(Err(std::io::ErrorKind::Interrupted.into()))),
        None => {}
    }
}
/// Puts the target it was given back when dropped, on return or unwind; the target it displaces
/// is let go after the lock is.
struct Restore(Option<Target>);
impl Drop for Restore {
    fn drop(&mut self) {
        let displaced = std::mem::replace(&mut *active(), self.0.take());
        drop(displaced);
    }
}
pub fn running<T>(now: Target, call: impl FnOnce() -> T) -> T {
    let _restore = Restore(active().replace(now));
    call()
}
pub fn reading<T>(reader: &Arc<ReadSession>, call: impl FnOnce() -> T) -> T {
    running(Target::Reader(reader.clone()), call)
}
/// Through a clone of the handle that lives only while the statement runs.
pub fn writing<T>(db: &Database, call: impl FnOnce() -> T) -> T {
    running(Target::Writer(db.clone()), call)
}
