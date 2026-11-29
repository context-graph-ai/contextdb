use crate::output::Output;
use contextdb::{ReadProgress, ReadProgressObserver};
use std::sync::atomic::{AtomicU64, Ordering};
pub struct Progress {
    pub output: Output,
    pub threshold: u64,
    pub next: AtomicU64,
}
impl ReadProgressObserver for Progress {
    fn progress(&self, p: ReadProgress) {
        let active_ms = p.active.as_millis() as u64;
        if active_ms >= self.next.load(Ordering::Relaxed) {
            self.next
                .store(active_ms.saturating_add(self.threshold), Ordering::Relaxed);
            self.output.notice(
                "statement_progress",
                &format!(
                    "statement_progress: {} ms, {} rows, {} bytes, {} work",
                    active_ms, p.rows, p.bytes, p.work
                ),
            );
        }
    }
    fn completed(&self, _: ReadProgress) {
        self.next.store(self.threshold, Ordering::Relaxed);
    }
}
