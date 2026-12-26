use crate::output::Output;
use crate::user_texts::Notice;
use contextdb::{ReadProgress, ReadProgressObserver};
use std::sync::atomic::{AtomicU64, Ordering};
pub struct Printer {
    pub output: Output,
    pub interval_ms: u64,
    pub next: AtomicU64,
}
impl ReadProgressObserver for Printer {
    fn progress(&self, p: ReadProgress) {
        let active_ms = p.active.as_millis() as u64;
        if active_ms >= self.next.load(Ordering::Relaxed) {
            self.next.store(
                active_ms.saturating_add(self.interval_ms),
                Ordering::Relaxed,
            );
            self.output.notice(&Notice::StillReading {
                ms: active_ms,
                rows: p.rows,
                bytes: p.bytes,
                work: p.work,
            });
        }
    }
    fn completed(&self, _: ReadProgress) {
        self.next.store(self.interval_ms, Ordering::Relaxed);
    }
    fn copy_starts_over(&self, times: u64) {
        self.output.notice(&Notice::CopyStartsOver { times });
    }
}
