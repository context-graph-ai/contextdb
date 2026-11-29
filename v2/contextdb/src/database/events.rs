//! The sinks a handle connects, and the trigger history.

use super::Database;
use crate::events::{CASCADE_DEPTH_CAP, Deliveries, retained};
use crate::store::{AUDIT, LAST_AUDIT, Read};
use crate::types::{Principal, Result, SinkError, SinkEvent};
use std::ops::Bound::{Excluded, Included};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Weak};
use std::time::Duration;

impl<A> Database<A> {
    /// Connects `deliver` as a declared sink's code, replacing any code connected to it. Every
    /// attempt uses the connecting handle's visibility; None inherits its principal. Delivery
    /// runs after commit. The code stays connected until [`SinkConnection::disconnect`] or a
    /// later connection replaces it; dropping the connection leaves it connected.
    pub fn connect_sink<F>(
        &self,
        name: &str,
        principal: Option<Principal>,
        deliver: F,
    ) -> Result<SinkConnection>
    where
        F: Fn(&SinkEvent) -> std::result::Result<(), SinkError> + Send + Sync + 'static,
    {
        let open = self.opened()?;
        let (_, catalog) = open.newest()?;
        let given = (&*catalog, &open.budget);
        let generation =
            (open.deliveries).register(given, name, &self.inner.reader, principal, deliver)?;
        open.signal.wake();
        Ok(SinkConnection {
            deliveries: Arc::downgrade(&open.deliveries),
            sink: name.into(),
            generation,
        })
    }
}

/// A sink's connected code, as [`Database::connect_sink`] connected it. It holds nothing of the
/// store, so it never keeps the store open.
#[must_use = "dropping the connection leaves the code connected; disconnect it to stop delivery"]
pub struct SinkConnection {
    deliveries: Weak<Deliveries>,
    sink: String,
    generation: u64,
}

impl SinkConnection {
    /// Disconnects the code, unless a later connection has replaced it or the store has closed.
    /// The sink's queued actions stay, for the next code connected to it.
    pub fn disconnect(self) {
        if let Some(deliveries) = self.deliveries.upgrade() {
            deliveries.disconnect(&self.sink, self.generation);
        }
    }
}

impl Database {
    /// The deepest a trigger's writes may fire triggers again. Initial firings are at depth
    /// one; a firing beyond the cap refuses the whole commit.
    pub const TRIGGER_CASCADE_DEPTH_CAP: u32 = CASCADE_DEPTH_CAP;

    /// The newest 1,024 firings, oldest first, whatever their age. A refused write's firings
    /// are stored `RolledBack` before its refusal returns, under a `firing_tx` no commit
    /// carries.
    pub fn trigger_audit_log(&self) -> Result<crate::Owned<Vec<crate::TriggerAuditEntry>>> {
        let open = self.opened()?;
        let (view, _) = open.newest()?;
        let head = view.number(LAST_AUDIT)?;
        audit(open, &view, head.saturating_sub(1024), &|_, _| true)
    }

    /// The stored firings `keep` admits, oldest first, each inside the retention period by its
    /// stamp. One the retention judged expired never returns, whatever the period or the clock
    /// later.
    pub fn trigger_audit_history(
        &self,
        keep: impl Fn(&crate::TriggerAuditEntry) -> bool,
    ) -> Result<crate::Owned<Vec<crate::TriggerAuditEntry>>> {
        let open = self.opened()?;
        let (view, _) = open.newest()?;
        let now = crate::system::now_millis(&*open.clock);
        let period = open.audit_retention.load(Relaxed);
        audit(open, &view, 0, &|stamp, e| {
            retained(stamp, now, period) && keep(e)
        })
    }

    /// Sets how long a firing stays in the history: seven days on every open, never stored.
    pub fn set_trigger_audit_retention(&self, period: Duration) -> Result<()> {
        let millis = u64::try_from(period.as_millis()).unwrap_or(u64::MAX);
        self.opened()?.audit_retention.store(millis, Relaxed);
        Ok(())
    }

    /// How long a firing stays in the history.
    pub fn trigger_audit_retention(&self) -> Result<Duration> {
        let millis = self.opened()?.audit_retention.load(Relaxed);
        Ok(Duration::from_millis(millis))
    }
}

/// The stored firings from number `from` that `keep` admits by stamp and entry, charged.
fn audit(
    open: &super::Open,
    view: &crate::store::View,
    from: u64,
    keep: &dyn Fn(i64, &crate::TriggerAuditEntry) -> bool,
) -> Result<crate::Owned<Vec<crate::TriggerAuditEntry>>> {
    let mut held = open.budget.reserve(0, "trigger audit answer")?;
    let mut answer = Vec::new();
    let from = [&[AUDIT][..], &from.to_be_bytes()].concat();
    let span = (Included(&from[..]), Excluded(&[AUDIT + 1][..]));
    view.deliveries(span, &mut |_, value| {
        let bad = || view.damaged("an invalid audit record");
        held.grow(value.len() as u64)?;
        let (stamp, entry) = crate::events::read_audit(value).ok_or_else(bad)?;
        match keep(stamp, &entry) {
            true => held
                .room(&mut answer, usize::MAX)
                .map(|()| answer.push(entry))?,
            false => held.shrink(value.len() as u64),
        }
        Ok(true)
    })?;
    Ok(crate::Owned::charged(answer, held))
}
