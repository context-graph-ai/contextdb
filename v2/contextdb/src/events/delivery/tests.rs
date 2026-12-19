//! A sink's connection is compared on an entry the registry lends, never on one held.

use super::*;
use crate::memory::Quota;
use crate::types::Ceiling;

/// The registry tells a connection by its generation alone, through its own entry lent to
/// `ConnectedSink::is`, which has no `Arc` to clone: a caller comparing connections under the
/// writer's turn never holds the code, and the registry stays its only holder.
#[test]
fn a_connection_is_compared_through_its_lent_entry_and_never_held() {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let entry = Arc::new(ConnectedSink {
        code: Box::new(|_| Ok(())),
        reader: Reader::admin(),
        generation: 7,
        declared: Weak::new(),
        _held: quota.lease(0, "sink registration").expect("a lease"),
    });
    let (lent, held) = (&*entry, Arc::downgrade(&entry));
    assert!(lent.is(7) && !lent.is(8));
    let deliveries = Deliveries::default();
    locked(&deliveries.callbacks).insert("out".into(), entry);
    let asked = [("out", 7), ("out", 8), ("other", 7)];
    let connected = asked.map(|(name, generation)| deliveries.connected_as(name, generation));
    assert_eq!(connected, [true, false, false]);
    assert_eq!(held.strong_count(), 1, "the registry is the only holder");
}
