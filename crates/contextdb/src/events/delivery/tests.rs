//! A sink's connection is compared on an entry the registry lends, never on one held.

use super::*;
use crate::memory::Quota;
use crate::types::Ceiling;

/// The registry tells a connection by its generation alone, through its own entry lent to
/// `ConnectedSink::is`, which has no `Arc` to clone: a caller comparing connections under the
/// commit lock never holds the code, and the registry stays its only holder.
#[test]
fn a_connection_is_compared_through_its_lent_entry_and_never_held() {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let entry = Arc::new(ConnectedSink {
        code: Box::new(|_, _, answer| answer.success()),
        reader: Reader::admin(),
        generation: 7,
        _held: quota.lease(0, "sink registration").expect("a lease"),
    });
    let (lent, held) = (&*entry, Arc::downgrade(&entry));
    assert_eq!(lent.generation, 7);
    let deliveries = Deliveries::default();
    ordered(&deliveries.callbacks).insert("out".into(), entry);
    let asked = [("out", 7), ("out", 8), ("other", 7)];
    let connected = asked.map(|(name, generation)| deliveries.connected_as(name, generation));
    assert_eq!(connected, [true, false, false]);
    assert_eq!(held.strong_count(), 1, "the registry is the only holder");
}

/// A dropped sink's name leaves the list of calls, whether or not its code had begun: a program
/// that keeps making and dropping sinks of new names holds no memory for the old ones.
#[test]
fn a_call_given_up_leaves_no_entry_whether_or_not_its_code_had_begun() {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    for begun in [false, true] {
        let signal = crate::system::Signal::new(quota.notice(1));
        let calls = Calls::<SinkAnswer>::new(Arc::new(signal));
        for name in ["one", "two", "three"] {
            let call = calls.hand_out(name, None, PendingState::Idle);
            if begun {
                assert!(calls.begin(name, &call));
            } else {
                calls.void_not_begun();
                assert!(
                    calls.never_began(name).is_some(),
                    "its delivery still waits"
                );
            }
            calls.make_void(name); // what DROP SINK does
        }
        let left: Vec<_> = ordered(&calls.of).keys().cloned().collect();
        assert!(left.is_empty(), "begun: {begun}: still listed: {left:?}");
    }
}
