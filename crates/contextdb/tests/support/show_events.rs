//! Shared by `behaviour/events/show.rs` and `limits/events/show.rs`.

use crate::support;
use contextdb::{EventId, params};

/// Where each event a cursor over `sql` gives sits, fetched `page` rows at a time to its end.
pub fn paged(session: &contextdb::ReadSession, sql: &str, page: usize) -> Vec<EventId> {
    let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
    let mut ids = Vec::new();
    while cursor.has_more() {
        let fetched = cursor.fetch(std::num::NonZeroUsize::new(page)).unwrap();
        assert!(
            fetched.rows().len() <= page,
            "a page holds at most what it asked"
        );
        ids.extend(support::listed_event_ids(fetched.rows()));
    }
    ids
}
