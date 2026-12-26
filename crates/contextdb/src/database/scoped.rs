//! Handles narrowed to the rows one reader may see and write.

use std::collections::BTreeSet;
use std::sync::Arc;

use super::{Database, Handle, Scoped};
use crate::query::Reader;
use crate::types::{ContextId, Principal, ScopeLabel};

impl<A> Database<A> {
    /// A handle over the same open store that is shown, and may write, only the rows these
    /// Contexts, scope labels and principal may. `None` declares nothing for that rule; a
    /// handle that declares no principal acts as [`Principal::HOST`], and one that declares a
    /// principal, the host included, is held to that principal's grants. The new handle is
    /// never administrative, whatever it declares.
    ///
    /// The new handle never has more than this one: of Contexts and of scope labels it keeps
    /// those that both name, and a principal this handle declared is kept whatever is asked. It
    /// holds the store open like the handle it was made from, so the store is let go when each
    /// of them is closed or dropped.
    pub fn scoped_with_constraints(
        &self,
        contexts: Option<BTreeSet<ContextId>>,
        scope_labels: Option<BTreeSet<ScopeLabel>>,
        principal: Option<Principal>,
    ) -> Database<Scoped> {
        let held = &self.inner.reader;
        Database::of(Handle {
            writer: self.inner.writer.clone(),
            reader: Reader {
                contexts: narrow(&held.contexts, contexts),
                scope_labels: narrow(&held.scope_labels, scope_labels),
                principal: held.principal.clone().or_else(|| principal.map(Arc::new)),
                admin: false,
            },
        })
    }

    /// [`Database::scoped_with_constraints`] with these Contexts and nothing else declared.
    pub fn scoped_with_contexts(&self, contexts: BTreeSet<ContextId>) -> Database<Scoped> {
        self.scoped_with_constraints(Some(contexts), None, None)
    }
}

/// What a handle that holds `held` is narrowed to when `asked` is asked of it.
fn narrow<T: Ord + Clone>(
    held: &Option<Arc<BTreeSet<T>>>,
    asked: Option<BTreeSet<T>>,
) -> Option<Arc<BTreeSet<T>>> {
    match (held, asked) {
        (Some(held), Some(mut asked)) => {
            asked.retain(|value| held.contains(value));
            Some(Arc::new(asked))
        }
        (held, asked) => asked.map(Arc::new).or_else(|| held.clone()),
    }
}
