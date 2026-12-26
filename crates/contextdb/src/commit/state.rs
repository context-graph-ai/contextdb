//! The last committed state: what every statement and every transaction begins from.

use super::*;
use crate::types::Damage;

/// What a statement or a transaction begins from: a view of the last commit, and the tables
/// declared as of it.
pub(crate) struct CommittedState {
    pub(crate) view: View,
    pub(crate) catalog: Arc<Catalog>,
}

/// The last committed state as it is kept, with its view once one was read. A writer replaces
/// it under the commit lock; a read session reads its own view and keeps the catalog while no
/// declaration was committed.
#[derive(Clone)]
pub(crate) struct KeptCommittedState {
    pub(crate) commit: TxId,
    pub(crate) catalog: Arc<Catalog>,
    pub(crate) view: Option<View>,
}

impl KeptCommittedState {
    pub(crate) fn load(
        view: View,
        kept: &mut Option<(TxId, Arc<Catalog>)>,
        quota: &Quota,
    ) -> Result<Self> {
        let declared = view.schema_commit()?;
        let catalog = match kept {
            Some((at, catalog)) if *at == declared => catalog.clone(),
            _ => Arc::new(Catalog::load(&view, quota)?),
        };
        *kept = Some((declared, catalog.clone()));
        Ok(Self {
            commit: view.commit(),
            catalog,
            view: Some(view),
        })
    }

    /// The same state, with a view that holds its commit on its own.
    pub(crate) fn held_again(&self, store: &crate::store::ReadStore) -> Result<Self> {
        let view = self.view.as_ref().map(|view| view.held_again(store));
        Ok(Self {
            view: view.transpose()?,
            ..self.clone()
        })
    }

    pub(crate) fn newest(
        &mut self,
        store: &impl crate::store::Viewing,
        quota: &Quota,
    ) -> Result<CommittedState> {
        if self.view.is_none() {
            self.view = Some(store.view_on(quota.standing(), false)?);
        }
        Ok(CommittedState {
            view: self.view.as_ref().expect("loaded view").clone(),
            catalog: self.catalog.clone(),
        })
    }

    pub(crate) fn declaration(
        &self,
        table: &str,
        quota: &Quota,
    ) -> Result<crate::memory::Owned<String>> {
        self.catalog.declaration(table, quota)
    }
}

impl OpenStore {
    pub(super) fn last_committed_catalog(&self) -> Arc<Catalog> {
        ordered(&self.last_committed_state).catalog.clone()
    }

    /// A view of the newest commit and the tables declared as of it.
    pub(crate) fn last_committed_state(&self) -> Result<CommittedState> {
        self.store.valid()?;
        ordered(&self.last_committed_state).newest(&self.store, &self.quota)
    }

    /// Makes a commit the newest, returning the previous catalog. A commit with a catalog of
    /// its own also drops the totals of the columns it dropped.
    pub(super) fn set_last_committed_state(
        &self,
        commit: TxId,
        catalog: Arc<Catalog>,
        totals: vector::Totals,
    ) -> Arc<Catalog> {
        let mut last = ordered(&self.numbered);
        *last = (*last).max(commit.0);
        drop(last);
        let declared = !Arc::ptr_eq(&ordered(&self.last_committed_state).catalog, &catalog);
        ordered(&self.vector_totals).merge(totals, declared.then_some(&*catalog));
        let next = KeptCommittedState {
            commit,
            catalog,
            view: None,
        };
        std::mem::replace(&mut *ordered(&self.last_committed_state), next).catalog
    }

    pub(super) fn next_transaction_number(&self, view: &View) -> Result<TxId> {
        let mut last = ordered(&self.numbered);
        if *last >= u64::MAX - 1 {
            return Err(view.damaged(Damage::TransactionNumbers));
        }
        *last += 1;
        Ok(TxId(*last))
    }

    pub(crate) fn settings(&self) -> Result<(View, Ceiling)> {
        let view = self.last_committed_state()?.view;
        Ok((view, *locked(&self.disk_limit)))
    }
}
