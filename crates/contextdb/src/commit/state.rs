//! The last committed state: what every statement and every transaction begins from.

use super::*;
use crate::types::Damage;

/// A matching committed view and catalog. Writers publish it under their commit lock;
/// file readers acquire their view independently and reuse catalogs by schema commit.
#[derive(Clone)]
pub(crate) struct Core {
    pub(crate) commit: TxId,
    pub(crate) catalog: Arc<Catalog>,
    pub(crate) view: Option<View>,
}

impl Core {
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

    pub(crate) fn newest(
        &mut self,
        store: &impl crate::store::Viewing,
        quota: &Quota,
    ) -> Result<(View, Arc<Catalog>)> {
        if self.view.is_none() {
            self.view = Some(store.view_on(quota.standing(), false)?);
        }
        Ok((
            self.view.as_ref().expect("loaded view").clone(),
            self.catalog.clone(),
        ))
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
    /// A view of the newest commit and the tables declared as of it.
    pub(crate) fn newest(&self) -> Result<(View, Arc<Catalog>)> {
        self.store.valid()?;
        ordered(&self.newest).newest(&self.store, &self.quota)
    }

    /// Makes a commit the newest, returning the previous catalog. A commit with a catalog of
    /// its own also drops the totals of the columns it dropped.
    pub(crate) fn adopt(
        &self,
        commit: TxId,
        catalog: Arc<Catalog>,
        totals: vector::Totals,
    ) -> Arc<Catalog> {
        let mut last = ordered(&self.numbered);
        *last = (*last).max(commit.0);
        drop(last);
        let declared = !Arc::ptr_eq(&ordered(&self.newest).catalog, &catalog);
        ordered(&self.live).merge(totals, declared.then_some(&*catalog));
        let next = Core {
            commit,
            catalog,
            view: None,
        };
        std::mem::replace(&mut *ordered(&self.newest), next).catalog
    }

    pub(super) fn execution_number(&self, view: &View) -> Result<TxId> {
        let mut last = ordered(&self.numbered);
        if *last >= u64::MAX - 1 {
            return Err(view.damaged(Damage::TransactionNumbers));
        }
        *last += 1;
        Ok(TxId(*last))
    }

    pub(crate) fn settings(&self) -> Result<(View, Ceiling)> {
        let view = self.newest()?.0;
        Ok((view, *locked(&self.disk)))
    }
}
