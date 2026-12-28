use super::super::*;
use crate::store::{DRAIN_BYTES, PART_BYTES, PurgedRow, failure::Failed, write};

#[test]
fn each_export_batch_holds_one_drain_and_one_copy_of_each_record() {
    let (source, quota) = opened(&fresh_folder("batch-source"));
    let mut changes = ChangeSet::new(source.view().unwrap(), &quota).unwrap();
    let commit = Commit::new(changes.commit_number(), 0, Principal::HOST, None);
    let body = scattered(PART_BYTES as usize / 2);
    // The two raw events fill the first batch before any number is staged.
    // Two vector records and two schema records then fill another batch each.
    for name in ["a", "b"] {
        let change = Change::Schema {
            op: SchemaOp::Create,
            object: SchemaObject::Table,
            name,
            statement: &body,
        };
        changes.put_event(commit, change).unwrap();
        let row = key(&[text(name)]);
        let slot = VectorRecord::SlotPlaces(VectorId(1), 1, &row);
        changes.put_vector(slot, body.as_bytes().to_vec()).unwrap();
        changes.put_schema(name, body.as_bytes().to_vec()).unwrap();
    }
    let _ = source.commit(changes).unwrap();
    let view = source.view().unwrap();
    let id = view.store_id().unwrap();
    let (dest, _) = opened(&fresh_folder("batch-dest"));
    let batch = Quota::new(Ceiling::Unlimited).unwrap();
    let before = batch.used();
    let room = before + PART_BYTES + 4096;
    batch.set_ceiling(Ceiling::Bytes(room)).unwrap();
    assert!(matches!(
        view.copy_to(&dest, &batch, id),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    assert_eq!(batch.used(), before);
    assert_eq!(dest.view().unwrap().commit(), TxId(0));

    batch
        .set_ceiling(Ceiling::Bytes(room + DRAIN_BYTES as u64))
        .unwrap();
    view.copy_to(&dest, &batch, id).unwrap();
    assert_eq!(batch.used(), before);
    let copy = dest.view().unwrap();
    assert_eq!(
        copy.saved_event_bytes().unwrap(),
        view.saved_event_bytes().unwrap()
    );
    for pair in view.tables.vectors.iter().unwrap() {
        let (key, value) = pair.unwrap();
        assert_eq!(
            copy.tables
                .vectors
                .get(key.value())
                .unwrap()
                .unwrap()
                .value(),
            value.value()
        );
    }
    for name in ["a", "b"] {
        assert_eq!(
            copy.tables.schema.get(name).unwrap().unwrap().value(),
            body.as_bytes()
        );
    }
}

#[test]
fn writing_slices_preserves_staged_events_and_their_charges_until_commit() {
    let (store, quota) = opened(&fresh_folder("staged-event-slices"));
    let mut changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    store.through(&mut changes);
    let commit = Commit::new(changes.commit_number(), 0, Principal::HOST, None);
    let mut events = Vec::new();
    for repeats in [1, 2] {
        let value = text(&scattered(1200).repeat(repeats));
        let row = PurgedRow {
            table: TableId(1),
            table_name: "t",
            key: &key(std::slice::from_ref(&value)),
            primary_key: &[("id", value.clone())],
            access: Default::default(),
        };
        let (id, _) = changes.put_purge_event(commit, &row, &[]).unwrap();
        events.push((id, value));
    }
    let staged = changes.vectors.clone();
    let bill = changes.new_event_bytes();
    let held = (changes.reserved.bytes(), changes.derived, quota.used());
    // The first header fits with its 1,200-byte key. The second key is twice as long.
    for ceiling in [Ceiling::Bytes(held.2 + 1600), Ceiling::Unlimited] {
        quota.set_ceiling(ceiling).unwrap();
        let txn = changes.writing().unwrap();
        let result = write::put_derived(&txn, &mut changes);
        if ceiling == Ceiling::Unlimited {
            result.unwrap();
        } else {
            assert!(matches!(
                result,
                Err(Failed::Engine(Error::MemoryLimitExceeded { requested_bytes, .. }))
                    if requested_bytes > 1600
            ));
        }
        txn.abort().unwrap();
        assert_eq!(changes.vectors, staged);
        assert_eq!(
            (changes.reserved.bytes(), changes.derived, quota.used()),
            held
        );
    }
    let _ = store.commit(changes).unwrap();
    let view = store.view().unwrap();
    assert_eq!(view.saved_event_bytes().unwrap(), bill);
    for ((id, value), form) in events.into_iter().zip([3, 4]) {
        assert!(
            view.with_event(id, |bytes| {
                assert_eq!(bytes[0], form);
                let mut lease = quota.lease(0, "read")?;
                let (values, _) = kept_event(bytes).row_values(&view, &mut lease, |_| true)?;
                assert_eq!(values["id"], value);
                Ok(())
            })
            .unwrap()
        );
    }
}
