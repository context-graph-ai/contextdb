use super::*;

// ---- saved events: the record each is stored as, and bytes that are no record ----

/// The commit layer most event tests save under: commit 5, at -5, made by `principal`.
fn layer(principal: PrincipalRef<'_>) -> Commit<'_> {
    Commit::new(TxId(5), -5, principal, None)
}

/// A declaration's change: `op` on the table `orders`, made by `statement`.
fn declared(op: SchemaOp, statement: &str) -> Change<'_> {
    Change::Schema {
        op,
        object: SchemaObject::Table,
        name: "orders",
        statement,
    }
}

const DENIAL: Change<'static> = Change::AccessDenied {
    target: "orders",
    rule: AccessDenialRule::Grant,
    count: 1,
};

/// What `change` is stored as under `commit`, with no limit on memory.
fn stored(commit: Commit<'_>, change: Change<'_>) -> Vec<u8> {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let mut lease = quota.lease(0, "encode").expect("a lease");
    let len = super::super::events::encoded_len(commit, change).expect("every length fits");
    super::super::events::encode(commit, change, len, &mut lease).record
}

/// The kept event `bytes` hold.
pub(super) fn kept_event(bytes: &[u8]) -> super::super::events::EventRecord<'_> {
    match super::super::events::read_event(bytes) {
        Some(super::super::events::StoredEvent::Kept(record)) => record,
        _ => panic!("a kept event"),
    }
}

/// An empty store kept open while a test uses its view to decode records whose bodies are stored
/// in the record itself.
pub(super) struct EmptyView {
    pub(super) _store: Store,
    pub(super) view: super::super::View,
}

pub(super) fn empty_view(name: &str) -> EmptyView {
    let (store, _) = opened(&fresh_folder(name));
    let view = store.view().expect("a view");
    EmptyView {
        _store: store,
        view,
    }
}

/// Scratch for reading an event's change, charged to `quota`.
pub(super) fn scratch(quota: &Quota) -> super::super::events::EventScratch {
    super::super::events::EventScratch::new(quota.lease(0, "read").expect("a lease"))
}

pub(super) fn every_change_reads_back_from_its_record_as_it_was_saved_packed_or_not() {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let EmptyView { _store, view } = empty_view("every-change-reads-back");
    let names = ["orders".to_owned(), "people".to_owned()];
    let long = "SELECT ? FROM orders WHERE id = ? ".repeat(40);
    let ratio = SettingValue::Ratio(0.25);
    let mut changes = vec![
        Change::CommitSummary {
            row_count: u64::MAX,
            tables: NameList::staged(&names),
        },
        Change::CommitSummary {
            row_count: 0,
            tables: NameList::staged(&[]),
        },
        Change::Setting {
            name: "disk_limit",
            from: SettingValue::Default,
            to: SettingValue::Whole(1 << 40),
        },
        Change::Setting {
            name: "storage_compaction_start_ratio",
            from: ratio,
            to: SettingValue::Unlimited,
        },
        declared(
            SchemaOp::Create,
            "CREATE TABLE orders (id INTEGER PRIMARY KEY)",
        ),
        declared(SchemaOp::Alter, &long),
        declared(SchemaOp::Drop, "DROP TABLE orders"),
        DENIAL,
    ];
    for object in SchemaObject::ALL {
        let name = object.as_str();
        let (op, statement) = (SchemaOp::Drop, "DROP IT");
        changes.push(Change::Schema {
            op,
            object,
            name,
            statement,
        });
    }
    let id = |issuer, name| Subject::id_ref(issuer, name).expect("a named subject");
    let principals = [
        Principal::HOST,
        Principal::SYSTEM,
        Principal::of(id("agent", "gate-agent")),
        Principal::of(id("human", "ann")),
        Principal::delegated(id("iroh", "node-1"), id("oidc/okta", "sub-9")),
        Principal::delegated(Subject::System, Subject::Host),
    ];
    for change in changes {
        for principal in principals {
            let bytes = stored(layer(principal), change);
            let record = kept_event(&bytes);
            let summary = matches!(change, Change::CommitSummary { .. });
            let subject = match change {
                Change::Setting { name, .. } | Change::Schema { name, .. } => Some(name),
                Change::AccessDenied { target, .. } => Some(target),
                _ => None,
            };
            assert_eq!(record.event_type(), change.event_type());
            assert_eq!(record.subject(), subject);
            assert_eq!(
                record.commit_layer(),
                summary.then_some((-5, principal, None))
            );
            let mut scratch = scratch(&quota);
            let read = record.change(&view, &mut scratch).unwrap();
            assert_eq!(read, Some(change));
        }
    }
    // A long statement is kept as one block, and unpacks into what it was.
    let packed = stored(layer(Principal::HOST), declared(SchemaOp::Alter, &long));
    assert!(
        packed.len() < long.len() / 2,
        "{} of {}",
        packed.len(),
        long.len()
    );
    assert_eq!(packed[0], 2, "the packed form");
}

pub(super) fn each_event_type_and_schema_object_keeps_its_frozen_code_and_record_bytes() {
    let types = EventType::ALL.map(|kind| (kind.code(), kind.as_str()));
    let expected = [
        (1, "commit"),
        (2, "setting.set"),
        (3, "schema.create"),
        (4, "schema.alter"),
        (5, "schema.drop"),
        (10, "row.insert"),
        (11, "row.update"),
        (12, "row.delete"),
        (13, "row.purge"),
        (30, "access.denied"),
        (20, "schedule.due"),
        (21, "sink.suspended"),
        (22, "schedule.suspended"),
        (23, "schedule.missed"),
    ];
    assert_eq!(types, expected);
    for event_type in EventType::ALL {
        assert_eq!(EventType::from_code(event_type.code()), Some(event_type));
    }
    let objects = SchemaObject::ALL.map(|object| (object.code(), object.as_str()));
    let expected = [
        (1, "table"),
        (2, "trigger"),
        (3, "event type"),
        (4, "sink"),
        (5, "route"),
        (6, "schedule"),
        (7, "index"),
        (8, "function"),
    ];
    assert_eq!(objects, expected);
    for object in SchemaObject::ALL {
        assert_eq!(SchemaObject::from_code(object.code()), Some(object));
    }
    // A key: the EVENT tag, the commit's number and the index, both big-endian.
    let key = super::super::events::key(EventId::new(TxId(5), 2)).0;
    assert_eq!(key, [13, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 2]);
    let rejected = |key: &[u8], value: &[u8]| super::super::read_record(key, value).is_none();
    let last = EventId::new(TxId(5), u32::MAX - 1);
    assert_eq!(last.following(), EventId::new(TxId(6), 0));
    let mut position = [0; 74];
    position[20] = 6; // missed_before and last_failure are present.
    position[41] = 4; // callback panic
    position[42..50].copy_from_slice(&123_u64.to_le_bytes());
    position[50..58].copy_from_slice(&4_u64.to_le_bytes());
    assert!(rejected(b"\x0ePs", &position), "bytes without deliveries");
    position[12..20].copy_from_slice(&1_u64.to_le_bytes());
    assert!(matches!(
        super::super::read_record(b"\x0ePs", &position),
        Some(super::super::SinkRecord::Position("s", decoded))
            if decoded.waiting == 1 && decoded.waiting_bytes == 123 && decoded.missed_deliveries == 4
                && decoded.last_failure == Some(super::super::DeliveryFailure::Panicked)
    ));
    for (field, at) in [("next", 8), ("missed_before", 37)] {
        let mut bytes = position;
        bytes[at..at + 4].copy_from_slice(&(u32::MAX - 1).to_le_bytes());
        assert!(!rejected(b"\x0ePs", &bytes), "valid {field}");
        bytes[at] = 0xFF;
        assert!(rejected(b"\x0ePs", &bytes), "reserved {field}");
    }
    let mut pending = *b"\x0eQ\0\0\0\x01s\0\0\0\0\0\0\0\x01\xff\xff\xff\xfer";
    assert!(!rejected(&pending, &[0; 9]));
    pending[18] = 0xFF;
    assert!(rejected(&pending, &[0; 9]), "pending event index");
    // A summary: form, type, at, flags, optional cause and who made it. The agent's id holds
    // its tag, issuer and name. The rows, table count and names come last.
    let names = ["t".to_owned()];
    let tables = NameList::staged(&names);
    let summary = Change::CommitSummary {
        row_count: 2,
        tables,
    };
    let agent = layer(Principal::of(
        Subject::id_ref("agent", "ai").expect("named"),
    ));
    let bytes = [
        &[1, 1][..],
        &(-5_i64).to_le_bytes(),
        &[0, 2],
        &5_u32.to_le_bytes(),
        b"agent",
        &2_u32.to_le_bytes(),
        b"ai",
        &2_u64.to_le_bytes(),
        &1_u32.to_le_bytes(),
        &1_u32.to_le_bytes(),
        b"t",
    ];
    let plain = bytes.concat();
    assert_eq!(stored(agent, summary), plain);
    let cause = CommitCause::new(EventId::new(TxId(3), 2), 1);
    let caused = Commit::new(agent.id(), agent.at(), agent.principal(), Some(cause));
    let recorded = stored(caused, summary);
    let cause_bytes = [
        &[1][..],
        &3_u64.to_le_bytes(),
        &2_u32.to_le_bytes(),
        &1_u32.to_le_bytes(),
    ]
    .concat();
    assert_eq!(
        recorded,
        [&plain[..10], &cause_bytes, &plain[11..]].concat()
    );
    assert_eq!(
        kept_event(&recorded).commit_layer(),
        Some((-5, agent.principal(), Some(cause)))
    );
    // The host and the engine are one byte each. An actor acting for someone else has the
    // high bit set on its tag, and the subject it acted for follows.
    for (principal, code) in [(Principal::HOST, 0), (Principal::SYSTEM, 1)] {
        assert_eq!(stored(layer(principal), summary)[11..12], [code]);
    }
    let for_the_host =
        Principal::delegated(Subject::id_ref("iroh", "n").expect("named"), Subject::Host);
    let principal = [
        &[0x82][..],
        &4_u32.to_le_bytes(),
        b"iroh",
        &1_u32.to_le_bytes(),
        b"n",
        &[0],
    ];
    assert_eq!(
        stored(layer(for_the_host), summary)[11..26],
        principal.concat()
    );
    assert_eq!(
        stored(
            layer(Principal::delegated(Subject::System, Subject::Host)),
            summary
        )[11..13],
        [0x81, 0]
    );
    // A setting: its name, then from and to, each a kind and a number when it has one.
    let setting = |from, to| Change::Setting {
        name: "x",
        from,
        to,
    };
    let (default, whole) = (SettingValue::Default, SettingValue::Whole(3));
    let bytes = [&[1, 2, 1, 0, 0, 0, b'x', 1, 3][..], &3_u64.to_le_bytes()];
    assert_eq!(
        stored(layer(Principal::HOST), setting(default, whole)),
        bytes.concat()
    );
    let (unlimited, half) = (SettingValue::Unlimited, SettingValue::Ratio(0.5));
    let bytes = [
        &[1, 2, 1, 0, 0, 0, b'x', 2, 4][..],
        &0.5_f64.to_bits().to_le_bytes(),
    ];
    assert_eq!(
        stored(layer(Principal::HOST), setting(unlimited, half)),
        bytes.concat()
    );
    // A declaration: its type, the object's code, the name, then the statement to the end.
    for (op, op_code) in [
        (SchemaOp::Create, 3),
        (SchemaOp::Alter, 4),
        (SchemaOp::Drop, 5),
    ] {
        for object in SchemaObject::ALL {
            let code = object.code();
            let change = Change::Schema {
                op,
                object,
                name: "n",
                statement: "S",
            };
            let bytes = [1, op_code, code, 1, 0, 0, 0, b'n', b'S'];
            assert_eq!(stored(layer(Principal::HOST), change), bytes);
        }
    }
}

pub(super) fn a_long_principal_with_a_compressible_body_packs_in_place_and_reads_back() {
    let long_actor = "a".repeat(2048);
    let names: Vec<String> = (0..32)
        .map(|i| format!("repeated_table_name_{i:02}"))
        .collect();
    let tables = NameList::staged(&names);
    let commit = layer(Principal::of(
        Subject::id_ref("agent", long_actor.as_str()).expect("non-empty"),
    ));
    let raw = stored(
        commit,
        Change::CommitSummary {
            row_count: 42,
            tables,
        },
    );
    assert_eq!(
        raw[0], 2,
        "a long principal with a compressible body must pack in place"
    );
    let record = kept_event(&raw);
    let quota = Quota::new(crate::types::Ceiling::Unlimited).expect("quota");
    let EmptyView { _store, view } = empty_view("packed-summary-reads-back");
    let mut scratch = scratch(&quota);
    let change = record
        .change(&view, &mut scratch)
        .expect("decode")
        .expect("valid change");
    assert!(matches!(
        change,
        Change::CommitSummary { row_count: 42, .. }
    ));
}

/// Whether `bytes` has a valid event header followed by a body that reads as no change.
fn body_is_damaged(bytes: &[u8]) -> bool {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let EmptyView { _store, view } = empty_view("damaged-event-body");
    let record = kept_event(bytes);
    let mut scratch = scratch(&quota);
    let change = record
        .change(&view, &mut scratch)
        .expect("no memory refusal");
    change.is_none()
}

pub(super) fn bytes_no_event_was_saved_as_are_none_and_unpacking_past_memory_is_refused() {
    let names = ["orders".to_owned()];
    let tables = NameList::staged(&names);
    let summary = stored(
        layer(Principal::of(
            Subject::id_ref("human", "ann").expect("named"),
        )),
        Change::CommitSummary {
            row_count: 1,
            tables,
        },
    );
    let setting = stored(
        layer(Principal::HOST),
        Change::Setting {
            name: "x",
            from: SettingValue::Default,
            to: SettingValue::Whole(3),
        },
    );
    let schema = stored(
        layer(Principal::HOST),
        declared(SchemaOp::Create, "CREATE TABLE orders ()"),
    );
    let denial = stored(layer(Principal::HOST), DENIAL);
    let with = |bytes: &[u8], at: usize, byte: u8| {
        let mut changed = bytes.to_vec();
        changed[at] = byte;
        changed
    };
    let longer = |bytes: &[u8]| [bytes, &[0]].concat();
    // The summary with who made it, `human:ann` in bytes 11 to 28, replaced by `principal`.
    let made_by =
        |principal: &[&[u8]]| [&summary[..11], &principal.concat(), &summary[28..]].concat();
    let (none, iroh) = (
        &0_u32.to_le_bytes()[..],
        &[&4_u32.to_le_bytes()[..], b"iroh"].concat(),
    );
    let n = &[&1_u32.to_le_bytes()[..], b"n"].concat();
    assert!(super::super::events::read_event(&made_by(&[&[2], iroh, n])).is_some());
    // A header that is no event's: an unknown form, type, object or subject tag, an id with an
    // empty issuer or name, an actor acting for one who acts for another, a cut name and a
    // name that is not UTF-8.
    for damaged in [
        with(&schema, 0, 3),
        with(&schema, 1, 9),
        with(&schema, 2, 9),
        with(&summary, 10, 2),
        with(&summary, 11, 7),
        with(&summary, 11, 3),
        with(&summary, 11, 0x83),
        made_by(&[&[2], none, n]),
        made_by(&[&[2], iroh, none]),
        made_by(&[&[0x80, 0x81]]),
        made_by(&[&[0x80, 0x82], iroh, n]),
        schema[..5].to_vec(),
        schema[..9].to_vec(),
        with(&schema, 7, 0xff),
    ] {
        assert!(
            super::super::events::read_event(&damaged).is_none(),
            "{damaged:?}"
        );
    }
    // A body that does not hold what its header says: a byte past the table names, a cut
    // name, a count of more names than there are, an unknown setting kind, a byte past the
    // setting's values, a statement that is not UTF-8, an unknown access rule or zero refusals.
    let count = summary.len() - 4 - names[0].len() - 4;
    for damaged in [
        longer(&summary),
        summary[..summary.len() - 1].to_vec(),
        with(&summary, count, 2),
        with(&setting, setting.len() - 9, 9),
        longer(&setting),
        with(&schema, schema.len() - 1, 0xff),
        with(&denial, denial.len() - 9, 0),
        with(&denial, denial.len() - 8, 0),
    ] {
        assert!(body_is_damaged(&damaged), "{damaged:?}");
    }
    // A packed body that unpacks past the memory left is refused before it is unpacked, and a
    // packed body whose block is damaged is none.
    let statement = "x".repeat(1 << 19);
    let packed = stored(
        layer(Principal::HOST),
        declared(SchemaOp::Create, &statement),
    );
    assert_eq!(packed[0], 2, "the packed form");
    let tight = Quota::new(Ceiling::Bytes(1 << 20)).expect("a quota");
    let EmptyView { _store, view } = empty_view("unpacking-past-memory");
    let record = kept_event(&packed);
    let mut limited = scratch(&tight);
    let used = tight.used();
    let refused = record
        .change(&view, &mut limited)
        .map(|change| change.is_some());
    assert!(
        matches!(refused, Err(Error::MemoryLimitExceeded { .. })),
        "{refused:?}"
    );
    assert_eq!(tight.used(), used, "nothing was unpacked");
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let used = quota.used();
    let mut scratch = scratch(&quota);
    let cut = kept_event(&packed[..packed.len() - 1]);
    assert!(cut.change(&view, &mut scratch).unwrap().is_none());
    assert_eq!(
        quota.used(),
        used,
        "the failed unpack keeps no scratch charge"
    );

    // A packed row whose values read before the decoder discovers an invalid tail.
    let value = text(&statement);
    let mut body = [1_u32.to_le_bytes(), 1_u32.to_le_bytes()].concat();
    body.push(b'v');
    record::put_value(&mut body, &value);
    body.extend(0_u32.to_le_bytes());
    let packed_row = |body: &[u8]| {
        // Packed row.insert, table 1 named t, empty key, no access attributes or routes.
        let mut row = vec![
            2, 10, 1, 0, 0, 0, 1, 0, 0, 0, b't', 0, 0, 0, 0, 0, 0, 0, 0, 0,
        ];
        row.extend((body.len() as u32).to_le_bytes());
        let mut block = vec![0; get_maximum_output_size(body.len())];
        let len = compress_into(body, &mut block).unwrap();
        row.extend(&block[..len]);
        row
    };
    let mut lease = quota.lease(17, "row values").unwrap();
    let bad_row = packed_row(&[&body[..], &[0]].concat());
    let read = kept_event(&bad_row).row_values(&view, &mut lease, |_| true);
    assert!(matches!(read, Err(Error::StoreCorrupted { .. })));
    assert_eq!((lease.bytes(), quota.used()), (17, used + 17));
    let row = packed_row(&body);
    let read = kept_event(&row)
        .row_values(&view, &mut lease, |_| true)
        .unwrap();
    assert_eq!(read.0.get("v"), Some(&value));
    assert!(read.1.is_empty());
    let retained =
        17 + crate::memory::node::<(String, Value)>() + 1 + crate::types::heap_bytes(&value);
    assert_eq!((lease.bytes(), quota.used()), (retained, used + retained));
}

// ---- how events and records are stored packed, and what packing is charged ----

/// `len` letters of which the first `same` are one letter repeated, and the rest scattered.
fn partly_repeated(len: usize, same: usize) -> String {
    "a".repeat(same) + &scattered(len - same)
}

/// A lease of its own quota with exactly `free` bytes left to take; the filler lease holds the
/// rest of the quota.
struct LeaseFixture {
    _quota: Quota,
    lease_under_test: super::super::Lease,
    _filler: super::super::Lease,
}

fn lease_with_free(free: u64) -> LeaseFixture {
    let quota = Quota::new(Ceiling::Bytes(1 << 30)).expect("a quota");
    let lease_under_test = quota.lease(0, "under test").expect("a lease");
    let mut filler = quota.lease(0, "filler").expect("a lease");
    filler
        .grow(lease_under_test.free() - free)
        .expect("fill the quota");
    assert_eq!(lease_under_test.free(), free);
    LeaseFixture {
        _quota: quota,
        lease_under_test,
        _filler: filler,
    }
}

/// An encoded statement event, and the bytes its lease still holds after `encode`.
struct StoredStatement {
    encoded: super::super::events::EncodedEvent,
    held_bytes: u64,
}

/// Encodes an event that declares the table `orders` with `statement`, from a lease with `free`
/// bytes left. Its header takes 13 bytes: the form, the type, the object, and the name's length
/// and its six letters.
fn stored_statement(statement: &str, free: u64) -> StoredStatement {
    let commit = layer(Principal::HOST);
    let change = declared(SchemaOp::Create, statement);
    let mut fixture = lease_with_free(free);
    let len = super::super::events::encoded_len(commit, change).expect("every length fits");
    let encoded = super::super::events::encode(commit, change, len, &mut fixture.lease_under_test);
    let held_bytes = fixture.lease_under_test.bytes();
    StoredStatement {
        encoded,
        held_bytes,
    }
}

/// The event with `statement` plain: as it is stored with no room left for the compressor.
fn plain_statement(statement: &str) -> Vec<u8> {
    stored_statement(statement, 0).encoded.record
}

/// The room the compressor is asked for to pack `len` bytes.
fn compressor_room(len: usize) -> u64 {
    get_maximum_output_size(len) as u64
}

/// Asserts that `packed`, after its first `front` bytes, is one LZ4 block of `plain`.
fn assert_one_block_of(packed: &[u8], front: usize, plain: &[u8]) {
    let mut unpacked = vec![0; plain.len()];
    let len = decompress_into(&packed[front..], &mut unpacked).expect("one LZ4 block");
    assert_eq!((len, &unpacked[..]), (plain.len(), plain));
}

/// An input `make` builds from a count of letters and how many of them repeat.
struct CompressionBoundary {
    letters: usize,
    repeated_letters: usize,
}

/// Finds the letters and repeated letters at which compressing `make`'s input from `from`,
/// behind `front` bytes, saves exactly an eighth. Repeating one fewer letter misses it.
fn at_the_eighth(
    make: impl Fn(usize, usize) -> Vec<u8>,
    from: usize,
    front: usize,
) -> CompressionBoundary {
    let packed = |bytes: &[u8]| {
        let mut block = vec![0; get_maximum_output_size(bytes.len() - from)];
        front + compress_into(&bytes[from..], &mut block).expect("it fits")
    };
    let allowed = |bytes: &[u8]| bytes.len() - (bytes.len() - from) / 8;
    (256..2_048)
        .find_map(|letters| {
            let fits = |same| {
                let bytes = make(letters, same);
                packed(&bytes) <= allowed(&bytes)
            };
            if !fits(letters) {
                return None;
            }
            let (mut low, mut high) = (0, letters);
            while low < high {
                let mid = (low + high) / 2;
                match fits(mid) {
                    true => high = mid,
                    false => low = mid + 1,
                }
            }
            let (exact, short) = (make(letters, low), make(letters, low.checked_sub(1)?));
            let at = packed(&exact) == allowed(&exact) && packed(&short) > allowed(&short);
            at.then_some(CompressionBoundary {
                letters,
                repeated_letters: low,
            })
        })
        .expect("some bytes save exactly an eighth")
}

pub(super) fn an_event_is_stored_as_its_head_and_body_or_packed_behind_its_head_and_the_bodys_length()
 {
    let statement = "a".repeat(2_000);
    let plain = plain_statement(&statement);
    // Plain: the form 1, the type `schema.create` (3), the object `table` (1), and the name's
    // length and the name; then the body, the statement.
    let head = [&[1, 3, 1][..], &6_u32.to_le_bytes(), b"orders"].concat();
    assert_eq!(plain[..13], head[..]);
    assert_eq!(plain[13..], *statement.as_bytes());
    // Packed: the form 2, the same head, the body's length, then the body as one LZ4 block.
    let packed = stored_statement(&statement, 1 << 29).encoded.record;
    assert_eq!(packed[0], 2);
    assert_eq!(packed[1..13], plain[1..13]);
    assert_eq!(packed[13..17], ((plain.len() - 13) as u32).to_le_bytes());
    assert_one_block_of(&packed, 17, &plain[13..]);
}

pub(super) fn an_event_is_packed_from_256_body_bytes_to_1_mib_when_that_saves_an_eighth() {
    // A body of exactly `body` bytes, of one letter repeated.
    let body_of = |statement: &str| plain_statement(statement).len() - 13;
    let sized = |body: usize| {
        let letters = body - (body_of(&"a".repeat(body)) - body);
        let statement = "a".repeat(letters);
        assert_eq!(body_of(&statement), body);
        statement
    };
    // Below 256 and past 1 MiB the compressor is not asked for room; between, it is, and the
    // lease holds it until the caller gives it back.
    for (body, form) in [(255, 1), (256, 2), (1 << 20, 2), ((1 << 20) + 1, 1)] {
        let stored = stored_statement(&sized(body), 1 << 29);
        let asked = if form == 2 { compressor_room(body) } else { 0 };
        let (encoded, held) = (stored.encoded, stored.held_bytes);
        assert_eq!(
            (encoded.record[0], encoded.compressor_room, held),
            (form, asked, asked),
            "a body of {body}"
        );
    }
    // Packed when that saves exactly an eighth; one fewer repeated letter is left plain, its
    // compressor's room asked for all the same.
    let make = |letters, same| plain_statement(&partly_repeated(letters, same));
    let CompressionBoundary {
        letters,
        repeated_letters,
    } = at_the_eighth(make, 13, 17);
    for (same, form) in [(repeated_letters, 2), (repeated_letters - 1, 1)] {
        let statement = partly_repeated(letters, same);
        let room = compressor_room(body_of(&statement));
        let StoredStatement {
            encoded,
            held_bytes,
        } = stored_statement(&statement, 1 << 29);
        assert_eq!(
            (encoded.record[0], encoded.compressor_room, held_bytes),
            (form, room, room),
            "{same} repeated"
        );
    }
}

pub(super) fn an_event_is_packed_with_exactly_the_compressors_room_free_and_left_plain_one_byte_short()
 {
    let statement = "a".repeat(2_000);
    let plain = plain_statement(&statement);
    let room = compressor_room(plain.len() - 13);
    let packed = stored_statement(&statement, room);
    assert_eq!(
        (
            packed.encoded.record[0],
            packed.encoded.compressor_room,
            packed.held_bytes
        ),
        (2, room, room),
        "packed, its room held"
    );
    let short = stored_statement(&statement, room - 1);
    assert_eq!(
        (
            short.encoded.record,
            short.encoded.compressor_room,
            short.held_bytes
        ),
        (plain, 0, 0),
        "plain, nothing taken"
    );
}

pub(super) fn the_shared_compressor_packs_rows_values_and_events_behind_their_fronts_at_an_eighth_saved()
 {
    // A row has no bytes ahead of its block and a front of 5, a large value 9 of each, and an
    // event 13 ahead and a front of 17.
    for (from, front) in [(0, 5), (9, 9), (13, 17)] {
        let front_bytes = vec![0xEE; front];
        let squeezed = |bytes: &[u8], free| {
            let mut fixture = lease_with_free(free);
            let lease = &mut fixture.lease_under_test;
            let mut record = bytes.to_vec();
            let room = super::super::record::squeeze(&mut record, from, &front_bytes, lease);
            (record, room, lease.bytes())
        };
        let make = |letters, same| partly_repeated(from + letters, same).into_bytes();
        let CompressionBoundary {
            letters,
            repeated_letters: same,
        } = at_the_eighth(make, from, front);
        // Saving exactly an eighth, it is packed: the front, then one block of what was after
        // the bytes ahead, the compressor's room held.
        let exact = make(letters, same);
        let room = compressor_room(exact.len() - from);
        let (record, answered, held) = squeezed(&exact, room);
        assert_eq!(record[..front], front_bytes[..], "{from} ahead");
        assert_one_block_of(&record, front, &exact[from..]);
        assert_eq!((answered, held), (room, room), "{from} ahead");
        // Saving less, it is left as it was, the room asked for all the same.
        let short = make(letters, same - 1);
        let room = compressor_room(short.len() - from);
        assert_eq!(
            squeezed(&short, 1 << 29),
            (short, room, room),
            "{from} ahead"
        );
        // With one byte less than the room free, it is left as it was and nothing is taken.
        let room = compressor_room(exact.len() - from);
        assert_eq!(squeezed(&exact, room - 1), (exact, 0, 0), "{from} ahead");
    }
}

pub(super) fn a_packed_events_compressor_room_counts_towards_a_part_while_it_is_staged() {
    let (store, quota) = opened(&fresh_folder("event-part"));
    let text = "a".repeat(4_096);
    let change = declared(SchemaOp::Create, &text);
    let len = super::super::events::encoded_len(layer(Principal::HOST), change)
        .expect("every length fits");
    let room = get_maximum_output_size(len - 13) as u64;
    let begin = |fill: u64| {
        let mut changes = ChangeSet::new(store.view().expect("a view"), &quota).expect("begin");
        store.through(&mut changes);
        changes.reserved.grow(fill).expect("fill the reservation");
        changes
    };
    // What staging the event leaves in the reservation, where no part is written.
    let mut changes = begin(0);
    let start = changes.reserved.bytes();
    changes
        .put_event(layer(Principal::HOST), change)
        .expect("stage the event");
    assert!(changes.derived > 0, "no part was written");
    let kept = changes.reserved.bytes() - start;
    // A part is written when the reservation, the compressor's room in it, reaches PART_BYTES.
    let fill = super::super::PART_BYTES - start - kept - room;
    let mut changes = begin(fill);
    changes
        .put_event(layer(Principal::HOST), change)
        .expect("stage the event");
    assert_eq!(changes.derived, 0, "a part was written");
    let mut changes = begin(fill - 1);
    changes
        .put_event(layer(Principal::HOST), change)
        .expect("stage the event");
    assert!(changes.derived > 0, "one byte short, no part was written");
    assert_eq!(
        changes.reserved.bytes(),
        fill - 1 + start + kept,
        "the room was given back"
    );
}

// ---- saved events: which are kept, the bytes they take, and which are deleted first ----

#[test]
fn oldest_event_mark_rejects_reserved_and_out_of_range_indexes() {
    use super::super::disk::{OLDEST_EVENT_COMMIT, OLDEST_EVENT_INDEX};

    let folder = fresh_folder("oldest-event-mark-index-boundary");
    drop(opened(&folder));
    let reserved = u64::from(u32::MAX);
    for index in [reserved - 1, reserved, reserved + 1] {
        tamper(&folder, NUMBERS, |table| {
            table.insert(OLDEST_EVENT_COMMIT, 1).unwrap();
            table.insert(OLDEST_EVENT_INDEX, index).unwrap();
        });
        let (store, _) = opened(&folder);
        let view = store.view().expect("a view");
        let result = view.oldest_event_mark();
        if index < reserved {
            assert_eq!(result.unwrap(), EventId::new(TxId(1), u32::MAX - 1));
        } else {
            assert!(matches!(result, Err(Error::StoreCorrupted { reason, .. })
                if reason == crate::Damage::OldestEvent));
        }
    }
}

#[test]
fn event_id_following_crosses_reserved_indexes_and_saturates_at_the_end() {
    let reserved = u32::MAX;
    let final_commit = TxId(u64::MAX);
    let preceding_commit = TxId(u64::MAX - 1);
    for (id, next) in [
        (
            EventId::new(preceding_commit, reserved - 2),
            EventId::new(preceding_commit, reserved - 1),
        ),
        (
            EventId::new(preceding_commit, reserved - 1),
            EventId::new(final_commit, 0),
        ),
        (
            EventId::new(preceding_commit, reserved),
            EventId::new(final_commit, 0),
        ),
        (
            EventId::new(final_commit, reserved - 1),
            EventId::new(final_commit, reserved),
        ),
        (
            EventId::new(final_commit, reserved),
            EventId::new(final_commit, reserved),
        ),
    ] {
        assert_eq!(id.following(), next, "after {id}");
    }
}

#[test]
fn changes_read_staged_settings_including_default_before_the_base() {
    use crate::settings::{Declared, Setting};

    let (store, quota) = opened(&fresh_folder("staged-setting-overlay"));
    let setting = Setting::StatementStatisticsLimit as usize;
    let mut changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    changes.put_setting(setting, Declared::Value(17)).unwrap();
    let _ = store.commit(changes).unwrap();

    for through in [false, true] {
        let mut changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
        if through {
            store.through(&mut changes);
        }
        assert_eq!(changes.setting(setting).unwrap(), Declared::Value(17));
        changes.put_setting(setting, Declared::Value(22)).unwrap();
        assert_eq!(changes.setting(setting).unwrap(), Declared::Value(22));
        changes.put_setting(setting, Declared::Default).unwrap();
        assert_eq!(changes.setting(setting).unwrap(), Declared::Default);
        assert_eq!(
            changes.committed().setting(setting).unwrap(),
            Declared::Value(17)
        );
    }
}

const ALL_EVENTS: u64 = u64::MAX;

/// Commits `count` saved events of `len` scattered letters each, and with them deletes the
/// oldest from before them until those kept take `keep` bytes or `cap` is reached. Answers the
/// ids it saved, and the oldest-event mark and the bytes kept after the commit. `through`
/// writes it through its own open storage transaction, as a long write is.
fn save_and_delete_old(
    (store, quota): &(Store, Quota),
    (count, len): (usize, usize),
    (keep, cap): (u64, u64),
    through: bool,
) -> (Vec<EventId>, EventId, u64) {
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    if through {
        store.through(&mut changes);
    }
    let statement = scattered(len);
    let commit = Commit::new(changes.commit_number(), 0, Principal::HOST, None);
    let change = declared(SchemaOp::Create, &statement);
    let saved = (0..count).map(|_| changes.put_event(commit, change).expect("stage an event"));
    let saved = saved.collect();
    let keep = Ceiling::Bytes(keep);
    changes
        .stage_old_events_deletion(keep, cap, &mut Retention::default(), None, None, &|_| false)
        .expect("delete old events");
    let _ = store.commit(changes).expect("commit");
    let view = store.view().expect("a view");
    let oldest = view.oldest_event_mark().expect("the oldest-event mark");
    (saved, oldest, view.saved_event_bytes().expect("the bill"))
}

/// The ids of the saved events the newest moment keeps, in order, and the bytes they are
/// counted as: 13 for each key and the stored value.
fn kept_events(store: &Store) -> (Vec<EventId>, u64) {
    let (mut ids, mut bytes) = (Vec::new(), 0);
    let view = store.view().expect("a view");
    let mut each = |id, value: &[u8]| {
        ids.push(id);
        bytes += 13 + value.len() as u64;
        Ok(true)
    };
    view.events_oldest_first((Bound::Unbounded, Bound::Unbounded), &mut each)
        .expect("the saved events");
    (ids, bytes)
}

#[test]
fn retention_fits_long_pending_keys_into_a_busy_write() {
    let journal_limited = retain_with_long_pending_keys("retention-undo-growth", 18 * 1024);
    let key_limited = retain_with_long_pending_keys("retention-long-pending-keys", 11 * 1024);
    assert!(
        key_limited < journal_limited,
        "the long keys must limit progress before the undo journal fills"
    );
}

fn retain_with_long_pending_keys(folder: &str, staging_room: u64) -> usize {
    use super::super::old_events::delete_bill;
    use super::super::{PendingDelivery, PendingId};

    let (store, quota) = opened(&fresh_folder(folder));
    let sink = "s".repeat(63);
    let route = "r".repeat(63);
    let event_route = EventRoute {
        sink: &sink,
        event_type: "due",
        route: &route,
    };
    let mut changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    let commit = Commit::new(changes.commit_number(), 0, Principal::HOST, None);
    let mut ticks = Vec::new();
    for _ in 0..64 {
        let (event, bill) = changes
            .put_job_event(
                commit,
                crate::types::event::EventType::ScheduleDue,
                "nightly",
                0,
                &[event_route],
            )
            .unwrap();
        let id = PendingId {
            sink: &sink,
            event,
            route: &route,
        };
        changes.put_pending(id, PendingDelivery::FRESH).unwrap();
        ticks.push((event, bill));
    }
    let next = ticks[0].0;
    changes
        .add_waiting(
            &sink,
            next,
            ticks.len() as u64,
            ticks.iter().map(|t| t.1).sum(),
        )
        .unwrap();
    let _ = store.commit(changes).unwrap();

    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    let mut changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    let commit = Commit::new(changes.commit_number(), 0, Principal::HOST, None);
    let own = changes
        .put_event(commit, declared(SchemaOp::Create, "CREATE TABLE orders ()"))
        .unwrap();
    for due in 0..111 {
        changes
            .put_schedule("another-schedule", Some([due; 13]))
            .unwrap();
    }
    // The larger allowance lets pending removals approach the undo journal's next
    // allocation. The smaller allowance runs out of room for the keys first.
    let room = delete_bill(16) + staging_room;
    quota
        .set_ceiling(Ceiling::Bytes(quota.used() + room))
        .unwrap();
    assert!(
        changes
            .stage_old_events_deletion(
                Ceiling::Bytes(0),
                ALL_EVENTS,
                &mut Retention::default(),
                None,
                None,
                &|_| false,
            )
            .unwrap_or_else(|err| panic!("retention fits in {folder}: {err:?}"))
    );
    let _ = store
        .commit(changes)
        .expect("commit the write and retention");

    let (kept, bytes) = kept_events(&store);
    let deleted = ticks.len() + 1 - kept.len();
    assert!(
        deleted > 0 && deleted < ticks.len(),
        "{folder} deleted {deleted}"
    );
    let (kept_own, kept_ticks) = kept.split_last().unwrap();
    assert_eq!(*kept_own, own);
    let view = store.view().unwrap();
    assert_eq!(view.saved_event_bytes().unwrap(), bytes);
    assert_eq!(view.oldest_event_mark().unwrap(), kept_ticks[0]);
    let mut lease = quota.lease(0, "read the sink position").unwrap();
    let position = view.sink_position(&sink, &mut lease).unwrap().unwrap();
    assert_eq!(position.next(), next);
    assert_eq!(position.waiting, kept_ticks.len() as u64);
    assert_eq!(
        position.waiting_bytes,
        ticks[deleted..].iter().map(|t| t.1).sum::<u64>()
    );
    assert_eq!(position.missed_deliveries, deleted as u64);
    assert_eq!(
        position.missed_before,
        Some(ticks[deleted - 1].0.following())
    );
    let mut pending = Vec::new();
    view.pending_deliveries(&sink, &mut |id, _| {
        assert_eq!(id.route, route);
        pending.push(id.event);
        Ok(true)
    })
    .unwrap();
    assert_eq!(pending, kept_ticks);
    deleted
}

pub(super) fn a_count_of_saved_event_bytes_below_the_events_is_damage_when_they_are_deleted() {
    let folder = fresh_folder("understated-event-bytes");
    let held = opened(&folder);
    save_and_delete_old(&held, (65, 40), (u64::MAX, ALL_EVENTS), false);
    drop(held);
    // The store counts 1 byte for its 65 saved events.
    tamper(&folder, NUMBERS, |t| {
        drop(t.insert(super::super::disk::EVENT_BYTES, 1).unwrap())
    });
    let (store, quota) = opened(&folder);
    let damaged = |outcome: Result<()>| matches!(outcome, Err(Error::StoreCorrupted { .. }));
    let delete = |changes: &mut ChangeSet| {
        let mut scan = Retention::default();
        changes.stage_old_events_deletion(
            Ceiling::Bytes(0),
            ALL_EVENTS,
            &mut scan,
            None,
            None,
            &|_| false,
        )
    };
    // Deleting meets an event of more bytes than the count has left.
    let mut changes = ChangeSet::new(store.view().expect("a view"), &quota).expect("begin");
    let deleted = delete(&mut changes);
    assert!(damaged(deleted.map(drop)), "staged");
    // The count the commit stages includes the 65 new events, which hides the damaged stored
    // count; the commit takes off the deleted events before adding the new ones, so the
    // underflow shows and the commit is refused.
    let mut changes = ChangeSet::new(store.view().expect("a view"), &quota).expect("begin");
    let (commit, statement) = (
        Commit::new(changes.commit_number(), 0, Principal::HOST, None),
        scattered(40),
    );
    for _ in 0..65 {
        let change = declared(SchemaOp::Create, &statement);
        changes.put_event(commit, change).expect("stage an event");
    }
    let staged = delete(&mut changes);
    assert!(
        staged.expect("the new events cover the old"),
        "old events are deleted"
    );
    assert!(damaged(store.commit(changes).map(drop)), "committed");
}

pub(super) fn a_sink_owed_an_event_that_counts_nothing_waiting_is_damage_when_the_event_goes() {
    let held = opened(&fresh_folder("owed-nothing-waiting"));
    let (store, quota) = &held;
    // A tick routed to sink `s`, whose position counts nothing waiting though it is owed it.
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    let commit = Commit::new(changes.commit_number(), 0, Principal::HOST, None);
    let route = EventRoute {
        sink: "s",
        event_type: "due",
        route: "r",
    };
    let tick = changes.put_job_event(
        commit,
        crate::types::event::EventType::ScheduleDue,
        "nightly",
        0,
        &[route],
    );
    let (tick, _) = tick.expect("stage the tick");
    let position = SinkPosition::new(tick);
    changes.put_sink_position("s", &position).expect("stage");
    let _ = store.commit(changes).expect("commit");
    save_and_delete_old(&held, (1, 40), (u64::MAX, ALL_EVENTS), false);
    let damaged = |outcome: Result<bool>| matches!(outcome, Err(Error::StoreCorrupted { .. }));
    // Deleted as the oldest, and erased, the event takes a delivery off a count of zero.
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    let deleted = changes.stage_old_events_deletion(
        Ceiling::Bytes(0),
        1,
        &mut Retention::default(),
        None,
        None,
        &|_| false,
    );
    assert!(damaged(deleted), "deleted as the oldest");
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    assert!(damaged(changes.erase_event(tick).map(|()| true)), "erased");
}

pub(super) fn saved_events_give_way_oldest_first_to_their_cap_never_a_commits_own_and_with_no_drift()
 {
    let held = opened(&fresh_folder("event-retention"));
    let cap = 16 * 1024;
    // Commits of 65 events each cross the cap again and again; after each, the events kept are
    // one run up to the newest, starting at the oldest-event mark, counted to the byte, and
    // under the cap.
    let mut saved = Vec::new();
    for round in 1..=12 {
        let (ids, oldest, bytes) = save_and_delete_old(&held, (65, 40), (cap, ALL_EVENTS), false);
        saved.extend(ids);
        let (kept, counted) = kept_events(&held.0);
        assert_eq!(kept[..], saved[saved.len() - kept.len()..], "round {round}");
        assert_eq!(
            kept.first(),
            Some(&oldest),
            "round {round}: the mark is the oldest"
        );
        assert_eq!(counted, bytes, "round {round}: the bill is the bytes kept");
        assert!(bytes <= cap, "round {round}: {bytes} bytes kept");
    }
    assert!(
        kept_events(&held.0).0.len() < saved.len(),
        "older events gave way"
    );
    // An event larger than the cap is kept whole, every older one deleted, and the next commit
    // deletes it.
    let (big, oldest, bytes) = save_and_delete_old(&held, (1, 20_000), (cap, ALL_EVENTS), false);
    assert_eq!((kept_events(&held.0).0, oldest), (big.clone(), big[0]));
    assert!(bytes > cap, "{bytes}");
    let (next, oldest, bytes) = save_and_delete_old(&held, (1, 40), (cap, ALL_EVENTS), false);
    assert!(oldest == next[0] && bytes <= cap, "{oldest} {bytes}");
    // A batch deletes at most its keys.
    save_and_delete_old(&held, (3, 40), (u64::MAX, ALL_EVENTS), false);
    let (before, _) = kept_events(&held.0);
    let (_, oldest, _) = save_and_delete_old(&held, (0, 0), (0, 1), false);
    assert_eq!(
        oldest, before[1],
        "one batch of one key deletes the oldest alone"
    );
    // With every event deleted nothing is counted and the mark is just past the last deleted;
    // the next event begins the run again.
    let (_, oldest, bytes) = save_and_delete_old(&held, (0, 0), (0, ALL_EVENTS), false);
    let last = before[before.len() - 1];
    let past = EventId::new(last.commit(), last.index() + 1);
    assert_eq!((oldest, bytes), (past, 0));
    assert_eq!(kept_events(&held.0), (Vec::new(), 0));
    let (again, oldest, _) = save_and_delete_old(&held, (1, 40), (0, ALL_EVENTS), false);
    assert_eq!(oldest, again[0]);
}

pub(super) fn a_write_through_whose_event_exceeds_the_cap_deletes_all_older_events() {
    let held = opened(&fresh_folder("event-retention-through"));
    save_and_delete_old(&held, (200, 40), (u64::MAX, ALL_EVENTS), false);
    // Its one event is larger than the cap, so all 200 older ones are deleted in its commit.
    let (own, oldest, bytes) =
        save_and_delete_old(&held, (1, 30_000), (16 * 1024, ALL_EVENTS), true);
    assert_eq!(oldest, own[0]);
    assert_eq!(kept_events(&held.0), (own, bytes));
}

pub(super) fn a_commit_written_through_numbers_its_events_on_across_its_parts() {
    let held = opened(&fresh_folder("event-parts"));
    let (store, quota) = &held;
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    store.through(&mut changes);
    let commit = Commit::new(changes.commit_number(), 0, Principal::HOST, None);
    let change = declared(SchemaOp::Create, "CREATE TABLE orders ()");
    // A part is written after each event: the next event still takes the next index.
    let mut saved = Vec::new();
    for _ in 0..3 {
        saved.push(changes.put_event(commit, change).expect("stage an event"));
        changes.put_part(false).expect("write a part");
    }
    let _ = store.commit(changes).expect("commit");
    let ids: Vec<_> = (0..3)
        .map(|index| EventId::new(commit.id(), index))
        .collect();
    assert_eq!(saved, ids);
    let view = store.view().expect("a view");
    let bill = view.saved_event_bytes().expect("the bill");
    assert_eq!(
        kept_events(store),
        (ids.clone(), bill),
        "each part counted once"
    );
    assert_eq!(view.oldest_event_mark().expect("the mark"), ids[0]);
}

pub(super) fn a_commit_deleted_one_event_at_a_time_reads_its_commit_layer_until_its_summary_goes() {
    let held = opened(&fresh_folder("event-layer"));
    let (store, quota) = &held;
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    let commit = Commit::new(
        changes.commit_number(),
        42,
        Principal::of(Subject::id_ref("human", "ann").expect("named")),
        None,
    );
    for op in [SchemaOp::Create, SchemaOp::Alter, SchemaOp::Drop] {
        changes
            .put_event(commit, declared(op, "S"))
            .expect("stage an event");
        if op == SchemaOp::Create {
            let route = EventRoute {
                sink: "s",
                event_type: "due",
                route: "r",
            };
            let (tick, bill) = changes
                .put_job_event(
                    commit,
                    crate::types::event::EventType::ScheduleDue,
                    "nightly",
                    0,
                    &[route],
                )
                .expect("stage a tick");
            changes
                .add_waiting("s", tick, 1, bill)
                .expect("stage the owed delivery");
            let id = super::super::PendingId {
                sink: "s",
                event: tick,
                route: "r",
            };
            changes
                .put_pending(id, super::super::PendingDelivery::FRESH)
                .expect("stage the pending record");
        }
    }
    let names = ["orders".to_owned()];
    let tables = NameList::staged(&names);
    let summary = Change::CommitSummary {
        row_count: 1,
        tables,
    };
    changes
        .put_event(commit, summary)
        .expect("stage the summary");
    let _ = store.commit(changes).expect("commit");
    // A newer summary is outside the age bound.
    let mut changes = ChangeSet::new(store.view().unwrap(), quota).unwrap();
    let later = Commit::new(changes.commit_number(), 44, Principal::HOST, None);
    let later = vec![
        changes
            .put_event(
                later,
                Change::CommitSummary {
                    row_count: 0,
                    tables: NameList::staged(&[]),
                },
            )
            .unwrap(),
    ];
    let _ = store.commit(changes).unwrap();
    let layers = |below| {
        let (view, mut seen) = (store.view().expect("a view"), Vec::new());
        let mut lease = quota.lease(17, "walk").expect("a lease");
        let used = quota.used();
        let mut each = |saved: Saved<'_>| {
            let layer = (saved.commit.at(), saved.commit.principal().into_owned());
            if saved.id.commit() == commit.id() {
                seen.push((saved.id.index(), layer));
            }
            Ok(true)
        };
        view.walk_events_newest_first(below, &mut lease, |_| Ok(()), &mut each)
            .expect("the walk");
        assert_eq!((lease.bytes(), quota.used()), (17, used));
        if !seen.is_empty() {
            let canceled =
                view.walk_events_newest_first(below, &mut lease, |_| Ok(()), &mut |_| {
                    Err(Error::QueryCanceled)
                });
            assert!(matches!(canceled, Err(Error::QueryCanceled)));
            assert_eq!((lease.bytes(), quota.used()), (17, used));
        }
        seen
    };
    let ann = (42, Principal::human("ann").expect("named"));
    // Read below the later commit.
    let below_later = Some(EventId::new(later[0].commit(), 0));
    let inside = Some(EventId::new(commit.id(), 4));
    let delete = |changes: &mut ChangeSet, keys, before, pinned: bool| {
        changes
            .stage_old_events_deletion(
                Ceiling::Unlimited,
                keys,
                &mut Retention::default(),
                None,
                Some(before),
                &|sink| pinned && sink == "s",
            )
            .expect("check age bound")
    };
    let begin = || ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    let expected = |indices: &[u32]| {
        indices
            .iter()
            .map(|&index| (index, ann.clone()))
            .collect::<Vec<_>>()
    };
    let mut changes = begin();
    assert!(!delete(&mut changes, ALL_EVENTS, 42, true));
    assert_eq!(layers(below_later), expected(&[4, 3, 2, 1, 0]));
    // The window spans two deletions and the pinned tick between them.
    assert!(delete(&mut changes, 3, 43, true));
    let _ = store.commit(changes).expect("commit");
    let view = store.view().expect("a view");
    assert_eq!(
        view.oldest_event_mark().expect("the mark"),
        EventId::new(commit.id(), 1)
    );
    assert_eq!(layers(below_later), expected(&[4, 3, 1]));
    assert_eq!(layers(inside), expected(&[3, 1]));
    drop(view);
    // A pending hold leaves its summary readable after later events of the same commit go.
    for (indices, holds) in [(&[4, 1][..], true), (&[4][..], false), (&[][..], false)] {
        let mut changes = begin();
        let keys = if holds { 2 } else { 1 };
        assert!(delete(&mut changes, keys, 43, holds));
        let _ = store.commit(changes).expect("commit");
        assert_eq!(layers(below_later), expected(indices));
    }
    assert_eq!(
        kept_events(store).0,
        later,
        "the later commit's own event stays"
    );
}
