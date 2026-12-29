//! Four listeners serve many processes, independently of the writer's commits.
pub mod channel_support;
mod support;
use channel_support::{Hook, NAMESPACE, PAYLOAD, answering, assert_kind, hook, request};
use contextdb::Error::StatementTimeout;
use contextdb::{CloseError, Database, Error, RequestConnection};
use contextdb::{DatabaseOpenOptions, ReadLimits, ReadSession, request_owner};
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;
use support::Child;
#[test]
fn a_request_is_answered_between_two_processes() {
    const TEST: &str = "a_request_is_answered_between_two_processes";
    if let Some(role) = support::role() {
        return match role.name.as_str() {
            "writer" => channel_support::writer(&role.folder, false),
            "held" => {
                assert_eq!(request(&role.folder, b"hold").unwrap(), b"hold");
                support::say("answered");
            }
            "reader" => {
                for bytes in [b"".as_slice(), PAYLOAD] {
                    assert_eq!(request(&role.folder, bytes).unwrap(), bytes);
                }
                support::say("answered");
            }
            "hundred" => {
                request(&role.folder, PAYLOAD).unwrap();
                support::say("first");
                support::hear();
                for _ in 1..100 {
                    request(&role.folder, PAYLOAD).unwrap();
                }
                support::say("hundredth");
            }
            "ask" | "ask-then-write" => {
                support::say(match request(&role.folder, b"ask") {
                    Ok(answer) => String::from_utf8(answer).unwrap(),
                    Err(error) => format!("{error:?}"),
                });
                if role.name == "ask-then-write" {
                    support::close(support::open(&role.folder));
                    support::say("wrote");
                }
            }
            "release" => {
                // Told to go, it writes its standard error, a pipe a handler waits on, once the
                // endpoint's link is gone.
                support::hear();
                while role.folder.join("writer.sock").symlink_metadata().is_ok() {
                    std::thread::yield_now();
                }
                std::io::Write::write_all(&mut std::io::stderr(), b"!").unwrap();
            }
            _ => panic!("unknown role"),
        };
    }
    let folder = support::folder("channel-processes");
    let mut writer = Child::start(TEST, "writer", &folder);
    writer.expect("serving");
    // Four occupied handlers prove all four listeners exist; later requests must reuse them.
    writer.tell("used");
    let idle: usize = writer.line().unwrap().parse().unwrap();
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(Child::start(TEST, "held", &folder));
        writer.expect("entered");
    }
    writer.tell("used");
    let receiving: usize = writer.line().unwrap().parse().unwrap();
    assert!(receiving >= idle + 4 * (NAMESPACE.len() + b"hold".len()));
    writer.ask("commit", "committed");
    let reader = ReadSession::open(&folder, ReadLimits::default()).unwrap();
    support::assert_rows_are(&reader, 1..=1);
    writer.ask("release", "released");
    for child in &mut held {
        child.expect("answered");
        child.end();
    }
    for _ in 0..12 {
        let mut child = Child::start(TEST, "reader", &folder);
        child.expect("answered");
        child.end();
    }
    writer.ask("threads", "4");
    // One process's hundred requests leave the writer's threads as its first left them.
    let mut hundred = Child::start(TEST, "hundred", &folder);
    hundred.expect("first");
    writer.tell("census");
    let first = writer.line();
    hundred.ask("on", "hundredth");
    writer.tell("census");
    assert_eq!(writer.line(), first, "after one request and a hundred");
    hundred.end();
    writer.ask("commit", "committed");
    support::assert_rows_are(&reader, 1..=2);
    writer.ask("close", "closed");
    writer.end();
    drop(reader);
    connections_are_driven_from_the_handler_its_callbacks_and_a_second_process(&folder);
}
/// The connection rows of `a_request_is_answered_between_two_processes`. This process is the
/// writer; races are driven from the handler, its cancellation callbacks and a second process,
/// never from a thread of the test's own.
fn connections_are_driven_from_the_handler_its_callbacks_and_a_second_process(folder: &Path) {
    const TEST: &str = "a_request_is_answered_between_two_processes";
    let ask = || {
        let mut child = Child::start(TEST, "ask", folder);
        let answer = child.line().unwrap();
        child.end();
        answer
    };
    let db = support::open(folder);
    // Disconnect, then reconnect at once.
    db.serve_requests(NAMESPACE, answering("first"))
        .unwrap()
        .disconnect();
    assert_eq!(ask(), "OwnerNotRunning");
    let connected = db.serve_requests(NAMESPACE, answering("second")).unwrap();
    assert_eq!(ask(), "second");
    connected.disconnect();
    // A disconnect from inside the handler: its own reply is still written.
    let token = Arc::new(Mutex::new(None::<RequestConnection>));
    let own = token.clone();
    let connected = db.serve_requests(
        NAMESPACE,
        hook(move |_| {
            let connection = own.lock().unwrap().take().unwrap();
            connection.disconnect();
            Ok(b"inside".to_vec())
        }),
    );
    *token.lock().unwrap() = Some(connected.unwrap());
    assert_eq!(ask(), "inside");
    assert_eq!(ask(), "OwnerNotRunning");
    // (R7-1) A start that fails after its listeners are launched, with a handler whose drop
    // connects again; and (R8-1) an early refusal with that handler as sole owner. Each drop
    // runs with the slot let go, so the reentrant connection neither deadlocks nor is refused.
    let reentering = |db: &Database| {
        let (clone, noted) = (db.clone(), Arc::new(Mutex::new(None)));
        let dropped = noted.clone();
        let reenter = move || {
            *dropped.lock().unwrap() = Some(clone.serve_requests(NAMESPACE, answering("reentered")))
        };
        (
            Arc::new(Hook(|_: &_| Ok(Vec::new()), Some(Box::new(reenter)))),
            noted,
        )
    };
    let link = folder.join("writer.sock");
    std::fs::create_dir(&link).unwrap();
    let (handler, noted) = reentering(&db);
    assert!(matches!(
        db.serve_requests(NAMESPACE, handler),
        Err(Error::StoreIo { .. })
    ));
    assert!(matches!(
        noted.lock().unwrap().take(),
        Some(Err(Error::StoreIo { .. }))
    ));
    std::fs::remove_dir(&link).unwrap();
    let connected = db.serve_requests(NAMESPACE, answering("after")).unwrap();
    assert_eq!(ask(), "after");
    connected.disconnect();
    let (handler, noted) = reentering(&db);
    let oversized = "x".repeat(65536);
    let refused = db.serve_requests(&oversized, handler);
    let Err(error) = refused else {
        panic!("oversized namespace accepted")
    };
    assert!(matches!(
        error,
        Error::OwnerLimitExceeded {
            bytes: 65536,
            most: 65535,
            ..
        }
    ));
    assert!(
        error.message().contains("namespace has 65536 bytes"),
        "{error}"
    );
    let connected = noted.lock().unwrap().take().unwrap().unwrap();
    assert_eq!(ask(), "reentered");
    connected.disconnect();
    // (R3-4, R4-5) Cancellation callbacks run during the drain, with no lock held: one connects
    // a new handler, one closes another clone and is told `StillHeld`, and a panicking one
    // leaves the rest running. The drain still ends, so a later close returns `Ok`.
    let (served, closed) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(None)));
    let listeners = Arc::new(Mutex::new(Vec::new()));
    let (clone, other) = (db.clone(), Arc::new(Mutex::new(Some(db.clone()))));
    let (rebound, noted, kept) = (served.clone(), closed.clone(), listeners.clone());
    let connected = db.serve_requests(
        NAMESPACE,
        hook(move |cancel| {
            let (clone, rebound) = (clone.clone(), rebound.clone());
            let (other, noted) = (other.clone(), noted.clone());
            let mut kept = kept.lock().unwrap();
            kept.push(cancel.tell_on_cancel(|| panic!("the first callback panics"))?);
            kept.push(cancel.tell_on_cancel(move || {
                let reconnected = clone.serve_requests(NAMESPACE, answering("rebound"));
                *rebound.lock().unwrap() = Some(reconnected);
            })?);
            kept.push(cancel.tell_on_cancel(move || {
                let db = other.lock().unwrap().take().unwrap();
                *noted.lock().unwrap() = Some(matches!(db.close(), Err(CloseError::StillHeld(_))));
            })?);
            Ok(b"armed".to_vec())
        }),
    );
    assert_eq!(ask(), "armed");
    connected.unwrap().disconnect();
    assert_eq!(closed.lock().unwrap().take(), Some(true));
    listeners.lock().unwrap().clear();
    let rebound = served.lock().unwrap().take().unwrap().unwrap();
    assert_eq!(ask(), "rebound");
    rebound.disconnect();
    support::close(db);
    // (R4-5) A close racing a handler that disconnected itself returns only after the handler
    // has returned and its reply is written.
    let db = support::open(folder);
    let (pipe, release) = std::io::pipe().unwrap();
    let (told, disconnected) = mpsc::channel();
    let (token, returned) = (Arc::new(Mutex::new(None)), Arc::new(AtomicBool::new(false)));
    let (own, done, pipe) = (token.clone(), returned.clone(), Mutex::new(pipe));
    let connected = db.serve_requests(
        NAMESPACE,
        hook(move |_| {
            let connection: RequestConnection = own.lock().unwrap().take().unwrap();
            connection.disconnect();
            told.send(()).unwrap();
            pipe.lock().unwrap().read_exact(&mut [0]).unwrap();
            done.store(true, SeqCst);
            Ok(b"late".to_vec())
        }),
    );
    *token.lock().unwrap() = Some(connected.unwrap());
    let mut releaser = Child::start_holding(TEST, "release", folder, release.into());
    let mut asker = Child::start(TEST, "ask-then-write", folder);
    disconnected.recv().unwrap();
    releaser.tell("go");
    support::close(db);
    assert!(
        returned.load(SeqCst),
        "close returned before the handler did"
    );
    asker.expect("late");
    asker.expect("wrote");
    asker.end();
    releaser.end();
    // (R6-2) An external disconnect while the handler drops the last handle: the teardown is
    // left to the disconnect, which runs it once the listener has gone.
    let db = support::open(folder);
    let (pipe, release) = std::io::pipe().unwrap();
    let (told, entered) = mpsc::channel();
    let (keep, pipe) = (Mutex::new(Some(db.clone())), Mutex::new(pipe));
    let connected = db.serve_requests(
        NAMESPACE,
        hook(move |_| {
            told.send(()).unwrap();
            pipe.lock().unwrap().read_exact(&mut [0]).unwrap();
            let last = keep.lock().unwrap().take();
            drop(last);
            Ok(b"kept".to_vec())
        }),
    );
    let connected = connected.unwrap();
    drop(db);
    let mut releaser = Child::start_holding(TEST, "release", folder, release.into());
    let mut asker = Child::start(TEST, "ask-then-write", folder);
    entered.recv().unwrap();
    releaser.tell("go");
    connected.disconnect();
    asker.expect("kept");
    asker.expect("wrote");
    asker.end();
    releaser.end();
    // (R5-2) The handler drops the last handle, once after disconnecting itself and once still
    // connected: the teardown runs on its listener after the reply.
    for disconnecting in [true, false] {
        let db = support::open(folder);
        let state = Arc::new(Mutex::new(None::<(Database, Option<RequestConnection>)>));
        let mine = state.clone();
        let connected = db.serve_requests(
            NAMESPACE,
            hook(move |_| {
                let (last, connection) = mine.lock().unwrap().take().unwrap();
                if let Some(connection) = connection {
                    connection.disconnect();
                }
                drop(last);
                Ok(b"alone".to_vec())
            }),
        );
        let connected = connected.unwrap();
        *state.lock().unwrap() = Some((db, disconnecting.then_some(connected)));
        drop(state);
        let mut asker = Child::start(TEST, "ask-then-write", folder);
        asker.expect("alone");
        asker.expect("wrote");
        asker.end();
    }
}
#[test]
fn each_way_a_request_fails_has_its_kind() {
    const TEST: &str = "each_way_a_request_fails_has_its_kind";
    if let Some(role) = support::role() {
        return match role.name.as_str() {
            "writer" => channel_support::writer(&role.folder, false),
            "malformed" => {
                use std::io::{Read, Write};
                let (_directory, address) = channel_support::socket_address(&role.folder);
                let listener = std::os::unix::net::UnixListener::bind(address).unwrap();
                support::say("listening");
                let (mut socket, _) = listener.accept().unwrap();
                for _ in 0..2 {
                    let mut size = [0; 4];
                    socket.read_exact(&mut size).unwrap();
                    socket
                        .read_exact(&mut vec![0; u32::from_be_bytes(size) as usize])
                        .unwrap();
                }
                socket.write_all(&[255, 0, 0, 0, 0]).unwrap();
            }
            "deadline" => {
                let limits = ReadLimits {
                    statement_timeout: Some(Duration::from_millis(10)),
                    ..ReadLimits::default()
                };
                let answer = request_owner(&role.folder, NAMESPACE, b"hold", &limits);
                assert!(matches!(answer, Err(StatementTimeout)));
                support::say("timed out");
            }
            "committed" => assert_eq!(request(&role.folder, b"commit_hold").unwrap(), b"ok"),
            "closing" | "cut" => {
                let bytes = if role.name == "closing" {
                    b"closing".as_slice()
                } else {
                    b"hold".as_slice()
                };
                support::say("requesting");
                assert_kind(request(&role.folder, bytes).unwrap_err(), &role.name);
                support::say("refused");
            }
            _ => panic!("unknown role"),
        };
    }
    let folder = support::folder("channel-failures");
    let db = support::open(&folder);
    support::close(db);
    assert_kind(request(&folder, b"no listener").unwrap_err(), "absent");
    #[cfg(target_os = "linux")]
    {
        let mut fake = Child::start(TEST, "malformed", &folder);
        fake.expect("listening");
        assert_kind(request(&folder, PAYLOAD).unwrap_err(), "cut");
        fake.end();
    }
    let mut writer = Child::start(TEST, "writer", &folder);
    writer.expect("serving");
    let small_answer = ReadLimits {
        result_bytes: Some(8),
        statement_timeout: None,
        ..ReadLimits::default()
    };
    let small_request = ReadLimits {
        memory: contextdb::MemoryLimit::Bytes(1),
        ..ReadLimits::default()
    };
    let reader = contextdb::ReadSession::open(&folder, ReadLimits::default()).unwrap();
    for (n, (bytes, limits, kind)) in [
        (b"refuse".as_slice(), ReadLimits::default(), "refused"),
        (b"answer".as_slice(), small_answer, "result"),
        ([0_u8; 64].as_slice(), small_request, "large"),
    ]
    .into_iter()
    .enumerate()
    {
        let error = request_owner(&folder, NAMESPACE, bytes, &limits).unwrap_err();
        assert!(!error.to_string().contains("unimplemented"), "{error}");
        assert_kind(error, kind);
        assert_eq!(request(&folder, b"answer").unwrap(), vec![255; 64]);
        support::assert_rows_are(&reader, 1..=n as i64);
        writer.ask("commit", "committed");
        support::assert_rows_are(&reader, 1..=n as i64 + 1);
    }
    // A request's memory given as the default is a reader's 16 MiB; u64::MAX is no size.
    let over = vec![0_u8; (16 << 20) + 1];
    let default = ReadLimits {
        memory: contextdb::MemoryLimit::Default,
        ..ReadLimits::default()
    };
    assert_kind(
        request_owner(&folder, NAMESPACE, &over, &default).unwrap_err(),
        "over default",
    );
    let max = ReadLimits {
        memory: contextdb::MemoryLimit::Bytes(u64::MAX),
        ..ReadLimits::default()
    };
    let refused = request_owner(&folder, NAMESPACE, b"x", &max);
    assert!(
        matches!(refused, Err(Error::InvalidValue { .. })),
        "{refused:?}"
    );
    // A deadline that has passed before the owner could serve the request is a timeout, not a hang.
    let expired = ReadLimits {
        statement_timeout: Some(Duration::ZERO),
        ..ReadLimits::default()
    };
    let late = request_owner(&folder, NAMESPACE, b"answer", &expired);
    assert!(matches!(late, Err(StatementTimeout)), "{late:?}");
    writer.ask("tight", "ready");
    for bytes in [[0; 512].as_slice(), b"huge"] {
        let limits = ReadLimits {
            result_bytes: Some(0),
            ..ReadLimits::default()
        };
        let error = request_owner(&folder, NAMESPACE, bytes, &limits).unwrap_err();
        assert!(
            matches!(error, contextdb::Error::MemoryLimitExceeded { requested_bytes, available_bytes: 0, limit_bytes, .. } if requested_bytes > 0 && limit_bytes > 0),
            "{error:?}"
        );
    }
    // Registering a cancellation listener is refused by the channel's quota, by name, before the
    // listener is stored; dropping listeners gives their storage back.
    writer.ask("snug", "ready");
    assert_eq!(request(&folder, b"answer").unwrap(), vec![255; 64]);
    writer.ask("listen", "listened");
    writer.ask("roomy", "ready");
    assert_eq!(request(&folder, PAYLOAD).unwrap(), PAYLOAD);
    writer.ask("commit", "committed");
    #[cfg(target_os = "linux")]
    {
        // Out of descriptors, each caller is cut at once and no listener is lost: more callers
        // than the four listeners are cut, and once descriptors are free the next is served.
        writer.tell("census");
        let census = writer.line();
        let old = writer.limit("nofile", "64");
        writer.ask("fill", "filled");
        for _ in 0..6 {
            assert_kind(request(&folder, PAYLOAD).unwrap_err(), "cut");
        }
        writer.ask("free", "freed");
        writer.limit("nofile", &old);
        assert_eq!(request(&folder, PAYLOAD).unwrap(), PAYLOAD);
        writer.tell("census");
        assert_eq!(
            writer.line(),
            census,
            "every listener outlives the descriptor limit"
        );
        writer.ask("commit", "committed");
    }
    assert!(
        matches!(request_owner(&folder, "wrong", b"", &ReadLimits::default()), Err(contextdb::Error::OwnerRefused { reason }) if reason.message.contains("namespace"))
    );
    assert!(
        matches!(request(&folder, b"unicode"), Err(contextdb::Error::OwnerRefused { reason }) if reason.message.len() <= u16::MAX as usize && reason.message.ends_with('é'))
    );
    #[cfg(target_os = "linux")]
    {
        use std::io::{Read, Write};
        // Reopened, the writer holds nothing of the answers before: a caller can have its answer
        // before the writer gives back the memory of it.
        writer.ask("roomy", "ready");
        writer.tell("used");
        let idle: usize = writer.line().unwrap().parse().unwrap();
        let (_directory, address) = channel_support::socket_address(&folder);
        let mut active = std::os::unix::net::UnixStream::connect(address).unwrap();
        let line = support::format_line(1, env!("CARGO_PKG_VERSION"));
        let line = line.split(|b| *b == 0).next().unwrap();
        active
            .write_all(
                &[
                    (line.len() as u32).to_be_bytes().as_slice(),
                    line,
                    &(NAMESPACE.len() as u32).to_be_bytes(),
                    NAMESPACE.as_bytes(),
                    &4096_u32.to_be_bytes(),
                    &[0; 4095],
                ]
                .concat(),
            )
            .unwrap();
        loop {
            writer.tell("used");
            if writer.line().unwrap().parse::<usize>().unwrap() >= idle + 4096 {
                break;
            }
            std::thread::yield_now();
        }
        writer.ask("close", "closed");
        let mut reply = Vec::new();
        let _ = active.read_to_end(&mut reply);
        assert!(reply.first().is_none_or(|b| *b != 0));
        writer.end();
        writer = Child::start(TEST, "writer", &folder);
        writer.expect("serving");
    }
    let mut closing = Vec::new();
    for _ in 0..3 {
        let mut child = Child::start(TEST, "closing", &folder);
        child.expect("requesting");
        writer.expect("entered");
        closing.push(child);
    }
    let mut committed = Child::start(TEST, "committed", &folder);
    writer.expect("entered");
    // Connect with no frames while all handlers are held; write only after close returns.
    #[cfg(target_os = "linux")]
    let mut queued = {
        let (_directory, address) = channel_support::socket_address(&folder);
        std::os::unix::net::UnixStream::connect(address).unwrap()
    };
    writer.ask("close", "closed");
    #[cfg(target_os = "linux")]
    {
        assert!(std::io::Write::write_all(&mut queued, b"late frames").is_err());
        let mut reply = [0; 5];
        std::io::Read::read_exact(&mut queued, &mut reply).unwrap();
        assert_eq!(reply, [1, 0, 0, 0, 0]);
    }
    for child in &mut closing {
        child.expect("refused");
        child.end();
    }
    committed.end();
    writer.end();
    assert_eq!(support::int(&reader, "SELECT COUNT(*) FROM committed"), 1);
    assert_kind(request(&folder, b"after close").unwrap_err(), "absent");
    // A severed connection differs from both an orderly shutdown and an absent listener.
    let mut writer = Child::start(TEST, "writer", &folder);
    writer.expect("serving");
    let mut cut = Child::start(TEST, "cut", &folder);
    cut.expect("requesting");
    writer.expect("entered");
    writer.kill();
    cut.expect("refused");
    cut.end();
    // Drop, like close, releases the handler and the store lock before returning.
    let mut writer = Child::start(TEST, "writer", &folder);
    writer.expect("serving");
    let mut deadline = Child::start(TEST, "deadline", &folder);
    deadline.expect("timed out");
    deadline.end();
    assert_eq!(
        request(&folder, b"answer").unwrap(),
        vec![255; 64],
        "after a timeout"
    );
    writer.tell("drop");
    // The handler has entered, unless the time ran out before the request was sent.
    writer.until("closed");
    writer.end();
    // An unavailable optional channel is reported while ordinary writes still work.
    #[cfg(target_os = "linux")]
    {
        let (_directory, socket) = channel_support::socket_address(&folder);
        std::fs::create_dir(&socket).unwrap();
        let db = support::open(&folder);
        assert!(matches!(
            channel_support::register(&db),
            Err(contextdb::Error::WriterSockNotASocket)
        ));
        support::close(db);
        std::fs::remove_dir(socket).unwrap();
    }
    let blocked = folder.join("blocked-channel");
    std::fs::write(&blocked, b"a file, not a directory").unwrap();
    let mut options = DatabaseOpenOptions::default();
    options.channel_dir = Some(blocked.clone());
    let db = support::open_with(&folder, options).expect("channel failure leaves the store usable");
    assert!(matches!(
        channel_support::register(&db),
        Err(contextdb::Error::StoreIo { path, .. }) if path == blocked
    ));
    let before = support::int(&db, "SELECT COUNT(*) FROM t");
    support::assert_rows_are(&db, 1..=before);
    support::insert(&db, before + 1..=before + 1);
    support::assert_rows_are(&db, 1..=before + 1);
    support::close(db);
}
#[test]
fn a_request_that_cannot_reach_a_running_writer_says_why() {
    let folder = support::folder("channel-unreachable");
    let (store, channel) = (folder.join("store"), folder.join("channel"));
    let mut options = DatabaseOpenOptions::default();
    options.channel_dir = Some(channel.clone());
    let db = support::open_with(&store, options).unwrap();
    let _connected = db.serve_requests(NAMESPACE, answering("reached")).unwrap();
    // A file is where the folder of the socket was.
    std::fs::rename(&channel, folder.join("aside")).unwrap();
    std::fs::write(&channel, "").unwrap();
    let error = request(&store, PAYLOAD).unwrap_err();
    assert!(
        matches!(&error, Error::StoreIo { path, .. } if *path == store),
        "{error:?}"
    );
}
#[test]
fn a_two_hundred_character_store_path_reaches_the_writer() {
    const TEST: &str = "a_two_hundred_character_store_path_reaches_the_writer";
    if let Some(role) = support::role() {
        return channel_support::writer(&role.folder, role.name == "custom");
    }
    let base = support::folder("channel-long-path");
    let length = base.as_os_str().len();
    assert!(length < 199, "the fixture leaves room for the store name");
    let folder = base.join("x".repeat(199 - length));
    assert_eq!(folder.as_os_str().len(), 200);
    for role in ["writer", "custom"] {
        let mut writer = Child::start(TEST, role, &folder);
        writer.expect("serving");
        assert_eq!(request(&folder, PAYLOAD).unwrap(), PAYLOAD);
        if role == "custom" {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let mode = |path: &std::path::Path| path.metadata().unwrap().permissions().mode();
            let data = folder.join("data").metadata().unwrap();
            let name = format!("{}-{}.sock", data.dev(), data.ino());
            assert_eq!(
                mode(&folder.join("channel")) & 0o077,
                0,
                "only the owner may enter the channel directory"
            );
            #[cfg(target_os = "linux")]
            let socket = folder.join("channel").join(&name);
            #[cfg(not(target_os = "linux"))]
            let socket = {
                use std::hash::{Hash, Hasher};
                let directory = std::fs::canonicalize(folder.join("channel")).unwrap();
                let mut bytes = [0_u8; 32];
                for seed in 0..4 {
                    let mut hash = std::collections::hash_map::DefaultHasher::new();
                    (seed, &directory, &name).hash(&mut hash);
                    bytes[seed * 8..seed * 8 + 8].copy_from_slice(&hash.finish().to_be_bytes());
                }
                let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
                let mut encoded = String::new();
                for chunk in bytes.chunks(3) {
                    let word = chunk
                        .iter()
                        .fold(0_u32, |word, byte| (word << 8) | u32::from(*byte))
                        << (8 * (3 - chunk.len()));
                    for shift in (0..=chunk.len()).map(|i| 18 - i * 6) {
                        encoded.push(alphabet[((word >> shift) & 63) as usize] as char);
                    }
                }
                std::env::temp_dir().join(encoded)
            };
            assert_eq!(mode(&socket) & 0o077, 0, "only the owner may connect");
        }
        writer.ask("close", "closed");
        writer.end();
    }
}
#[test]
fn a_reader_is_never_answered_by_the_writer_of_another_store() {
    let folders = ["one", "two"].map(support::folder);
    let mut options = DatabaseOpenOptions::default();
    options.channel_dir = Some(support::folder("shared"));
    let [first, second] = folders.each_ref().map(|folder| {
        let db = support::open_with(folder, options.clone()).unwrap();
        let _connected = channel_support::register(&db).unwrap();
        db
    });
    assert!(
        folders
            .iter()
            .all(|f| request(f, PAYLOAD).unwrap() == PAYLOAD)
    );
    support::close(first); // returns while the second is open: each writer has its own name
    assert_kind(request(&folders[0], PAYLOAD).unwrap_err(), "absent");
    assert_eq!(request(&folders[1], PAYLOAD).unwrap(), PAYLOAD);
    support::close(second);
}

/// A writer refuses at once a request whose first frame, the asker's format line, names another
/// store format, naming its own release and the step. The asker
/// of a later release is made with raw frames.
#[cfg(target_os = "linux")]
#[test]
fn a_writer_refuses_a_request_that_names_another_store_format() {
    use std::io::Write;
    let folder = support::folder("request-of-another-format");
    let db = support::open(&folder);
    let serving = channel_support::register(&db).unwrap();
    let line = support::format_line(2, "9.9.9");
    let frame = |bytes: &[u8]| [(bytes.len() as u32).to_be_bytes().as_slice(), bytes].concat();
    let first = frame(line.split(|b| *b == 0).next().unwrap());
    let frames = [first, frame(NAMESPACE.as_bytes()), frame(b"ask")].concat();
    let (_directory, address) = channel_support::socket_address(&folder);
    let mut asker = std::os::unix::net::UnixStream::connect(address).unwrap();
    asker.write_all(&frames).unwrap();
    let mut head = [0; 5];
    asker.read_exact(&mut head).unwrap();
    assert_eq!(head[0], 2, "the writer refuses the request");
    let mut reason = vec![0; u32::from_be_bytes(head[1..].try_into().unwrap()) as usize];
    asker.read_exact(&mut reason).unwrap();
    let reason = String::from_utf8(reason).unwrap();
    let (release, process) = (env!("CARGO_PKG_VERSION"), std::process::id());
    for says in [
        format!("contextdb {release} (store format 1, process {process})"),
        "this contextdb 9.9.9 uses format 2".to_owned(),
        "nothing was changed".to_owned(),
        format!("send the request from contextdb {release}"),
    ] {
        assert!(reason.contains(&says), "{says:?}: {reason}");
    }
    let damage = reason.to_lowercase().contains("corrupt") || reason.contains("reset");
    assert!(!damage, "a format refusal never reads as damage: {reason}");
    drop(serving);
    support::close(db);
}

#[test]
fn the_writer_sends_the_parts_of_a_refusal() {
    let folder = support::folder("writer-refusal");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE parent (id INTEGER PRIMARY KEY)");
    support::run(
        &db,
        "CREATE TABLE child (id INTEGER PRIMARY KEY, p INTEGER REFERENCES parent(id))",
    );
    let writer = db.clone();
    let connected = db
        .serve_requests(
            NAMESPACE,
            hook(move |_| {
                writer
                    .execute("DROP TABLE parent", &contextdb::params! {})
                    .map(|_| Vec::new())
            }),
        )
        .unwrap();
    let error = request(&folder, b"drop").unwrap_err();
    assert_eq!(error.name(), "OwnerRefused");
    assert_eq!(
        error.message(),
        "the writer refused: table 'parent' is referenced by table 'child', so it was not dropped"
    );
    assert_eq!(error.help(), ["drop table 'child' first"]);
    connected.disconnect();
}

#[cfg(target_pointer_width = "64")]
#[test]
fn a_reply_too_long_for_the_wire_reports_its_size() {
    let folder = support::folder("reply-too-long");
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::Unlimited;
    let db = support::open_with(&folder, options).unwrap();
    let connected = db
        .serve_requests(NAMESPACE, hook(|_| Ok(vec![0; 1 << 32])))
        .unwrap();
    let error = request(&folder, b"large").unwrap_err();
    assert_eq!(error.name(), "OwnerRefused");
    assert!(error.message().contains("4294967296"), "{error}");
    connected.disconnect();
}

#[test]
fn the_askers_memory_bounds_the_list_of_helps_it_receives() {
    let folder = support::folder("refusal-memory");
    let db = support::open(&folder);
    let connected = db
        .serve_requests(
            NAMESPACE,
            hook(|_| {
                Err(Error::OwnerRefused {
                    reason: contextdb::Diagnostic {
                        message: "refused".into(),
                        help: vec![String::new(); 1024],
                        ..Default::default()
                    },
                })
            }),
        )
        .unwrap();
    let limits = ReadLimits {
        memory: contextdb::MemoryLimit::Bytes(2048),
        ..ReadLimits::default()
    };
    // The packet fits, but the 1024 String headers alone need much more.
    let error = request_owner(&folder, NAMESPACE, b"", &limits).unwrap_err();
    assert!(
        matches!(
            error,
            Error::MemoryLimitExceeded {
                limit_bytes: 2048,
                ..
            }
        ),
        "{}",
        error.name()
    );
    assert_eq!(request(&folder, b"").unwrap_err().help().len(), 1024);
    connected.disconnect();
}

#[test]
fn a_zero_byte_in_a_writers_diagnostic_arrives_as_a_space() {
    let folder = support::folder("refusal-parts");
    let db = support::open(&folder);
    let connected = db
        .serve_requests(
            NAMESPACE,
            hook(|_| {
                Err(Error::OwnerRefused {
                    reason: contextdb::Diagnostic {
                        message: "bad\0name".into(),
                        note: Some("one\0two".into()),
                        help: vec!["first".into(), "then\0this".into()],
                        usage: Some("write\0this".into()),
                    },
                })
            }),
        )
        .unwrap();
    let fault = request(&folder, b"").unwrap_err().diagnostic();
    assert_eq!(fault.message, "the writer refused: bad name");
    assert_eq!(fault.note.as_deref(), Some("one two"));
    assert_eq!(fault.help, ["first", "then this"]);
    assert_eq!(fault.usage.as_deref(), Some("write this"));
    connected.disconnect();
}
