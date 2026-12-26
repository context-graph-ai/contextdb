use super::*;
use std::time::Duration;
#[test]
fn a_refusal_is_read_even_when_the_owner_has_stopped_reading_requests() {
    let limits = ReadLimits::default();
    let memory = crate::memory::reader_ceiling(limits.memory);
    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    for status in [Some(1), Some(2), None] {
        let (client, mut owner) = UnixStream::pair().unwrap();
        if let Some(status) = status {
            owner.write_all(&[status, 0, 0, 0, 0]).unwrap();
        }
        drop(owner); // All request writes now fail; any buffered status remains readable.
        let error = exchange(client, "opaque", b"request", &limits, memory, &quota).unwrap_err();
        assert!(matches!(
            (status, error),
            (Some(1), Error::OwnerNotServing)
                | (Some(2), Error::OwnerRefused { .. })
                | (None, Error::OwnerDisconnected)
        ));
    }
}
struct Echo;
impl OwnerRequestHandler for Echo {
    fn handle(&self, _: &str, request: &[u8], _: &OwnerReadCancellation) -> Result<Vec<u8>> {
        Ok(request.to_vec())
    }
}
#[test]
fn a_channel_listens_in_its_own_directory_when_it_fits_and_closes_after_that_directory_moves() {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let temp = Path::new("/t");
    // The whole socket path at the limit stays in the directory; one byte more goes to `temp`.
    let fits = PathBuf::from(format!("/{}", "d".repeat(93)));
    assert_eq!(
        address_in(&fits, "1-2.sock", temp).unwrap(),
        fits.join("1-2.sock")
    );
    assert_eq!(fits.join("1-2.sock").as_os_str().len(), 103);
    let long = PathBuf::from(format!("/{}", "d".repeat(94)));
    let hashed = address_in(&long, "1-2.sock", temp).unwrap();
    assert!(hashed.starts_with(temp) && hashed == address_in(&long, "1-2.sock", temp).unwrap());
    // Under `/tmp`, not a runner's long temporary directory, so the short directory stays short.
    let scratch = Path::new("/tmp").join(format!("cdb-ch-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&scratch);
    // A store path of 200 bytes, with a short channel directory reached through an alias.
    let store = scratch.join("s".repeat(199 - scratch.as_os_str().len()));
    let (short, alias, moved) = (
        scratch.join("c"),
        scratch.join("alias"),
        scratch.join("moved"),
    );
    std::fs::create_dir_all(&short).unwrap();
    std::os::unix::fs::symlink(&short, &alias).unwrap();
    let options = crate::DatabaseOpenOptions {
        channel_dir: Some(alias.clone()),
        ..Default::default()
    };
    let open = || crate::Database::open_with_options(&store, options.clone()).unwrap();
    let serve = |db: &crate::Database| db.serve_requests("echo", Arc::new(Echo));
    let ask = || request_owner(&store, "echo", b"ping", &ReadLimits::default());
    let db = open();
    let _connected = serve(&db).unwrap();
    let data = store.join("data").metadata().unwrap();
    let name = format!("{}-{}.sock", data.dev(), data.ino());
    let endpoint = Endpoint::new(&alias, &store).unwrap();
    assert_eq!(endpoint.directory, std::fs::canonicalize(&short).unwrap());
    let address = address_in(&endpoint.directory, &name, temp).unwrap();
    assert_eq!(address, endpoint.directory.join(&name));
    // Answer, move the directory while the listeners are idle and put a file at the old socket
    // name, then close in bounded time: the moved socket goes and the new file stays.
    assert_eq!(ask().unwrap(), b"ping");
    let live = short.join(&name).symlink_metadata().unwrap();
    assert!(
        live.file_type().is_socket(),
        "the socket is in its directory"
    );
    std::fs::rename(&short, &moved).unwrap();
    std::fs::create_dir(&short).unwrap();
    std::fs::write(short.join(&name), b"sentinel").unwrap();
    let (closed, close) = std::sync::mpsc::channel();
    system::launch(None, move || {
        drop(db);
        let _ = closed.send(());
    })
    .unwrap();
    close
        .recv_timeout(Duration::from_secs(30))
        .expect("the writer closes");
    assert_eq!(std::fs::read(short.join(&name)).unwrap(), b"sentinel");
    assert!(!moved.join(&name).exists(), "the moved socket is removed");
    // A fresh writer holds the store, but leaves a file that is not a socket where its own
    // would go; once that file is gone it serves and answers.
    let db = open();
    assert!(matches!(serve(&db), Err(Error::WriterSockNotASocket)));
    assert_eq!(std::fs::read(short.join(&name)).unwrap(), b"sentinel");
    std::fs::remove_file(short.join(&name)).unwrap();
    let _connected = serve(&db).unwrap();
    assert_eq!(ask().unwrap(), b"ping");
    drop(db);
    std::fs::remove_dir_all(&scratch).unwrap();
}
