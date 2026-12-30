//! The memory and disk limits for the subject of `behaviour/channel.rs`.

use crate::support;
use crate::support::channel_support;
use channel_support::{NAMESPACE, hook, request};
use contextdb::Error;
use contextdb::{ReadLimits, request_owner};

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
