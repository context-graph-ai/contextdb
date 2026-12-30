use contextdb::{DiskLimit, Error, MemoryLimit, parse_size};

#[test]
fn an_error_fits_in_104_bytes() {
    assert!(size_of::<Error>() <= 104);
}

#[test]
fn a_size_is_read_alike_by_both_limits_and_parse_size() {
    for (text, bytes) in [
        ("512", 512_u64),
        ("512b", 512),
        ("64 KB", 64 << 10),
        ("512m", 512 << 20),
        ("512MB", 512 << 20),
        ("2gb", 2 << 30),
        ("4T", 4 << 40),
        ("4tB", 4 << 40),
        ("18446744073709551613", u64::MAX - 2),
    ] {
        assert_eq!(parse_size(text).unwrap(), bytes, "{text}");
        assert_eq!(
            text.parse::<MemoryLimit>().unwrap(),
            MemoryLimit::Bytes(bytes)
        );
        assert_eq!(text.parse::<DiskLimit>().unwrap(), DiskLimit::Bytes(bytes));
    }
    for text in [
        "64MiB",
        "1.5G",
        "-1",
        "1BB",
        "64M'",
        "16777216T",
        "+1",
        "18446744073709551614",
        "18446744073709551615",
        "18446744073709551616",
    ] {
        assert!(
            matches!(parse_size(text), Err(Error::InvalidValue { .. })),
            "{text}"
        );
        assert!(
            matches!(text.parse::<MemoryLimit>(), Err(Error::InvalidValue { .. })),
            "{text}"
        );
        assert!(
            matches!(text.parse::<DiskLimit>(), Err(Error::InvalidValue { .. })),
            "{text}"
        );
    }
}

#[test]
fn a_timeout_is_distinct_from_a_cancellation() {
    assert_eq!(Error::StatementTimeout.name(), "StatementTimeout");
    assert_eq!(Error::QueryCanceled.name(), "QueryCanceled");
    assert_eq!(
        Error::StatementTimeout.help(),
        ["raise ReadLimits::statement_timeout"]
    );
    assert!(Error::QueryCanceled.help().is_empty());
}

use crate::support;

#[test]
fn a_missing_store_says_how_to_create_it() {
    use contextdb::{Create, DatabaseOpenOptions};
    let folder = support::folder("create-missing").join("missing");
    let open = |create| {
        let mut options = DatabaseOpenOptions::default();
        options.create = create;
        support::open_with(&folder, options)
    };
    let error = open(Create::Never).err().unwrap();
    assert_eq!(error.name(), "StoreMissing");
    assert!(
        error
            .help()
            .iter()
            .any(|line| line.contains("Create::IfMissing")),
        "{error}"
    );
    support::close(open(Create::IfMissing).unwrap());
}

#[test]
fn every_setting_accepts_the_values_its_refusal_suggests() {
    let db = support::open(&support::folder("setting-advice"));
    for (name, example, words, answer) in [
        ("MEMORY_LIMIT", "64M", "UNLIMITED DEFAULT", "64M"),
        ("DISK_LIMIT", "64M", "UNLIMITED", "64M"),
        ("STORAGE_COMPACTION START_RATIO", "0.3", "DEFAULT", "0 to 1"),
        ("STORAGE_COMPACTION STOP_RATIO", "0.01", "DEFAULT", "0 to 1"),
        (
            "STORAGE_COMPACTION MIN_INTERVAL",
            "'10 minutes'",
            "DEFAULT",
            "'10 minutes'",
        ),
        ("UNINDEXED_VECTOR_LIMIT", "10", "DEFAULT", "whole number"),
        (
            "MAINTENANCE_POLL_INTERVAL",
            "'10 minutes'",
            "DEFAULT",
            "'10 minutes'",
        ),
        ("EVENT_RETENTION_SIZE", "64M", "UNLIMITED DEFAULT", "64M"),
        (
            "EVENT_RETENTION_AGE",
            "'10 minutes'",
            "UNLIMITED DEFAULT",
            "'10 minutes'",
        ),
        ("EVENT_INLINE_LIMIT", "64M", "UNLIMITED DEFAULT", "64M"),
        ("CASCADE_DEPTH_LIMIT", "0", "DEFAULT", "whole number"),
        ("STATEMENT_STATISTICS_LIMIT", "0", "DEFAULT", "whole number"),
    ] {
        let set = |value| format!("SET {name} {value}");
        let error = support::refusal(&db, &set("foo"));
        assert_eq!(error.name(), "InvalidValue", "{error}");
        assert_eq!(error.message(), format!("invalid value for {name}: 'foo'"));
        let help = error.help().join(" ");
        assert!(help.contains(answer), "{name}: {help}");
        support::run(&db, &set(example));
        for word in ["DEFAULT", "UNLIMITED"] {
            let taken = words.split_whitespace().any(|w| w == word);
            assert_eq!(help.contains(word), taken, "{name}: {help}");
            if taken {
                support::run(&db, &set(word));
            }
        }
    }
}

#[test]
fn a_stray_quote_cannot_disable_a_limit() {
    for text in ["'UNLIMITED", "unlimited'"] {
        assert!(
            matches!(text.parse::<MemoryLimit>(), Err(Error::InvalidValue { .. })),
            "{text}"
        );
        assert!(
            matches!(text.parse::<DiskLimit>(), Err(Error::InvalidValue { .. })),
            "{text}"
        );
    }
}
