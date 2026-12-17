use std::path::PathBuf;

use super::Error;

#[test]
fn a_locked_store_names_the_holder_and_the_path() {
    let refusal = Error::DatabaseLocked {
        path: PathBuf::from("./hub"),
    };
    assert_eq!(
        refusal.to_string(),
        "a writer holds the store at ./hub; open a read session to read",
        "the refusal names a writer, no process, and the store, and what a reader does instead"
    );
}

#[test]
fn a_unique_refusal_names_the_table_and_every_column_of_the_rule() {
    let refusal = Error::UniqueViolation {
        table: "t".to_owned(),
        column: "a, b, c".to_owned(),
        key: "1, x, 1".to_owned(),
    };
    assert_eq!(
        refusal.to_string(),
        "unique constraint violation: t (a, b, c) = (1, x, 1)"
    );
}

#[test]
fn a_principal_prints_its_actor_and_whom_it_acted_for() {
    use super::event::{Principal, PrincipalRef, Subject};
    let id = |issuer, name| Subject::id_ref(issuer, name).expect("a named subject");
    let printed = [
        (PrincipalRef::HOST, "host"),
        (PrincipalRef::SYSTEM, "system"),
        (Principal::of(id("agent", "planner")), "agent:planner"),
        (
            Principal::delegated(id("iroh", "node-1"), id("human", "alice")),
            "iroh:node-1 (on behalf of human:alice)",
        ),
    ];
    for (principal, text) in printed {
        assert_eq!(principal.to_string(), text);
        assert_eq!(principal.printed_len(), text.len(), "{text}");
    }
    // An empty issuer or subject names no one.
    for refused in [Subject::id("", "alice"), Subject::id("human", "")] {
        assert!(matches!(refused, Err(super::Error::PrincipalEmpty)));
    }
    // An agent or a person is an id their issuer gave out, and one with an empty name is no
    // one; a handle's principal is borrowed as it is.
    let ann = Principal::agent("ann").expect("named");
    assert_eq!(ann.as_deref(), Principal::of(id("agent", "ann")));
    let bob = Principal::human("bob").expect("named");
    assert_eq!(bob.as_deref(), Principal::of(id("human", "bob")));
    // An empty name is refused, so it can never stand for "no principal".
    for refused in [Principal::agent(""), Principal::human(String::new())] {
        assert!(matches!(refused, Err(super::Error::PrincipalEmpty)));
    }
    assert_eq!(
        <Principal>::try_from(bob.as_deref()).expect("a host's"),
        bob
    );
    // The engine's own principal, as a saved commit names it, cannot be kept as one a handle,
    // reader or sink acts as: alone, or on either side of a delegation.
    let ann = id("agent", "ann");
    for engine in [
        PrincipalRef::SYSTEM,
        Principal::delegated(Subject::System, ann),
        Principal::delegated(ann, Subject::System),
    ] {
        let kept = <Principal>::try_from(engine);
        assert!(
            matches!(kept, Err(super::Error::PrincipalSystem)),
            "{kept:?}"
        );
    }
}

#[test]
fn a_printed_principal_reads_back_one_way_and_is_made_at_its_charged_length() {
    use super::event::{Principal, Subject};
    let id = |issuer, name| Subject::id_ref(issuer, name).expect("a named subject");
    // A name holding the delegation's words, or a colon, prints escaped, so it never reads as
    // another principal.
    let posing = Principal::of(id("agent", "planner (on behalf of human:alice)"));
    let delegated = Principal::delegated(id("agent", "planner"), id("human", "alice"));
    assert_eq!(
        posing.to_string(),
        "agent:planner%20(on%20behalf%20of%20human%3Aalice)"
    );
    assert_eq!(
        delegated.to_string(),
        "agent:planner (on behalf of human:alice)"
    );
    assert_ne!(
        Principal::of(id("a:b", "c")).to_string(),
        Principal::of(id("a", "b:c")).to_string()
    );
    assert_eq!(Principal::of(id("a%3Ab", "c")).to_string(), "a%253Ab:c");
    // The string is made at exactly the length charged for it, however long the names.
    let long = "n: %".repeat(1000);
    for principal in [
        posing,
        delegated,
        Principal::of(id("oidc/okta", &long)),
        Principal::delegated(id(&long, "x"), id("human", &long)),
    ] {
        let printed = principal.printed();
        assert_eq!(printed, principal.to_string());
        assert_eq!(printed.len(), principal.printed_len());
        assert_eq!(printed.capacity(), printed.len());
    }
}
