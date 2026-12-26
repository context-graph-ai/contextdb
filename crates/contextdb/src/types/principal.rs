//! Who a handle acts as, and so who made each commit it writes: the actor, and the one it acted
//! for when it acted for someone else. A handle that names no one acts as the host process
//! that opened the store, so every saved commit names someone.
//!
//! A principal says who acts. What it may see or write is decided apart from it: by the
//! handle's Contexts and scope labels, and on a table with an access list by the grants of the
//! actor, which `query/row_visibility.rs` reads by the actor's issuer (`agent` or `human`) and
//! name. `store/events.rs` keeps the principal in a commit's summary, and `SHOW EVENTS`
//! prints it in its `principal` column.
//!
//! A printed principal reads back one way only. Inside an issuer or a name, `%`, `:` and the
//! space print as `%25`, `%3A` and `%20`, so the colon after the issuer and the words
//! ` (on behalf of ` are never part of a name. Names without them, such as `agent:planner` or
//! `oidc/okta:00u123`, print as they are.

use std::fmt::{self, Write as _};

use super::{Error, Result};

/// The issuers [`Principal::agent`] and [`Principal::human`] name their subjects under.
const AGENT: &str = "agent";
const HUMAN: &str = "human";

/// Who acts, and whom they act for when they act for someone else.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(bound(deserialize = "Subject<S>: serde::Deserialize<'de>"))]
pub struct Principal<S = String> {
    actor: Subject<S>,
    on_behalf_of: Option<Subject<S>>,
}

/// A principal borrowed from a handle or from a saved event.
pub type PrincipalRef<'a> = Principal<&'a str>;

impl Principal {
    /// The agent named `name`, acting for itself; refused with [`Error::PrincipalEmpty`] when the
    /// name is empty.
    pub fn agent(name: impl Into<String>) -> Result<Self> {
        Subject::agent(name).map(Self::of)
    }

    /// The person named `name`, acting for themself; refused with [`Error::PrincipalEmpty`] when
    /// the name is empty.
    pub fn human(name: impl Into<String>) -> Result<Self> {
        Subject::human(name).map(Self::of)
    }

    /// The allocation retained by sharing this principal, including any spare string capacity.
    pub(crate) fn shared_bytes(&self) -> u64 {
        self.allocation(String::capacity)
    }
}

/// A borrowed principal kept as one that owns its texts, such as one a saved commit names.
/// Refused with [`Error::PrincipalSystem`] when the engine itself acts or is acted for: no
/// handle, reader or sink may act as the engine, so a host cannot keep the engine's principal
/// from a saved commit and write as it.
impl TryFrom<PrincipalRef<'_>> for Principal {
    type Error = Error;

    fn try_from(principal: PrincipalRef<'_>) -> Result<Self> {
        let names_system = principal.actor.is_system()
            || principal
                .on_behalf_of
                .is_some_and(|subject| subject.is_system());
        match names_system {
            true => Err(Error::PrincipalSystem),
            false => Ok(principal.into_owned()),
        }
    }
}

impl PrincipalRef<'_> {
    /// A shared copy owns exactly the bytes of the borrowed texts.
    pub(crate) fn shared_bytes(&self) -> u64 {
        self.allocation(|text| text.len())
    }

    /// The same principal owning its texts, the engine's own included. Crate-only, for the
    /// engine's bookkeeping; a host keeps one through `TryFrom`, which refuses the engine.
    pub(crate) fn into_owned(self) -> Principal {
        self.map(str::to_owned)
    }
}

impl<S> Principal<S> {
    /// The host process, through a handle that names no one.
    pub const HOST: Self = Self::of(Subject::Host);
    /// The engine itself. Crate-only so host callers cannot stamp commits as the engine.
    pub(crate) const SYSTEM: Self = Self::of(Subject::System);

    /// `actor`, acting for itself.
    pub const fn of(actor: Subject<S>) -> Self {
        Self {
            actor,
            on_behalf_of: None,
        }
    }

    /// `actor`, acting for `on_behalf_of`.
    pub const fn delegated(actor: Subject<S>, on_behalf_of: Subject<S>) -> Self {
        Self {
            actor,
            on_behalf_of: Some(on_behalf_of),
        }
    }

    /// Who acted.
    pub const fn actor(&self) -> &Subject<S> {
        &self.actor
    }

    /// Whom the actor acted for; `None` when it acted for itself.
    pub const fn on_behalf_of(&self) -> Option<&Subject<S>> {
        self.on_behalf_of.as_ref()
    }

    /// The owned principal, both reference counts and the texts of both subjects.
    fn allocation(&self, bytes: impl Fn(&S) -> usize) -> u64 {
        let texts = |subject: &Subject<S>| match subject {
            Subject::Id(id) => bytes(&id.issuer) + bytes(&id.name),
            Subject::Host | Subject::System => 0,
        };
        let shared = size_of::<(Principal, [usize; 2])>();
        (shared + texts(&self.actor) + self.on_behalf_of.as_ref().map_or(0, texts)) as u64
    }

    /// The same principal with its texts changed by `f`. Crate-only, as [`Subject::map`] is.
    pub(crate) fn map<T>(self, mut f: impl FnMut(S) -> T) -> Principal<T> {
        Principal {
            actor: self.actor.map(&mut f),
            on_behalf_of: self.on_behalf_of.map(|subject| subject.map(f)),
        }
    }
}

impl<S: AsRef<str>> Principal<S> {
    /// The same principal, its issuer and name texts borrowed rather than copied: a commit
    /// borrows its handle's principal this way.
    pub fn as_deref(&self) -> PrincipalRef<'_> {
        Principal {
            actor: self.actor.as_deref(),
            on_behalf_of: self.on_behalf_of.as_ref().map(Subject::as_deref),
        }
    }

    /// The length of the principal as it prints.
    pub(crate) fn printed_len(&self) -> usize {
        let on_behalf_of = self.on_behalf_of.as_ref().map_or(0, |subject| {
            " (on behalf of ".len() + subject.printed_len() + ")".len()
        });
        self.actor.printed_len() + on_behalf_of
    }

    /// The principal as it prints, in a string of exactly its length, which callers charge
    /// with [`Self::printed_len`] before they make it.
    pub(crate) fn printed(&self) -> String {
        let mut text = String::with_capacity(self.printed_len());
        write!(text, "{self}").expect("writing to a string does not fail");
        text
    }
}

/// Printed as the actor, followed by ` (on behalf of <subject>)` when it acted for someone else.
impl<S: AsRef<str>> fmt::Display for Principal<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.actor)?;
        match &self.on_behalf_of {
            Some(subject) => write!(f, " (on behalf of {subject})"),
            None => Ok(()),
        }
    }
}

/// One actor that can be named: the host process that opened the store, the engine itself, or
/// a name an issuer gave out, such as `agent:planner`, `human:alice`, `iroh:<node id>` or
/// `oidc/okta:<subject id>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(bound(deserialize = "IssuedSubject<S>: serde::Deserialize<'de>"))]
pub enum Subject<S = String> {
    /// The host process that opened the store, acting through a handle that names no one.
    Host,
    /// The engine itself, such as a schedule's callback or the engine's own bookkeeping.
    /// Marked `#[non_exhaustive]` so only the engine can construct it; callers can still match
    /// `Subject::System { .. }` or call [`Subject::is_system`] when reading saved events. A
    /// principal naming it cannot be kept as an owned [`Principal`], the only kind a handle,
    /// reader or sink is given, so no host writes as the engine.
    #[non_exhaustive]
    #[serde(skip_deserializing)]
    System,
    /// A name an issuer gave out, made by [`Subject::id`], [`Subject::agent`] or
    /// [`Subject::human`].
    Id(IssuedSubject<S>),
}

/// A subject named by an issuer: the issuer, and the name it gave out. Neither is empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
pub struct IssuedSubject<S = String> {
    issuer: S,
    name: S,
}

impl<S: AsRef<str>> IssuedSubject<S> {
    /// Who gave the name out, such as `agent` or `oidc/okta`.
    pub fn issuer(&self) -> &str {
        self.issuer.as_ref()
    }

    /// The name the issuer gave out, such as `planner`.
    pub fn name(&self) -> &str {
        self.name.as_ref()
    }

    /// The subject `issuer` named `name`; refused with [`Error::PrincipalEmpty`] when either
    /// is empty, since it would name no one.
    fn named(issuer: S, name: S) -> Result<Self> {
        let issued = Self { issuer, name };
        issued.check()?;
        Ok(issued)
    }

    /// Refuses an empty issuer or name with [`Error::PrincipalEmpty`].
    pub(crate) fn check(&self) -> Result<()> {
        match self.issuer.as_ref().is_empty() || self.name.as_ref().is_empty() {
            true => Err(Error::PrincipalEmpty),
            false => Ok(()),
        }
    }
}

impl Subject {
    /// The subject `issuer` named `name`; refused with [`Error::PrincipalEmpty`] when either
    /// is empty, since it would name no one.
    pub fn id(issuer: impl Into<String>, name: impl Into<String>) -> Result<Self> {
        IssuedSubject::named(issuer.into(), name.into()).map(Self::Id)
    }

    /// The agent named `name`; refused with [`Error::PrincipalEmpty`] when the name is empty.
    pub fn agent(name: impl Into<String>) -> Result<Self> {
        Self::id(AGENT, name)
    }

    /// The person named `name`; refused with [`Error::PrincipalEmpty`] when the name is empty.
    pub fn human(name: impl Into<String>) -> Result<Self> {
        Self::id(HUMAN, name)
    }
}

impl<'a> Subject<&'a str> {
    /// Borrows a validated issuer and name for zero-copy decoding; refused with
    /// [`Error::PrincipalEmpty`] when either is empty.
    pub(crate) fn id_ref(issuer: &'a str, name: &'a str) -> Result<Self> {
        IssuedSubject::named(issuer, name).map(Self::Id)
    }
}

impl<S> Subject<S> {
    /// Whether this subject is the engine itself (`Subject::System`).
    pub const fn is_system(&self) -> bool {
        matches!(self, Self::System)
    }

    /// The same subject with its texts changed by `f`. Crate-only: `f` may give an empty text,
    /// which no subject a caller holds may have.
    pub(crate) fn map<T>(self, mut f: impl FnMut(S) -> T) -> Subject<T> {
        match self {
            Self::Host => Subject::Host,
            Self::System => Subject::System,
            Self::Id(IssuedSubject { issuer, name }) => Subject::Id(IssuedSubject {
                issuer: f(issuer),
                name: f(name),
            }),
        }
    }
}

impl<S: AsRef<str>> Subject<S> {
    /// The same subject, borrowing its texts.
    pub fn as_deref(&self) -> Subject<&str> {
        match self {
            Self::Host => Subject::Host,
            Self::System => Subject::System,
            Self::Id(issued) => Subject::Id(IssuedSubject {
                issuer: issued.issuer(),
                name: issued.name(),
            }),
        }
    }

    /// The length of the subject as it prints.
    fn printed_len(&self) -> usize {
        match self {
            Self::Host => "host".len(),
            Self::System => "system".len(),
            Self::Id(issued) => escaped_len(issued.issuer()) + 1 + escaped_len(issued.name()),
        }
    }
}

/// Printed as `host`, `system`, or `<issuer>:<name>`, each of the two escaped.
impl<S: AsRef<str>> fmt::Display for Subject<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Host => f.write_str("host"),
            Self::System => f.write_str("system"),
            Self::Id(issued) => {
                let (issuer, name) = (Escaped(issued.issuer()), Escaped(issued.name()));
                write!(f, "{issuer}:{name}")
            }
        }
    }
}

/// The characters escaped inside an issuer or a name, and what each prints as. Each is one
/// byte, and prints as three.
const ESCAPES: [(char, &str); 3] = [('%', "%25"), (':', "%3A"), (' ', "%20")];

fn escape(c: char) -> Option<&'static str> {
    ESCAPES
        .iter()
        .find(|(escaped, _)| *escaped == c)
        .map(|(_, code)| *code)
}

/// An issuer or a name as it prints, its escaped characters written as their codes.
struct Escaped<'a>(&'a str);

impl fmt::Display for Escaped<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut start = 0;
        for (at, c) in self.0.char_indices() {
            if let Some(code) = escape(c) {
                f.write_str(&self.0[start..at])?;
                f.write_str(code)?;
                start = at + 1;
            }
        }
        f.write_str(&self.0[start..])
    }
}

/// The length of `text` as it prints.
fn escaped_len(text: &str) -> usize {
    let escaped = text.chars().filter(|c| escape(*c).is_some()).count();
    text.len() + 2 * escaped
}

impl<'de> serde::Deserialize<'de> for IssuedSubject {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        struct Fields {
            issuer: String,
            name: String,
        }
        let fields = Fields::deserialize(deserializer)?;
        Self::named(fields.issuer, fields.name).map_err(serde::de::Error::custom)
    }
}
