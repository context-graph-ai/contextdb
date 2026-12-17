//! Who a handle acts as, and so who made each commit it writes: the actor, and the one it acted
//! for when it acted for someone else. A handle that names no one acts as the host process
//! that opened the store, so every saved commit names someone.
//!
//! A principal says who acts. What it may see or write is decided apart from it: by the
//! handle's Contexts and scope labels, and on a table with an access list by the grants of the
//! actor, which `query/visible.rs` reads by the actor's issuer (`agent` or `human`) and
//! subject. `store/events.rs` keeps the principal in a commit's summary, and `SHOW EVENTS`
//! prints it in its `principal` column.
//!
//! A printed principal reads back one way only. Inside an issuer or a subject, `%`, `:` and the
//! space print as `%25`, `%3A` and `%20`, so the colon after the issuer and the words
//! ` (on behalf of ` are never part of a name. Names without them, such as `agent:planner` or
//! `oidc/okta:00u123`, print as they are.

use std::fmt::{self, Write as _};

use super::{Error, Result};

/// The issuer of the agents' names, and of the people's, that access lists grant to.
pub(crate) const AGENT: &str = "agent";
pub(crate) const HUMAN: &str = "human";

/// Who acts, and whom they act for when they act for someone else.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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

    /// The bytes a newly shared copy of the principal holds: its texts, and the shared
    /// allocation with its two reference counts.
    pub(crate) fn shared_bytes(&self) -> u64 {
        let texts = |subject: &Subject| match subject {
            Subject::Id(issued) => issued.issuer.capacity() + issued.subject.capacity(),
            Subject::Host | Subject::System => 0,
        };
        let on_behalf_of = self.on_behalf_of.as_ref().map_or(0, texts);
        (2 * size_of::<usize>() + size_of::<Self>() + texts(&self.actor) + on_behalf_of) as u64
    }
}

/// A borrowed principal kept as one that owns its texts.
impl From<PrincipalRef<'_>> for Principal {
    fn from(principal: PrincipalRef<'_>) -> Self {
        principal.map(str::to_owned)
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

    /// The same principal with its texts changed by `f`. Crate-only, as [`Subject::map`] is.
    pub(crate) fn map<T>(self, mut f: impl FnMut(S) -> T) -> Principal<T> {
        Principal {
            actor: self.actor.map(&mut f),
            on_behalf_of: self.on_behalf_of.map(|subject| subject.map(f)),
        }
    }
}

impl<S: AsRef<str>> Principal<S> {
    /// The same principal, borrowing its texts: a commit borrows its handle's this way.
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Subject<S = String> {
    /// The host process that opened the store, acting through a handle that names no one.
    Host,
    /// The engine itself, such as a schedule's callback or the engine's own bookkeeping.
    /// Marked `#[non_exhaustive]` so only the engine can construct it; callers can still match
    /// `Subject::System { .. }` or call [`Subject::is_system`] when reading saved events.
    #[non_exhaustive]
    System,
    /// A name an issuer gave out, made by [`Subject::id`], [`Subject::agent`] or
    /// [`Subject::human`].
    Id(Issued<S>),
}

/// A name an issuer gave out: the issuer, and the subject it names. Neither is empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Issued<S = String> {
    issuer: S,
    subject: S,
}

impl<S: AsRef<str>> Issued<S> {
    /// Who gave the name out, such as `agent` or `oidc/okta`.
    pub fn issuer(&self) -> &str {
        self.issuer.as_ref()
    }

    /// Whom the issuer named, such as `planner`.
    pub fn subject(&self) -> &str {
        self.subject.as_ref()
    }
}

impl Subject {
    /// The name `issuer` gave out as `subject`; refused with [`Error::PrincipalEmpty`] when
    /// either is empty, since it would name no one.
    pub fn id(issuer: impl Into<String>, subject: impl Into<String>) -> Result<Self> {
        let (issuer, subject) = (issuer.into(), subject.into());
        if issuer.is_empty() || subject.is_empty() {
            return Err(Error::PrincipalEmpty);
        }
        Ok(Self::Id(Issued { issuer, subject }))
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
    /// Borrows a validated issuer and subject for zero-copy decoding; refused with
    /// [`Error::PrincipalEmpty`] when either is empty.
    pub(crate) fn id_ref(issuer: &'a str, subject: &'a str) -> Result<Self> {
        if issuer.is_empty() || subject.is_empty() {
            return Err(Error::PrincipalEmpty);
        }
        Ok(Self::Id(Issued { issuer, subject }))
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
            Self::Id(Issued { issuer, subject }) => Subject::Id(Issued {
                issuer: f(issuer),
                subject: f(subject),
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
            Self::Id(issued) => Subject::Id(Issued {
                issuer: issued.issuer(),
                subject: issued.subject(),
            }),
        }
    }

    /// The length of the subject as it prints.
    fn printed_len(&self) -> usize {
        match self {
            Self::Host => "host".len(),
            Self::System => "system".len(),
            Self::Id(issued) => escaped_len(issued.issuer()) + 1 + escaped_len(issued.subject()),
        }
    }
}

/// Printed as `host`, `system`, or `<issuer>:<subject>`, each of the two escaped.
impl<S: AsRef<str>> fmt::Display for Subject<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Host => f.write_str("host"),
            Self::System => f.write_str("system"),
            Self::Id(issued) => {
                let (issuer, subject) = (Escaped(issued.issuer()), Escaped(issued.subject()));
                write!(f, "{issuer}:{subject}")
            }
        }
    }
}

/// The characters escaped inside an issuer or a subject, and what each prints as. Each is one
/// byte, and prints as three.
const ESCAPES: [(char, &str); 3] = [('%', "%25"), (':', "%3A"), (' ', "%20")];

fn escape(c: char) -> Option<&'static str> {
    ESCAPES
        .iter()
        .find(|(escaped, _)| *escaped == c)
        .map(|(_, code)| *code)
}

/// An issuer or a subject as it prints, its escaped characters written as their codes.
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
