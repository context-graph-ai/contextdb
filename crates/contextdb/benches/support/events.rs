//! A table of small notes whose inserts are events for connected sinks: what the cost of a
//! delivery and its speed are both measured on.

use contextdb::{Database, Result, params};

use super::Values;

/// A table of small notes, with the rows of `ids` in one commit.
pub fn notes(db: &Database, ids: std::ops::Range<i64>) -> Result<()> {
    db.execute(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
        &params! {},
    )?;
    let tx = db.transaction()?;
    for id in ids {
        tx.execute(INSERT_NOTE, &note(id))?;
    }
    tx.commit()
}

/// Adds one note.
pub const INSERT_NOTE: &str = "INSERT INTO notes VALUES ($id, $body)";

/// Changes the text of the note with this id.
pub const CHANGE_NOTE: &str =
    "UPDATE notes SET body = 'a changed note, as long as it was before' WHERE id = $id";

/// The values [`INSERT_NOTE`] is run with.
pub fn note(id: i64) -> Values {
    params! { "id" => id, "body" => "a note of some forty bytes, always the same" }
}

/// Routes the event of every new note to each of the sinks `s0`, `s1` and on.
pub fn route(db: &Database, sinks: usize) -> Result<()> {
    let tx = db.transaction()?;
    tx.execute("CREATE EVENT TYPE made WHEN INSERT ON notes", &params! {})?;
    for n in 0..sinks {
        tx.execute(&format!("CREATE SINK s{n} TYPE callback"), &params! {})?;
        let route = format!("CREATE ROUTE r{n} EVENT made TO s{n}");
        tx.execute(&route, &params! {})?;
    }
    tx.commit()
}

/// Connects code to sink `s<n>` that runs `each` for an event and answers `success`.
pub fn connect(db: &Database, n: usize, each: impl Fn() + Send + Sync + 'static) -> Result<()> {
    let code = move |_, _, response: contextdb::SinkResponse| {
        each();
        response.success();
    };
    db.connect_sink(&format!("s{n}"), None, code).map(drop)
}
