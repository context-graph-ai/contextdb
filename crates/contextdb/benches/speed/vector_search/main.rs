//! Measures similarity search as the store grows and while it is written to: its time, its recall
//! against EXACT, and the size of the store. Prints one number per line as `name value unit`.
//!
//! - [`generated`]: on generated vectors, from 20,000 to 20 million.
//! - [`passages`]: on a dump of real search passages, in a table of six columns.
//! - [`declared`]: on the same dump, in Context Graph's own tables and by its own statements.
//!
//! The head of each says what it does.

#[path = "../support/consumer.rs"]
pub mod consumer;
mod declared;
#[path = "../support/passages.rs"]
pub mod dump;
mod generated;
mod passages;
#[path = "../../../tests/support/sightings.rs"]
mod sightings;
#[path = "../../support/mod.rs"]
pub mod support;

use std::path::Path;

use support::{Fallible, usage};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

const USAGE: &str = "vector_search small|index <folder>
       vector_search synthetic|sightings <rows> <folder> | sightings <rows> --contexts <n> <folder>
       vector_search rebuild <rows> <folder> | bound <rows> <store>
       vector_search passages <dump folder> <answers folder> <folder> [sq8][,tail]
       vector_search single <dump folder> <folder>
       vector_search declared <dump folder> <answers folder> <folder>";

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        ["first", store, prefix, question] => {
            generated::first(Path::new(store), prefix, Path::new(question))
        }
        ["first_passages", kind, dump, store] => {
            passages::first(kind, Path::new(dump), Path::new(store))
        }
        ["bound", rows, store] => generated::bound(rows.parse()?, Path::new(store)),
        ["single", dump, folder] => passages::single(Path::new(dump), empty(folder)?),
        ["passages", dump, answers, folder] => {
            passages::whole(Path::new(dump), Path::new(answers), empty(folder)?, "")
        }
        ["passages", dump, answers, folder, extras] => {
            passages::whole(Path::new(dump), Path::new(answers), empty(folder)?, extras)
        }
        ["declared", dump, answers, folder] => {
            declared::declared(Path::new(dump), Path::new(answers), empty(folder)?)
        }
        ["small", folder] => generated::small(empty(folder)?),
        ["index", folder] => {
            let folder = empty(folder)?;
            generated::synthetic_case(1_000_000, &folder.join("synthetic"))?;
            generated::sightings_case(1_000_000, &folder.join("sightings"))
        }
        ["sightings", rows, "--contexts", contexts, folder] => {
            generated::contexts_case(rows.parse()?, contexts.parse()?, empty(folder)?)
        }
        ["synthetic", rows, folder] => generated::synthetic_case(rows.parse()?, empty(folder)?),
        ["sightings", rows, folder] => generated::sightings_case(rows.parse()?, empty(folder)?),
        ["rebuild", rows, folder] => generated::rebuild_case(rows.parse()?, empty(folder)?),
        _ => usage(USAGE),
    }
}

/// This folder, made when it is missing; one that holds anything stops the program.
fn empty(folder: &str) -> Fallible<&Path> {
    support::must_be_empty(Path::new(folder));
    support::create(Path::new(folder))
}
