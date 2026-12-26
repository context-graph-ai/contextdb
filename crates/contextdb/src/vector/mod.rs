//! Vector search on disk: the store grows, the memory a search needs does not.
//!
//! A clustered index on disk, made with IVF. Similar vectors form a group, each group has a
//! centroid, and the vectors of a group lie next to each other in the file. A search reads
//! only the groups nearest to it.
//!
//! ```text
//! What happens to a vector
//!   saved      a1 | c1 | b1 | a2 | c2 | b2 | a3     each on its own
//!   in blocks  [a1 c1 b1 a2] [c2 b2 a3]             one read brings many, in arrival order
//!   train      A, B, C                              the centroids are found, from a sample
//!   assign     a1→A  c1→C  b1→B ..                  each vector gets the nearest centroid
//!   grouped    [a1 a2 a3] [b1 b2] [c1 c2]           written again, ordered by group
//!
//! What a search reads, for 1 million vectors of 768 numbers
//!   centroids                 3 MB   all
//!   one bit per number      100 MB   only the nearest groups
//!   one byte per number     800 MB   only vectors that can still be among the nearest
//!   the vector in its row     3 GB   only the few that are left; it decides the distance
//!   Vectors that are in no group yet are compared too, so none is missed.
//! ```
//!
//! `query` tells this module, row by row, which rows a reader may see, and a row is in an answer
//! only with the distance `query` worked out from the row's stored vector.
//!
//! The one-byte copy gives each vector a range its true similarity is proven to lie in, and a
//! search asks `query` for the true distance of only the rows whose range can still reach the
//! answer. So an exact search, which screens every block of its partitions, returns the rows a
//! comparison of every stored vector returns.
//!
//! Blocks and pending lists are derived from rows: a row that is gone, or whose vector has
//! changed, leaves a slot behind that no answer can come from.

/// Numbers and bytes in, numbers and bytes out: nothing here reads or writes the store.
mod calculation {
    pub(super) mod binary_code;
    pub(super) mod block;
    pub(super) mod centroids;
    pub(super) mod quantized_vector;
}
mod inspect;
mod ivf;
pub(crate) mod partition;
mod partition_limit;
mod purge;
mod search;
#[cfg(test)]
pub(crate) mod tests;
mod ungrouped_blocks;
mod write;

pub(crate) use calculation::quantized_vector::{Reduced, distance};
pub(crate) use inspect::{
    Inspected, Owners, State, owners, partition_state_hash, partitions, verify_record,
};
pub(crate) use ivf::build::{
    Step, Work, pending_count, prepare_step, progress, stage_memory_refusal, stage_step,
    unindexed_work, write_waited,
};
pub(crate) use partition_limit::PartitionLimit;
pub(crate) use purge::{erase, for_each_departed_key};
pub(crate) use search::{Nearest, Planned, Route, plan, search};
pub(crate) use ungrouped_blocks::{waiting_partition, write_waiting};
pub(crate) use write::{StagedTotals, Totals, fill_default, stage_records};
