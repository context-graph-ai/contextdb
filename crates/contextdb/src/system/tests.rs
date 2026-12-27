//! What the tests of other parts ask of the system.

/// The folder open by its path alone: a lock on it fails at once.
pub(crate) fn folder_that_cannot_be_locked(path: &std::path::Path) -> std::fs::File {
    use std::os::unix::fs::OpenOptionsExt as _;
    let mut open = std::fs::OpenOptions::new();
    let by_path = open.read(true).custom_flags(libc::O_PATH);
    by_path.open(path).unwrap()
}
