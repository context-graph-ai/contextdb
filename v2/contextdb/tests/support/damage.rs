//! A store the way a kill and a bad disk leave it: its newest saved commit damaged. Plain bytes
//! of the data file, so that the shell's tests can use it too.
use std::fs;
use std::path::Path;

/// Flips one byte of the header slot that names the newest saved commit of the store in `folder`
/// (the storage library's file starts with a god byte at offset 9 whose first bit says which of
/// the two slots at 64 and 192 is the newest). The commit had returned, so its recovery mark is
/// clear: the next open finds it damaged, not cut short.
pub fn damage_newest_commit(folder: &Path) {
    let file = folder.join("data");
    let mut image = fs::read(&file).expect("read the data file");
    let slot = if image[9] & 1 == 1 { 192 } else { 64 };
    image[slot + 40] ^= 0x10;
    fs::write(&file, image).expect("write the data file");
}

/// What a kill leaves of a store that is still open: its data file as it is now, copied into
/// `into` (made if need be) and then damaged as above.
pub fn left_damaged(live: &Path, into: &Path) {
    fs::create_dir_all(into).expect("make the folder of the copy");
    fs::copy(live.join("data"), into.join("data")).expect("copy the data file");
    damage_newest_commit(into);
}
