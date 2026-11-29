//! The reviewed GIF rendition used by the picker and uploader.
use std::path::{Path, PathBuf};

pub(crate) const MAX_BYTES: usize = 16 * 1024 * 1024;
pub(crate) fn digest_path(dir: &Path, bytes: &[u8]) -> PathBuf {
    use sha2::{Digest, Sha256};
    dir.join(format!(
        "{}.mp4",
        crate::settings::hex(&Sha256::digest(bytes))
    ))
}

/// Recheck the digest on precisely the bytes handed to the uploader.
pub(crate) fn read_verified(dir: &Path, path: &Path) -> Option<Vec<u8>> {
    use std::io::Read;
    if path.parent() != Some(dir) || !std::fs::symlink_metadata(path).ok()?.is_file() {
        return None;
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .ok()?
        .take(MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    (bytes.len() <= MAX_BYTES && digest_path(dir, &bytes) == path).then_some(bytes)
}
