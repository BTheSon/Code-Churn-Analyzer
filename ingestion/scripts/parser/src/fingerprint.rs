//! SHA-256 của raw log để checkpoint không dùng nhầm input.

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::error::ParserError;

const HASH_CHUNK_BYTES: usize = 1 << 20;

pub fn sha256_file(path: &Path) -> Result<String, ParserError> {
    let mut file = File::open(path).map_err(|error| ParserError::io(path, error))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; HASH_CHUNK_BYTES];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|error| ParserError::io(path, error))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Đường dẫn tuyệt đối chuẩn hóa dùng để so sánh raw trong checkpoint.
pub fn canonical_path(path: &Path) -> Result<PathBuf, ParserError> {
    std::fs::canonicalize(path).map_err(|error| ParserError::io(path, error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_known_content() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("a.bin");
        std::fs::write(&path, b"abc").unwrap();
        assert_eq!(
            sha256_file(&path).unwrap(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
