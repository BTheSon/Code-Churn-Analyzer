//! Checkpoint/resume gắn với raw identity, byte offset và fragment đã publish.

use std::fs::File;
use std::io::Write;
use std::path::Path;

use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};

use crate::error::ParserError;

pub const CHECKPOINT_VERSION: u32 = 1;
pub const CHECKPOINT_FILE: &str = "checkpoint.json";
pub const PARSER_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FragmentRecord {
    pub dataset: String,
    /// Tương đối so với `output_root`, dùng dấu '/'.
    pub relative_path: String,
    pub rows: u64,
    pub size_bytes: u64,
    pub first_commit: String,
    pub last_commit: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    pub checkpoint_version: u32,
    pub parser_version: String,
    pub schema_version: u16,
    pub repo: String,
    pub raw_path: String,
    pub raw_size: u64,
    pub raw_fingerprint: String,
    pub byte_offset: u64,
    pub commits_completed: u64,
    pub last_commit_hash: Option<String>,
    pub finished: bool,
    pub fragments: Vec<FragmentRecord>,
    pub updated_at: String,
}

impl Checkpoint {
    pub fn new(
        repo: &str,
        raw_path: String,
        raw_size: u64,
        raw_fingerprint: String,
        schema_version: u16,
        byte_offset: u64,
        commits_completed: u64,
        last_commit_hash: Option<String>,
    ) -> Self {
        Self {
            checkpoint_version: CHECKPOINT_VERSION,
            parser_version: PARSER_VERSION.to_string(),
            schema_version,
            repo: repo.to_string(),
            raw_path,
            raw_size,
            raw_fingerprint,
            byte_offset,
            commits_completed,
            last_commit_hash,
            finished: false,
            fragments: Vec::new(),
            updated_at: now_iso(),
        }
    }

    pub fn touch(&mut self) {
        self.updated_at = now_iso();
    }

    pub fn load(path: &Path) -> Result<Self, ParserError> {
        let text = std::fs::read_to_string(path).map_err(|error| ParserError::io(path, error))?;
        serde_json::from_str(&text).map_err(|error| {
            ParserError::Checkpoint(format!("không đọc được {}: {error}", path.display()))
        })
    }

    /// Ghi atomic: tmp → fsync → rename.
    pub fn save(&self, path: &Path) -> Result<(), ParserError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| ParserError::io(parent, error))?;
        }
        let tmp = path.with_extension("json.tmp");
        let data = serde_json::to_vec(self)
            .map_err(|error| ParserError::Checkpoint(format!("serialize checkpoint: {error}")))?;
        {
            let mut file = File::create(&tmp).map_err(|error| ParserError::io(&tmp, error))?;
            file.write_all(&data)
                .map_err(|error| ParserError::io(&tmp, error))?;
            file.write_all(b"\n")
                .map_err(|error| ParserError::io(&tmp, error))?;
            file.sync_all().map_err(|error| ParserError::io(&tmp, error))?;
        }
        std::fs::rename(&tmp, path).map_err(|error| ParserError::io(path, error))?;
        Ok(())
    }
}

pub fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_atomic_save() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("repo_x").join(CHECKPOINT_FILE);
        let mut checkpoint = Checkpoint::new(
            "repo_x",
            "C:/raw/history.raw".into(),
            1024,
            "abc".into(),
            1,
            0,
            0,
            None,
        );
        checkpoint.fragments.push(FragmentRecord {
            dataset: "commits".into(),
            relative_path: "repo=repo_x/year=2021/week_start=2021-01-04/commits/part-000001.parquet"
                .into(),
            rows: 3,
            size_bytes: 512,
            first_commit: "a".into(),
            last_commit: "b".into(),
        });
        checkpoint.save(&path).unwrap();

        let loaded = Checkpoint::load(&path).unwrap();
        assert_eq!(loaded.repo, "repo_x");
        assert_eq!(loaded.checkpoint_version, CHECKPOINT_VERSION);
        assert_eq!(loaded.fragments.len(), 1);
        assert!(!path.with_extension("json.tmp").exists());
    }
}
