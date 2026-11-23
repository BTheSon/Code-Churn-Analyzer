//! Đọc `config/repos.yaml` (dùng chung với Python), lấy section `parser`.
//!
//! `serde_yaml` đã ở trạng thái archived nhưng vẫn phù hợp để đọc file cấu
//! hình nội bộ tin cậy; không dùng cho dữ liệu từ nguồn ngoài.

use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::error::ParserError;

pub const DEFAULT_READ_BUFFER_BYTES: usize = 4 << 20;
pub const DEFAULT_TARGET_FRAGMENT_BYTES: u64 = 128 << 20;
pub const DEFAULT_MAX_ROWS_PER_FRAGMENT: usize = 500_000;
pub const DEFAULT_MAX_BUFFERED_BYTES: u64 = 4 << 30;
pub const DEFAULT_MAX_BUFFERED_ROWS: usize = 20_000_000;
pub const DEFAULT_COMPRESSION_LEVEL: i32 = 3;
pub const DEFAULT_SCHEMA_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    Zstd,
    Snappy,
    Uncompressed,
}

impl Compression {
    fn parse(value: &str) -> Result<Self, ParserError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "zstd" => Ok(Compression::Zstd),
            "snappy" => Ok(Compression::Snappy),
            "uncompressed" | "none" => Ok(Compression::Uncompressed),
            other => Err(ParserError::Config(format!(
                "parser.compression phải là zstd|snappy|uncompressed, nhận {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ParserConfig {
    pub raw_root: PathBuf,
    pub output_root: PathBuf,
    pub checkpoint_root: PathBuf,
    pub quarantine_root: PathBuf,
    pub read_buffer_bytes: usize,
    pub target_fragment_bytes: u64,
    pub max_rows_per_fragment: usize,
    pub max_buffered_bytes: u64,
    pub max_buffered_rows: usize,
    pub compression: Compression,
    pub compression_level: i32,
    pub schema_version: u16,
    pub resume_enabled: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RepoEntry {
    pub name: String,
    #[serde(default)]
    pub clone_url: String,
    #[serde(default)]
    pub local_path: String,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone)]
pub struct LoadedConfig {
    pub parser: ParserConfig,
    pub repositories: Vec<RepoEntry>,
}

#[derive(Debug, Default, Deserialize)]
struct ParserSection {
    raw_root: Option<String>,
    output_root: Option<String>,
    checkpoint_root: Option<String>,
    quarantine_root: Option<String>,
    read_buffer_bytes: Option<u64>,
    target_fragment_bytes: Option<u64>,
    max_rows_per_fragment: Option<u64>,
    max_buffered_bytes: Option<u64>,
    max_buffered_rows: Option<u64>,
    compression: Option<String>,
    compression_level: Option<i32>,
    schema_version: Option<u16>,
    resume_enabled: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct RawConfig {
    #[serde(default)]
    repositories: Vec<RepoEntry>,
    #[serde(default)]
    parser: ParserSection,
}

/// Đọc và validate cấu hình. Đường dẫn tương đối resolve từ thư mục dự án
/// (thư mục cha của `config/`), giống `PROJECT_ROOT` bên Python.
pub fn load(config_path: &Path) -> Result<LoadedConfig, ParserError> {
    let text = std::fs::read_to_string(config_path)
        .map_err(|error| ParserError::io(config_path, error))?;
    let raw: RawConfig = serde_yaml::from_str(&text)
        .map_err(|error| ParserError::Config(format!("YAML không hợp lệ: {error}")))?;

    let base_dir = project_root_for(config_path);
    let section = raw.parser;

    let raw_root = resolve(&base_dir, section.raw_root.as_deref(), "data/raw");
    let output_root = resolve(&base_dir, section.output_root.as_deref(), "data/parquet");
    let checkpoint_root = resolve(
        &base_dir,
        section.checkpoint_root.as_deref(),
        "data/checkpoints",
    );
    let quarantine_root = resolve(
        &base_dir,
        section.quarantine_root.as_deref(),
        "data/quarantine",
    );

    let buffer = section.read_buffer_bytes.unwrap_or(DEFAULT_READ_BUFFER_BYTES as u64);
    if buffer == 0 {
        return Err(ParserError::Config(
            "parser.read_buffer_bytes phải lớn hơn 0".into(),
        ));
    }
    let buffer = usize::try_from(buffer)
        .map_err(|_| ParserError::Config("parser.read_buffer_bytes quá lớn".into()))?;

    let target = section
        .target_fragment_bytes
        .unwrap_or(DEFAULT_TARGET_FRAGMENT_BYTES);
    if target == 0 {
        return Err(ParserError::Config(
            "parser.target_fragment_bytes phải lớn hơn 0".into(),
        ));
    }

    let max_rows = section
        .max_rows_per_fragment
        .unwrap_or(DEFAULT_MAX_ROWS_PER_FRAGMENT as u64);
    if max_rows == 0 {
        return Err(ParserError::Config(
            "parser.max_rows_per_fragment phải lớn hơn 0".into(),
        ));
    }
    let max_rows = usize::try_from(max_rows)
        .map_err(|_| ParserError::Config("parser.max_rows_per_fragment quá lớn".into()))?;

    let max_buffered_bytes = section
        .max_buffered_bytes
        .unwrap_or(DEFAULT_MAX_BUFFERED_BYTES);
    if max_buffered_bytes == 0 {
        return Err(ParserError::Config(
            "parser.max_buffered_bytes phải lớn hơn 0".into(),
        ));
    }

    let max_buffered_rows = section
        .max_buffered_rows
        .unwrap_or(DEFAULT_MAX_BUFFERED_ROWS as u64);
    if max_buffered_rows == 0 {
        return Err(ParserError::Config(
            "parser.max_buffered_rows phải lớn hơn 0".into(),
        ));
    }
    let max_buffered_rows = usize::try_from(max_buffered_rows)
        .map_err(|_| ParserError::Config("parser.max_buffered_rows quá lớn".into()))?;

    let compression = Compression::parse(section.compression.as_deref().unwrap_or("zstd"))?;
    let compression_level = section.compression_level.unwrap_or(DEFAULT_COMPRESSION_LEVEL);
    if compression == Compression::Zstd && !(1..=22).contains(&compression_level) {
        return Err(ParserError::Config(
            "parser.compression_level cho zstd phải trong khoảng 1..=22".into(),
        ));
    }

    let schema_version = section.schema_version.unwrap_or(DEFAULT_SCHEMA_VERSION);
    if schema_version == 0 {
        return Err(ParserError::Config(
            "parser.schema_version phải >= 1".into(),
        ));
    }

    Ok(LoadedConfig {
        parser: ParserConfig {
            raw_root,
            output_root,
            checkpoint_root,
            quarantine_root,
            read_buffer_bytes: buffer,
            target_fragment_bytes: target,
            max_rows_per_fragment: max_rows,
            max_buffered_bytes,
            max_buffered_rows,
            compression,
            compression_level,
            schema_version,
            resume_enabled: section.resume_enabled.unwrap_or(true),
        },
        repositories: raw.repositories,
    })
}

fn project_root_for(config_path: &Path) -> PathBuf {
    let absolute = std::fs::canonicalize(config_path).unwrap_or_else(|_| config_path.to_path_buf());
    let parent = absolute.parent().map(Path::to_path_buf).unwrap_or_default();
    if parent.file_name().and_then(|name| name.to_str()) == Some("config") {
        parent.parent().map(Path::to_path_buf).unwrap_or(parent)
    } else {
        parent
    }
}

fn resolve(base: &Path, configured: Option<&str>, default: &str) -> PathBuf {
    let value = configured.map(str::trim).filter(|v| !v.is_empty()).unwrap_or(default);
    let path = Path::new(value);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_config(dir: &Path, body: &str) -> PathBuf {
        let config_dir = dir.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let path = config_dir.join("repos.yaml");
        std::fs::write(&path, body).unwrap();
        path
    }

    #[test]
    fn defaults_and_relative_paths_resolve_from_project_root() {
        let temp = tempfile::tempdir().unwrap();
        let path = write_config(
            temp.path(),
            "repositories:\n  - name: sqlite\n    clone_url: https://github.com/sqlite/sqlite.git\n    enabled: true\n",
        );

        let loaded = load(&path).unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        assert_eq!(loaded.parser.raw_root, root.join("data/raw"));
        assert_eq!(loaded.parser.output_root, root.join("data/parquet"));
        assert_eq!(loaded.parser.compression, Compression::Zstd);
        assert_eq!(loaded.parser.compression_level, 3);
        assert_eq!(loaded.parser.schema_version, 1);
        assert_eq!(loaded.parser.read_buffer_bytes, DEFAULT_READ_BUFFER_BYTES);
        assert_eq!(loaded.parser.max_buffered_bytes, DEFAULT_MAX_BUFFERED_BYTES);
        assert_eq!(loaded.parser.max_buffered_rows, DEFAULT_MAX_BUFFERED_ROWS);
        assert!(loaded.parser.resume_enabled);
        assert_eq!(loaded.repositories.len(), 1);
        assert!(loaded.repositories[0].enabled);
    }

    #[test]
    fn rejects_invalid_values() {
        let temp = tempfile::tempdir().unwrap();
        let path = write_config(
            temp.path(),
            "parser:\n  overwrite: x\n  compression: brotli\n  compression_level: 40\n",
        );
        assert!(matches!(load(&path), Err(ParserError::Config(_))));

        let path = write_config(temp.path(), "parser:\n  schema_version: 0\n");
        assert!(matches!(load(&path), Err(ParserError::Config(_))));

        let path = write_config(temp.path(), "parser:\n  max_buffered_bytes: 0\n");
        assert!(matches!(load(&path), Err(ParserError::Config(_))));

        let path = write_config(temp.path(), "parser:\n  max_buffered_rows: 0\n");
        assert!(matches!(load(&path), Err(ParserError::Config(_))));
    }

    #[test]
    fn accepts_snappy_and_uncompressed() {
        let temp = tempfile::tempdir().unwrap();
        for compression in ["snappy", "uncompressed"] {
            let path = write_config(
                temp.path(),
                &format!("parser:\n  compression: {compression}\n"),
            );
            assert!(load(&path).is_ok());
        }
    }
}
