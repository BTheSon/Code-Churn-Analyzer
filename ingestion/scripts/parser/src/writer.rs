//! Ghi fragment Parquet atomic: `.partial` → close → fsync → rename.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, ListBuilder, RecordBatch, StringBuilder, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, UInt16Array, UInt64Array,
};
use arrow::datatypes::Schema;
use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression as ParquetCompression, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

use crate::checkpoint::{FragmentRecord, PARSER_VERSION};
use crate::config::Compression as ConfigCompression;
use crate::error::ParserError;
use crate::paths::Partition;
use crate::schema::{
    dataset_schema, COMMITS_DATASET, FILE_CHANGES_DATASET, META_PARSER_VERSION,
    META_SCHEMA_VERSION,
};

#[derive(Debug, Clone)]
pub struct CommitRow {
    pub commit_hash: String,
    pub parent_hashes: Vec<String>,
    pub author_date: DateTime<Utc>,
    pub author_name: String,
    pub author_email: String,
    pub subject: String,
    pub body: String,
}

#[derive(Debug, Clone)]
pub struct FileChangeRow {
    pub commit_hash: String,
    pub author_date: DateTime<Utc>,
    pub author_name: String,
    pub author_email: String,
    pub file_path: String,
    pub added_lines: Option<u64>,
    pub deleted_lines: Option<u64>,
}

pub struct DatasetWriter {
    output_root: PathBuf,
    compression: ConfigCompression,
    compression_level: i32,
    schema_version: u16,
    next_part: HashMap<PathBuf, u32>,
}

impl DatasetWriter {
    pub fn new(output_root: PathBuf, compression: ConfigCompression, compression_level: i32, schema_version: u16) -> Self {
        Self {
            output_root,
            compression,
            compression_level,
            schema_version,
            next_part: HashMap::new(),
        }
    }

    /// Ghi cả hai dataset (nếu có row) và trả fragment đã publish.
    pub fn flush(
        &mut self,
        partition: &Partition,
        commits: &[CommitRow],
        changes: &[FileChangeRow],
    ) -> Result<Vec<FragmentRecord>, ParserError> {
        let mut fragments = Vec::new();

        if !commits.is_empty() {
            let schema = dataset_schema(COMMITS_DATASET);
            let batch = commit_batch(&partition.repo, commits, schema.clone())?;
            fragments.push(self.write_batch(
                partition,
                COMMITS_DATASET,
                schema,
                batch,
                &commits[0].commit_hash,
                &commits[commits.len() - 1].commit_hash,
            )?);
        }

        if !changes.is_empty() {
            let schema = dataset_schema(FILE_CHANGES_DATASET);
            let updated_at_ms = Utc::now().timestamp_millis();
            let batch = file_change_batch(
                &partition.repo,
                changes,
                updated_at_ms,
                self.schema_version,
                schema.clone(),
            )?;
            fragments.push(self.write_batch(
                partition,
                FILE_CHANGES_DATASET,
                schema,
                batch,
                &changes[0].commit_hash,
                &changes[changes.len() - 1].commit_hash,
            )?);
        }

        Ok(fragments)
    }

    fn write_batch(
        &mut self,
        partition: &Partition,
        dataset: &str,
        schema: Arc<Schema>,
        batch: RecordBatch,
        first_commit: &str,
        last_commit: &str,
    ) -> Result<FragmentRecord, ParserError> {
        let dir = self
            .output_root
            .join(format!("repo={}", partition.repo))
            .join(format!("year={}", partition.year))
            .join(format!(
                "week_start={}",
                partition.week_start.format("%Y-%m-%d")
            ))
            .join(dataset);

        std::fs::create_dir_all(&dir).map_err(|error| ParserError::io(&dir, error))?;

        let part = self.part_number(&dir)?;
        let file_name = format!("part-{part:06}.parquet");
        let partial_path = dir.join(format!("{file_name}.partial"));
        let final_path = dir.join(&file_name);

        let properties = WriterProperties::builder()
            .set_compression(self.parquet_compression()?)
            .set_key_value_metadata(Some(vec![
                KeyValue::new(
                    META_SCHEMA_VERSION.to_string(),
                    self.schema_version.to_string(),
                ),
                KeyValue::new(META_PARSER_VERSION.to_string(), PARSER_VERSION.to_string()),
            ]))
            .build();

        {
            let file = File::create(&partial_path)
                .map_err(|error| ParserError::io(&partial_path, error))?;
            let mut writer = ArrowWriter::try_new(file, schema, Some(properties))?;
            writer.write(&batch)?;
            writer.close()?;
        }

        let file = OpenOptions::new()
            .write(true)
            .open(&partial_path)
            .map_err(|error| ParserError::io(&partial_path, error))?;
        file.sync_all()
            .map_err(|error| ParserError::io(&partial_path, error))?;
        drop(file);

        std::fs::rename(&partial_path, &final_path)
            .map_err(|error| ParserError::io(&final_path, error))?;

        let size_bytes = std::fs::metadata(&final_path)
            .map_err(|error| ParserError::io(&final_path, error))?
            .len();

        self.next_part.insert(dir.clone(), part + 1);

        let relative = final_path
            .strip_prefix(&self.output_root)
            .unwrap_or(&final_path)
            .to_string_lossy()
            .replace('\\', "/");

        Ok(FragmentRecord {
            dataset: dataset.to_string(),
            relative_path: relative,
            rows: batch.num_rows() as u64,
            size_bytes,
            first_commit: first_commit.to_string(),
            last_commit: last_commit.to_string(),
        })
    }

    fn part_number(&mut self, dir: &Path) -> Result<u32, ParserError> {
        if let Some(next) = self.next_part.get(dir) {
            return Ok(*next);
        }

        let mut highest = 0u32;
        if dir.is_dir() {
            let entries = std::fs::read_dir(dir).map_err(|error| ParserError::io(dir, error))?;
            for entry in entries {
                let entry = entry.map_err(|error| ParserError::io(dir, error))?;
                if let Some(number) = parse_part_number(&entry.file_name().to_string_lossy()) {
                    highest = highest.max(number);
                }
            }
        }

        let next = highest.saturating_add(1);
        self.next_part.insert(dir.to_path_buf(), next);
        Ok(next)
    }

    fn parquet_compression(&self) -> Result<ParquetCompression, ParserError> {
        Ok(match self.compression {
            ConfigCompression::Zstd => {
                ParquetCompression::ZSTD(ZstdLevel::try_new(self.compression_level)?)
            }
            ConfigCompression::Snappy => ParquetCompression::SNAPPY,
            ConfigCompression::Uncompressed => ParquetCompression::UNCOMPRESSED,
        })
    }
}

fn parse_part_number(file_name: &str) -> Option<u32> {
    let stem = file_name.strip_suffix(".parquet")?;
    let digits = stem.strip_prefix("part-")?;
    digits.parse::<u32>().ok()
}

fn commit_batch(
    repo: &str,
    rows: &[CommitRow],
    schema: Arc<Schema>,
) -> Result<RecordBatch, ParserError> {
    let count = rows.len();

    let repo_array = StringArray::from(vec![repo; count]);
    let hash_array = StringArray::from_iter_values(rows.iter().map(|row| row.commit_hash.as_str()));

    let mut parents = ListBuilder::new(StringBuilder::new());
    for row in rows {
        for parent in &row.parent_hashes {
            parents.values().append_value(parent);
        }
        parents.append(true);
    }
    let parents_array = parents.finish();

    let author_date = TimestampMicrosecondArray::from(
        rows.iter()
            .map(|row| row.author_date.timestamp_micros())
            .collect::<Vec<_>>(),
    )
    .with_timezone("UTC");

    let name_array = StringArray::from_iter_values(rows.iter().map(|row| row.author_name.as_str()));
    let email_array =
        StringArray::from_iter_values(rows.iter().map(|row| row.author_email.as_str()));
    let subject_array = StringArray::from_iter_values(rows.iter().map(|row| row.subject.as_str()));
    let body_array = StringArray::from_iter_values(rows.iter().map(|row| row.body.as_str()));

    let columns: Vec<ArrayRef> = vec![
        Arc::new(repo_array),
        Arc::new(hash_array),
        Arc::new(parents_array),
        Arc::new(author_date),
        Arc::new(name_array),
        Arc::new(email_array),
        Arc::new(subject_array),
        Arc::new(body_array),
    ];
    Ok(RecordBatch::try_new(schema, columns)?)
}

fn file_change_batch(
    repo: &str,
    rows: &[FileChangeRow],
    updated_at_ms: i64,
    schema_version: u16,
    schema: Arc<Schema>,
) -> Result<RecordBatch, ParserError> {
    let count = rows.len();

    let repo_array = StringArray::from(vec![repo; count]);
    let hash_array = StringArray::from_iter_values(rows.iter().map(|row| row.commit_hash.as_str()));
    let author_date = TimestampMicrosecondArray::from(
        rows.iter()
            .map(|row| row.author_date.timestamp_micros())
            .collect::<Vec<_>>(),
    )
    .with_timezone("UTC");
    let name_array = StringArray::from_iter_values(rows.iter().map(|row| row.author_name.as_str()));
    let email_array =
        StringArray::from_iter_values(rows.iter().map(|row| row.author_email.as_str()));
    let path_array = StringArray::from_iter_values(rows.iter().map(|row| row.file_path.as_str()));

    let added_array =
        UInt64Array::from(rows.iter().map(|row| row.added_lines).collect::<Vec<_>>());
    let deleted_array =
        UInt64Array::from(rows.iter().map(|row| row.deleted_lines).collect::<Vec<_>>());
    let loc_after = UInt64Array::from(vec![None::<u64>; count]);
    let is_bugfix = BooleanArray::from(vec![None::<bool>; count]);
    let churn_type = StringArray::from(vec![None::<&str>; count]);
    let version_array = UInt16Array::from(vec![schema_version; count]);
    let updated_at = TimestampMillisecondArray::from(vec![updated_at_ms; count]).with_timezone("UTC");

    let columns: Vec<ArrayRef> = vec![
        Arc::new(repo_array),
        Arc::new(hash_array),
        Arc::new(author_date),
        Arc::new(name_array),
        Arc::new(email_array),
        Arc::new(path_array),
        Arc::new(added_array),
        Arc::new(deleted_array),
        Arc::new(loc_after),
        Arc::new(is_bugfix),
        Arc::new(churn_type),
        Arc::new(version_array),
        Arc::new(updated_at),
    ];
    Ok(RecordBatch::try_new(schema, columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_part_numbers() {
        assert_eq!(parse_part_number("part-000001.parquet"), Some(1));
        assert_eq!(parse_part_number("part-123456.parquet"), Some(123456));
        assert_eq!(parse_part_number("part-000001.parquet.partial"), None);
        assert_eq!(parse_part_number("other.parquet"), None);
    }
}
