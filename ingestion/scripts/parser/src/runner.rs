//! Điều phối parse → partition → flush Parquet → checkpoint/resume.

use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};

use chrono::Utc;

use crate::checkpoint::{
    Checkpoint, CHECKPOINT_FILE, CHECKPOINT_VERSION, PARSER_VERSION,
};
use crate::config::ParserConfig;
use crate::error::ParserError;
use crate::fingerprint::{canonical_path, sha256_file};
use crate::grammar::LogParser;
use crate::paths::{validate_repo_id, Partition};
use crate::schema::FILE_CHANGES_DATASET;
use crate::writer::{CommitRow, DatasetWriter, FileChangeRow};

pub struct RunOptions {
    pub parser: ParserConfig,
    pub raw_path: PathBuf,
    pub repo_id: String,
    pub output_root: PathBuf,
    pub checkpoint_root: PathBuf,
    pub resume_enabled: bool,
    /// Chỉ dùng cho test: dừng sau N commit và checkpoint để chạy tiếp.
    pub stop_after_commits: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct RunSummary {
    pub repo_id: String,
    pub commits_completed: u64,
    pub file_changes_written: u64,
    pub fragments_written: usize,
    pub checkpoint_saves: u64,
    pub finished: bool,
    pub resumed_from_offset: u64,
}

#[derive(Default)]
struct PartitionBuffer {
    commit_rows: Vec<CommitRow>,
    change_rows: Vec<FileChangeRow>,
    approx_bytes: u64,
}

impl PartitionBuffer {
    fn rows(&self) -> usize {
        self.commit_rows.len() + self.change_rows.len()
    }

    fn is_empty(&self) -> bool {
        self.commit_rows.is_empty() && self.change_rows.is_empty()
    }
}

pub fn run(options: RunOptions) -> Result<RunSummary, ParserError> {
    validate_repo_id(&options.repo_id)?;

    let raw_size = std::fs::metadata(&options.raw_path)
        .map_err(|error| ParserError::io(&options.raw_path, error))?
        .len();
    if raw_size == 0 {
        return Err(ParserError::Format {
            offset: 0,
            message: "raw rỗng, không có dữ liệu để parse".into(),
        });
    }

    let fingerprint = sha256_file(&options.raw_path)?;
    let canonical_raw = canonical_path(&options.raw_path)?;
    let checkpoint_path = options
        .checkpoint_root
        .join(&options.repo_id)
        .join(CHECKPOINT_FILE);

    let mut checkpoint = match checkpoint_path.is_file() {
        true => {
            let checkpoint = Checkpoint::load(&checkpoint_path)?;
            validate_checkpoint(&checkpoint, &options, &canonical_raw, raw_size, &fingerprint)?;

            if checkpoint.finished {
                if !options.resume_enabled {
                    return Err(ParserError::Checkpoint(format!(
                        "{} đã hoàn tất nhưng resume bị tắt",
                        checkpoint_path.display()
                    )));
                }
                ensure_fragments_exist(&options.output_root, &checkpoint)?;
                tracing::info!(
                    repo = %options.repo_id,
                    commits = checkpoint.commits_completed,
                    "raw đã được parse xong trước đó, bỏ qua"
                );
                return Ok(summary(
                    &options.repo_id,
                    &checkpoint,
                    0,
                    0,
                    0,
                    checkpoint.byte_offset,
                ));
            }

            if !options.resume_enabled {
                return Err(ParserError::Checkpoint(format!(
                    "đã có checkpoint tại {} nhưng resume bị tắt",
                    checkpoint_path.display()
                )));
            }

            let quarantined = quarantine_untracked(
                &options.output_root,
                &options.parser.quarantine_root,
                &options.repo_id,
                &checkpoint,
            )?;
            tracing::info!(
                repo = %options.repo_id,
                offset = checkpoint.byte_offset,
                commits = checkpoint.commits_completed,
                quarantined,
                "resume từ checkpoint"
            );
            checkpoint
        }
        false => {
            ensure_output_empty(&options.output_root, &options.repo_id)?;
            Checkpoint::new(
                &options.repo_id,
                canonical_raw.to_string_lossy().into_owned(),
                raw_size,
                fingerprint,
                options.parser.schema_version,
                0,
                0,
                None,
            )
        }
    };

    let start_offset = checkpoint.byte_offset;
    let base_commits = checkpoint.commits_completed;
    let mut last_added_hash = checkpoint.last_commit_hash.clone();

    let mut file = File::open(&options.raw_path)
        .map_err(|error| ParserError::io(&options.raw_path, error))?;
    if start_offset > 0 {
        file.seek(SeekFrom::Start(start_offset))
            .map_err(|error| ParserError::io(&options.raw_path, error))?;
    }

    tracing::info!(
        repo = %options.repo_id,
        raw = %options.raw_path.display(),
        raw_size,
        offset = start_offset,
        "bắt đầu parse raw log"
    );

    let mut parser = LogParser::new(
        file,
        start_offset,
        options.parser.read_buffer_bytes,
        &options.raw_path,
    );
    let mut writer = DatasetWriter::new(
        options.output_root.clone(),
        options.parser.compression,
        options.parser.compression_level,
        options.parser.schema_version,
    );

    let mut buffers: BTreeMap<Partition, PartitionBuffer> = BTreeMap::new();
    let mut total_rows = 0usize;
    let mut total_bytes = 0u64;
    let mut processed: u64 = 0;
    let mut last_end_offset = start_offset;
    let mut fragments_written = 0usize;
    let mut file_changes_written = 0u64;
    let mut checkpoint_saves = 0u64;
    let mut stopped = false;

    loop {
        if let Some(limit) = options.stop_after_commits {
            if processed >= limit {
                stopped = true;
                break;
            }
        }

        let commit = match parser.next_commit()? {
            Some(commit) => commit,
            None => break,
        };

        let partition =
            Partition::from_date(&options.repo_id, commit.record.author_date.date_naive());
        let commit_bytes = estimate_commit_bytes(&commit.record);
        let change_bytes: u64 = commit.changes.iter().map(estimate_change_bytes).sum();

        {
            let buffer = buffers.entry(partition.clone()).or_default();
            buffer.approx_bytes += commit_bytes + change_bytes;
            buffer.commit_rows.push(CommitRow {
                commit_hash: commit.record.hash.clone(),
                parent_hashes: commit.record.parent_hashes.clone(),
                author_date: commit.record.author_date,
                author_name: commit.record.author_name.clone(),
                author_email: commit.record.author_email.clone(),
                subject: commit.record.subject.clone(),
                body: commit.record.body.clone(),
            });
            for change in &commit.changes {
                buffer.change_rows.push(FileChangeRow {
                    commit_hash: commit.record.hash.clone(),
                    author_date: commit.record.author_date,
                    author_name: commit.record.author_name.clone(),
                    author_email: commit.record.author_email.clone(),
                    file_path: change.file_path.clone(),
                    added_lines: change.added_lines,
                    deleted_lines: change.deleted_lines,
                });
            }
        }

        total_rows += 1 + commit.changes.len();
        total_bytes += commit_bytes + change_bytes;
        processed += 1;
        last_added_hash = Some(commit.record.hash.clone());
        last_end_offset = commit.end_offset;

        let single_full = buffers.get(&partition).is_some_and(|buffer| {
            buffer.rows() >= options.parser.max_rows_per_fragment
                || buffer.approx_bytes >= options.parser.target_fragment_bytes
        });

        if single_full {
            let buffer = buffers.remove(&partition).expect("buffer vừa được tạo");
            total_rows -= buffer.rows();
            total_bytes -= buffer.approx_bytes;
            fragments_written += flush_buffer(
                &mut writer,
                &partition,
                buffer,
                &mut checkpoint,
                &mut file_changes_written,
            )?;
            persist(
                &mut checkpoint,
                &checkpoint_path,
                commit.end_offset,
                base_commits + processed,
                &last_added_hash,
            )?;
            checkpoint_saves += 1;
        } else if total_rows >= options.parser.max_buffered_rows
            || total_bytes >= options.parser.max_buffered_bytes
        {
            fragments_written += flush_largest(
                &mut writer,
                &mut buffers,
                &mut total_rows,
                &mut total_bytes,
                &mut checkpoint,
                &mut file_changes_written,
                options.parser.max_buffered_rows / 2,
                options.parser.max_buffered_bytes / 2,
            )?;
            persist(
                &mut checkpoint,
                &checkpoint_path,
                commit.end_offset,
                base_commits + processed,
                &last_added_hash,
            )?;
            checkpoint_saves += 1;
            tracing::info!(
                buffered_partitions = buffers.len(),
                remaining_rows = total_rows,
                remaining_bytes = total_bytes,
                "flush theo ngưỡng RAM"
            );
        }
    }

    let boundary = if stopped { last_end_offset } else { raw_size };
    fragments_written += flush_all(
        &mut writer,
        &mut buffers,
        &mut total_rows,
        &mut total_bytes,
        &mut checkpoint,
        &mut file_changes_written,
    )?;
    if !stopped {
        checkpoint.finished = true;
    }
    persist(
        &mut checkpoint,
        &checkpoint_path,
        boundary,
        base_commits + processed,
        &last_added_hash,
    )?;
    checkpoint_saves += 1;

    tracing::info!(
        repo = %options.repo_id,
        commits = checkpoint.commits_completed,
        file_changes = file_changes_written,
        fragments = fragments_written,
        finished = checkpoint.finished,
        "parse raw log xong"
    );

    Ok(summary(
        &options.repo_id,
        &checkpoint,
        file_changes_written,
        fragments_written,
        checkpoint_saves,
        start_offset,
    ))
}

fn summary(
    repo_id: &str,
    checkpoint: &Checkpoint,
    file_changes_written: u64,
    fragments_written: usize,
    checkpoint_saves: u64,
    resumed_from_offset: u64,
) -> RunSummary {
    RunSummary {
        repo_id: repo_id.to_string(),
        commits_completed: checkpoint.commits_completed,
        file_changes_written,
        fragments_written,
        checkpoint_saves,
        finished: checkpoint.finished,
        resumed_from_offset,
    }
}

fn flush_buffer(
    writer: &mut DatasetWriter,
    partition: &Partition,
    buffer: PartitionBuffer,
    checkpoint: &mut Checkpoint,
    file_changes_written: &mut u64,
) -> Result<usize, ParserError> {
    if buffer.is_empty() {
        return Ok(0);
    }

    // Publish fragment trước, checkpoint sau: crash ở giữa sẽ khiến
    // fragment bị quarantine và replay, không tạo dữ liệu trùng.
    let fragments = writer.flush(partition, &buffer.commit_rows, &buffer.change_rows)?;
    for fragment in &fragments {
        if fragment.dataset == FILE_CHANGES_DATASET {
            *file_changes_written += fragment.rows;
        }
        tracing::info!(
            dataset = %fragment.dataset,
            rows = fragment.rows,
            path = %fragment.relative_path,
            "publish fragment"
        );
    }
    let written = fragments.len();
    checkpoint.fragments.extend(fragments);
    Ok(written)
}

#[allow(clippy::too_many_arguments)]
fn flush_largest(
    writer: &mut DatasetWriter,
    buffers: &mut BTreeMap<Partition, PartitionBuffer>,
    total_rows: &mut usize,
    total_bytes: &mut u64,
    checkpoint: &mut Checkpoint,
    file_changes_written: &mut u64,
    target_rows: usize,
    target_bytes: u64,
) -> Result<usize, ParserError> {
    let mut written = 0usize;
    while (*total_rows > target_rows || *total_bytes > target_bytes) && !buffers.is_empty() {
        let victim = buffers
            .iter()
            .max_by_key(|(_, buffer)| buffer.approx_bytes)
            .map(|(partition, _)| partition.clone())
            .expect("buffers không rỗng");
        let buffer = buffers.remove(&victim).expect("victim vừa được chọn");
        *total_rows -= buffer.rows();
        *total_bytes -= buffer.approx_bytes;
        written += flush_buffer(writer, &victim, buffer, checkpoint, file_changes_written)?;
    }
    Ok(written)
}

fn flush_all(
    writer: &mut DatasetWriter,
    buffers: &mut BTreeMap<Partition, PartitionBuffer>,
    total_rows: &mut usize,
    total_bytes: &mut u64,
    checkpoint: &mut Checkpoint,
    file_changes_written: &mut u64,
) -> Result<usize, ParserError> {
    let mut written = 0usize;
    for (partition, buffer) in std::mem::take(buffers) {
        written += flush_buffer(writer, &partition, buffer, checkpoint, file_changes_written)?;
    }
    *total_rows = 0;
    *total_bytes = 0;
    Ok(written)
}

fn persist(
    checkpoint: &mut Checkpoint,
    checkpoint_path: &Path,
    boundary_offset: u64,
    commits_completed: u64,
    last_commit_hash: &Option<String>,
) -> Result<(), ParserError> {
    checkpoint.byte_offset = boundary_offset;
    checkpoint.commits_completed = commits_completed;
    checkpoint.last_commit_hash = last_commit_hash.clone();
    checkpoint.touch();
    checkpoint.save(checkpoint_path)
}

fn estimate_commit_bytes(record: &crate::model::CommitRecord) -> u64 {
    let parents: usize = record.parent_hashes.iter().map(|hash| hash.len() + 1).sum();
    (record.hash.len()
        + parents
        + record.author_name.len()
        + record.author_email.len()
        + record.subject.len()
        + record.body.len()
        + 96) as u64
}

fn estimate_change_bytes(record: &crate::model::FileChangeRecord) -> u64 {
    (record.file_path.len() + 96) as u64
}

fn validate_checkpoint(
    checkpoint: &Checkpoint,
    options: &RunOptions,
    canonical_raw: &Path,
    raw_size: u64,
    fingerprint: &str,
) -> Result<(), ParserError> {
    let mismatch = |reason: String| Err(ParserError::Checkpoint(reason));

    if checkpoint.checkpoint_version != CHECKPOINT_VERSION {
        return mismatch(format!(
            "checkpoint_version {} không hỗ trợ (cần {CHECKPOINT_VERSION})",
            checkpoint.checkpoint_version
        ));
    }
    if checkpoint.parser_version != PARSER_VERSION {
        return mismatch(format!(
            "parser_version {} khác phiên bản hiện tại {PARSER_VERSION}",
            checkpoint.parser_version
        ));
    }
    if checkpoint.schema_version != options.parser.schema_version {
        return mismatch(format!(
            "schema_version {} khác cấu hình {}",
            checkpoint.schema_version, options.parser.schema_version
        ));
    }
    if checkpoint.repo != options.repo_id {
        return mismatch(format!(
            "checkpoint thuộc repo {:?}, không phải {:?}",
            checkpoint.repo, options.repo_id
        ));
    }
    if checkpoint.raw_path != canonical_raw.to_string_lossy() {
        return mismatch(format!(
            "checkpoint ghi raw {:?}, không khớp {:?}",
            checkpoint.raw_path, canonical_raw
        ));
    }
    if checkpoint.raw_size != raw_size {
        return mismatch(format!(
            "raw_size {} khác kích thước hiện tại {raw_size}",
            checkpoint.raw_size
        ));
    }
    if checkpoint.raw_fingerprint != fingerprint {
        return mismatch("SHA-256 raw khác fingerprint trong checkpoint".into());
    }
    if checkpoint.byte_offset > raw_size {
        return mismatch(format!(
            "byte_offset {} vượt kích thước raw {raw_size}",
            checkpoint.byte_offset
        ));
    }
    Ok(())
}

fn ensure_fragments_exist(output_root: &Path, checkpoint: &Checkpoint) -> Result<(), ParserError> {
    for fragment in &checkpoint.fragments {
        let path = output_root.join(&fragment.relative_path);
        if !path.is_file() {
            return Err(ParserError::Checkpoint(format!(
                "fragment trong checkpoint không tồn tại: {}",
                path.display()
            )));
        }
    }
    Ok(())
}

fn ensure_output_empty(output_root: &Path, repo_id: &str) -> Result<(), ParserError> {
    let repo_dir = output_root.join(format!("repo={repo_id}"));
    if !repo_dir.is_dir() {
        return Ok(());
    }

    let mut files = Vec::new();
    collect_files(&repo_dir, &mut files)?;
    if let Some(first) = files.first() {
        return Err(ParserError::Checkpoint(format!(
            "output đã tồn tại ({}) nhưng không có checkpoint; dừng để tránh ghi trùng",
            first.display()
        )));
    }
    Ok(())
}

fn quarantine_untracked(
    output_root: &Path,
    quarantine_root: &Path,
    repo_id: &str,
    checkpoint: &Checkpoint,
) -> Result<usize, ParserError> {
    ensure_fragments_exist(output_root, checkpoint)?;

    let repo_dir = output_root.join(format!("repo={repo_id}"));
    if !repo_dir.is_dir() {
        return Ok(0);
    }

    let tracked: HashSet<String> = checkpoint
        .fragments
        .iter()
        .map(|fragment| normalize(&output_root.join(&fragment.relative_path)))
        .collect();

    let mut files = Vec::new();
    collect_files(&repo_dir, &mut files)?;

    let stamp = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let mut moved = 0usize;
    for path in files {
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        if !(name.ends_with(".parquet") || name.ends_with(".partial")) {
            continue;
        }
        if tracked.contains(&normalize(&path)) {
            continue;
        }

        let relative = path.strip_prefix(output_root).unwrap_or(&path);
        let destination = quarantine_root.join(repo_id).join(&stamp).join(relative);
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent).map_err(|error| ParserError::io(parent, error))?;
        }
        std::fs::rename(&path, &destination).map_err(|error| ParserError::io(&path, error))?;
        tracing::warn!(path = %path.display(), "quarantine file không có trong checkpoint");
        moved += 1;
    }

    Ok(moved)
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), ParserError> {
    for entry in std::fs::read_dir(dir).map_err(|error| ParserError::io(dir, error))? {
        let entry = entry.map_err(|error| ParserError::io(dir, error))?;
        let path = entry.path();
        if path.is_dir() {
            collect_files(&path, out)?;
        } else {
            out.push(path);
        }
    }
    Ok(())
}

fn normalize(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}
