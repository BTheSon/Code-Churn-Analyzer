mod common;

use std::path::{Path, PathBuf};

use churn_parser::checkpoint::{Checkpoint, CHECKPOINT_FILE};
use churn_parser::error::ParserError;
use churn_parser::runner;

fn fixture_raw(temp: &Path) -> PathBuf {
    let repo = temp.join("repo");
    common::build_history_repo(&repo);
    common::extract_raw(&repo, &temp.join("raw/fixture_repo/history.raw"))
}

fn checkpoint_path(temp: &Path) -> PathBuf {
    temp.join("checkpoints")
        .join(common::FIXTURE_REPO_ID)
        .join(CHECKPOINT_FILE)
}

fn count_rows(output: &Path, dataset: &str) -> usize {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let mut total = 0usize;
    for path in common::files_under(output, ".parquet") {
        let in_dataset = path
            .parent()
            .and_then(|parent| parent.file_name())
            .map(|name| name == dataset)
            .unwrap_or(false);
        if !in_dataset {
            continue;
        }
        let builder = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
            .unwrap();
        let reader = builder.build().unwrap();
        for batch in reader {
            total += batch.unwrap().num_rows();
        }
    }
    total
}

#[test]
fn resume_after_partial_run_does_not_duplicate() {
    let temp = tempfile::tempdir().unwrap();
    let raw = fixture_raw(temp.path());

    let mut first_options = common::run_options(temp.path(), raw.clone());
    first_options.stop_after_commits = Some(2);
    let first = runner::run(first_options).unwrap();
    assert!(!first.finished);
    assert_eq!(first.commits_completed, 2);

    let checkpoint = Checkpoint::load(&checkpoint_path(temp.path())).unwrap();
    assert!(!checkpoint.finished);
    assert_eq!(checkpoint.commits_completed, 2);
    assert!(checkpoint.byte_offset > 0);
    assert!(checkpoint.byte_offset < checkpoint.raw_size);

    let second = runner::run(common::run_options(temp.path(), raw.clone())).unwrap();
    assert!(second.finished);
    assert_eq!(second.commits_completed, 6);
    assert_eq!(second.resumed_from_offset, checkpoint.byte_offset);

    let output = temp.path().join("parquet");
    assert_eq!(count_rows(&output, "commits"), 6);
    // `--no-renames`: rename thành 2 file change (xóa src/a.py + thêm src/b.py).
    assert_eq!(count_rows(&output, "file_changes"), 6);

    let finished = Checkpoint::load(&checkpoint_path(temp.path())).unwrap();
    assert!(finished.finished);
    assert_eq!(finished.byte_offset, finished.raw_size);

    // Chạy lại khi đã finished: không làm gì thêm.
    let again = runner::run(common::run_options(temp.path(), raw)).unwrap();
    assert!(again.finished);
    assert_eq!(again.fragments_written, 0);
    assert_eq!(count_rows(&output, "commits"), 6);
}

#[test]
fn modified_raw_is_rejected_with_exit_code_2() {
    let temp = tempfile::tempdir().unwrap();
    let raw = fixture_raw(temp.path());

    let mut first_options = common::run_options(temp.path(), raw.clone());
    first_options.stop_after_commits = Some(2);
    runner::run(first_options).unwrap();

    let mut bytes = std::fs::read(&raw).unwrap();
    bytes.extend_from_slice(b"tampered\0");
    std::fs::write(&raw, bytes).unwrap();

    let error = runner::run(common::run_options(temp.path(), raw)).unwrap_err();
    assert!(matches!(error, ParserError::Checkpoint(_)));
    assert_eq!(error.exit_code(), 2);
}

#[test]
fn resume_quarantines_untracked_partial_and_fragments() {
    let temp = tempfile::tempdir().unwrap();
    let raw = fixture_raw(temp.path());

    let mut first_options = common::run_options(temp.path(), raw.clone());
    first_options.stop_after_commits = Some(2);
    runner::run(first_options).unwrap();

    // Log mới nhất trước: 2 commit đầu thuộc tuần 2021-01-04.
    let dir = temp
        .path()
        .join("parquet/repo=fixture_repo/year=2021/week_start=2021-01-04/commits");
    let stray_partial = dir.join("part-099999.parquet.partial");
    let stray_fragment = dir.join("part-000099.parquet");
    std::fs::write(&stray_partial, b"partial").unwrap();
    std::fs::write(&stray_fragment, b"stray").unwrap();
    let tracked = dir.join("part-000001.parquet");
    assert!(tracked.is_file());

    let second = runner::run(common::run_options(temp.path(), raw)).unwrap();
    assert!(second.finished);

    assert!(!stray_partial.exists());
    assert!(!stray_fragment.exists());
    assert!(tracked.is_file());

    let quarantined = common::files_under(&temp.path().join("quarantine/fixture_repo"), "");
    assert_eq!(quarantined.len(), 2, "phải quarantine đúng 2 file lạ");
}

#[test]
fn missing_checkpoint_with_existing_output_is_rejected() {
    let temp = tempfile::tempdir().unwrap();
    let raw = fixture_raw(temp.path());

    runner::run(common::run_options(temp.path(), raw.clone())).unwrap();
    std::fs::remove_file(checkpoint_path(temp.path())).unwrap();

    let error = runner::run(common::run_options(temp.path(), raw)).unwrap_err();
    assert!(matches!(error, ParserError::Checkpoint(_)));
    assert_eq!(error.exit_code(), 2);
}

#[test]
fn resume_disabled_with_existing_checkpoint_is_rejected() {
    let temp = tempfile::tempdir().unwrap();
    let raw = fixture_raw(temp.path());

    let mut first_options = common::run_options(temp.path(), raw.clone());
    first_options.stop_after_commits = Some(1);
    runner::run(first_options).unwrap();

    let mut options = common::run_options(temp.path(), raw);
    options.resume_enabled = false;
    let error = runner::run(options).unwrap_err();
    assert!(matches!(error, ParserError::Checkpoint(_)));
    assert_eq!(error.exit_code(), 2);
}
