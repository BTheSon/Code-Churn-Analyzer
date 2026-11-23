mod common;

use std::collections::HashSet;
use std::path::Path;

use arrow::array::{Array, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use churn_parser::runner;

fn files_in_dataset(root: &Path, dataset: &str) -> Vec<std::path::PathBuf> {
    common::files_under(root, ".parquet")
        .into_iter()
        .filter(|path| {
            path.parent()
                .and_then(|parent| parent.file_name())
                .map(|name| name == dataset)
                .unwrap_or(false)
        })
        .collect()
}

fn commit_hashes(root: &Path) -> Vec<String> {
    let mut hashes = Vec::new();
    for path in files_in_dataset(root, "commits") {
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        for batch in builder.build().unwrap() {
            let batch = batch.unwrap();
            let column = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("cột commit_hash phải là Utf8");
            for index in 0..column.len() {
                hashes.push(column.value(index).to_string());
            }
        }
    }
    hashes
}

fn row_count(root: &Path, dataset: &str) -> usize {
    let mut total = 0usize;
    for path in files_in_dataset(root, dataset) {
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        for batch in builder.build().unwrap() {
            total += batch.unwrap().num_rows();
        }
    }
    total
}

fn bounce_raw(temp: &Path) -> std::path::PathBuf {
    let repo = temp.join("repo");
    common::build_bounce_repo(&repo);
    common::extract_raw(&repo, &temp.join("raw/fixture_repo/history.raw"))
}

#[test]
fn global_buffer_flushes_without_splitting_commits() {
    let temp = tempfile::tempdir().unwrap();
    let raw = bounce_raw(temp.path());

    let mut options = common::run_options(temp.path(), raw);
    // Ép nhiều đợt flush để kiểm tra commit không bị tách và không trùng.
    options.parser.max_buffered_rows = 4;
    options.parser.max_buffered_bytes = u64::MAX;
    let summary = runner::run(options).unwrap();

    assert!(summary.finished);
    assert_eq!(summary.commits_completed, 6);
    assert!(summary.checkpoint_saves >= 2, "phải flush nhiều đợt");

    let output = temp.path().join("parquet");
    let fragments = common::count_fragments(&output, "commits");
    assert!((2..=6).contains(&fragments), "số fragment bất thường: {fragments}");

    let hashes = commit_hashes(&output);
    assert_eq!(hashes.len(), 6);
    let unique: HashSet<&String> = hashes.iter().collect();
    assert_eq!(unique.len(), 6, "commit bị ghi trùng giữa các fragment");
    assert_eq!(row_count(&output, "file_changes"), 6);
}

#[test]
fn resume_with_multiple_partition_buffers_does_not_duplicate() {
    let temp = tempfile::tempdir().unwrap();
    let raw = bounce_raw(temp.path());

    let mut first = common::run_options(temp.path(), raw.clone());
    first.stop_after_commits = Some(5);
    let partial = runner::run(first).unwrap();
    assert!(!partial.finished);
    assert_eq!(partial.commits_completed, 5);

    let second = runner::run(common::run_options(temp.path(), raw)).unwrap();
    assert!(second.finished);
    assert_eq!(second.commits_completed, 6);

    let output = temp.path().join("parquet");
    let hashes = commit_hashes(&output);
    assert_eq!(hashes.len(), 6);
    let unique: HashSet<&String> = hashes.iter().collect();
    assert_eq!(unique.len(), 6);
    assert_eq!(row_count(&output, "file_changes"), 6);
}
