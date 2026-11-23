mod common;

use churn_parser::paths::{week_start, Partition};
use churn_parser::runner;
use chrono::NaiveDate;

fn date(y: i32, m: u32, d: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, d).unwrap()
}

#[test]
fn year_boundary_uses_week_start_year() {
    assert_eq!(week_start(date(2020, 12, 31)), date(2020, 12, 28));
    assert_eq!(week_start(date(2021, 1, 1)), date(2020, 12, 28));
    assert_eq!(week_start(date(2021, 1, 4)), date(2021, 1, 4));

    let partition = Partition::from_date("repo", date(2021, 1, 1));
    assert_eq!(partition.year, 2020);
}

#[test]
fn runner_writes_expected_partition_directories() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    common::build_history_repo(&repo);
    let raw = common::extract_raw(&repo, &temp.path().join("raw/fixture_repo/history.raw"));

    let summary = runner::run(common::run_options(temp.path(), raw)).unwrap();
    assert!(summary.finished);
    assert_eq!(summary.commits_completed, 6);

    let output = temp.path().join("parquet");
    let first = output
        .join("repo=fixture_repo")
        .join("year=2020")
        .join("week_start=2020-12-28");
    let second = output
        .join("repo=fixture_repo")
        .join("year=2021")
        .join("week_start=2021-01-04");

    assert!(first.join("commits").join("part-000001.parquet").is_file());
    assert!(first.join("file_changes").join("part-000001.parquet").is_file());
    assert!(second.join("commits").join("part-000001.parquet").is_file());
    assert!(second.join("file_changes").join("part-000001.parquet").is_file());

    // Tuần 2021-01-01 thuộc partition 2020-12-28, không sinh year=2021/week_start=2020-12-28.
    assert!(!output
        .join("repo=fixture_repo")
        .join("year=2021")
        .join("week_start=2020-12-28")
        .exists());
}

#[test]
fn partition_bounce_merges_into_one_fragment_per_week() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    common::build_bounce_repo(&repo);
    let raw = common::extract_raw(&repo, &temp.path().join("raw/fixture_repo/history.raw"));

    let summary = runner::run(common::run_options(temp.path(), raw)).unwrap();
    assert!(summary.finished);
    assert_eq!(summary.commits_completed, 6);

    let output = temp.path().join("parquet");
    assert_eq!(common::count_fragments(&output, "commits"), 2);
    assert_eq!(common::count_fragments(&output, "file_changes"), 2);
    // Chỉ một lần save ở EOF thay vì mỗi lần đổi partition.
    assert_eq!(summary.checkpoint_saves, 1);

    for week in ["2021-01-04", "2021-01-11"] {
        let dir = output
            .join("repo=fixture_repo/year=2021")
            .join(format!("week_start={week}"));
        assert!(dir.join("commits/part-000001.parquet").is_file());
        assert!(dir.join("file_changes/part-000001.parquet").is_file());
    }
}

#[test]
fn partition_can_be_revisited_and_numbering_continues() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    common::build_history_repo(&repo);
    let raw = common::extract_raw(&repo, &temp.path().join("raw/fixture_repo/history.raw"));

    let mut options = common::run_options(temp.path(), raw);
    // Mỗi commit một fragment để kiểm tra đánh số part trong cùng partition.
    options.parser.max_rows_per_fragment = 1;
    runner::run(options).unwrap();

    let dir = temp
        .path()
        .join("parquet/repo=fixture_repo/year=2021/week_start=2021-01-04/commits");
    let files = common::files_under(&dir, ".parquet");
    assert_eq!(files.len(), 3, "ba commit cùng tuần phải thành ba part");
    for (index, part) in (1..=3).enumerate() {
        assert!(
            dir.join(format!("part-{part:06}.parquet")).is_file(),
            "thiếu part {} (index {index})",
            part
        );
    }
}
