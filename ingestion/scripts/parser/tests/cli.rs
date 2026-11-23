mod common;

use std::path::Path;
use std::process::Command;

fn pipeline_config(temp: &Path, raw_root: &Path) -> std::path::PathBuf {
    let config_dir = temp.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let path = config_dir.join("repos.yaml");
    let slash = |path: &Path| path.to_string_lossy().replace('\\', "/");
    let body = format!(
        "repositories:\n  - name: fixture\n    clone_url: https://github.com/example/fixture.git\n    enabled: true\nparser:\n  raw_root: {}\n  output_root: {}\n  checkpoint_root: {}\n  quarantine_root: {}\n  compression: uncompressed\n",
        slash(raw_root),
        slash(&temp.join("parquet")),
        slash(&temp.join("checkpoints")),
        slash(&temp.join("quarantine")),
    );
    std::fs::write(&path, body).unwrap();
    path
}

fn run_cli(args: &[&std::ffi::OsStr]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_churn-parser"))
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn single_file_mode_exits_zero() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    common::build_history_repo(&repo);
    let raw_root = temp.path().join("raw");
    let raw = common::extract_raw(&repo, &raw_root.join("fixture_repo/history.raw"));
    let config = pipeline_config(temp.path(), &raw_root);

    let output = run_cli(&[
        "--config".as_ref(),
        config.as_os_str(),
        "--raw".as_ref(),
        raw.as_os_str(),
        "--repo-id".as_ref(),
        std::ffi::OsStr::new("fixture_repo"),
    ]);

    assert_eq!(output.status.code(), Some(0), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(temp
        .path()
        .join("parquet/repo=fixture_repo/year=2020/week_start=2020-12-28/commits/part-000001.parquet")
        .is_file());
}

#[test]
fn unknown_repo_exits_2() {
    let temp = tempfile::tempdir().unwrap();
    let config = pipeline_config(temp.path(), &temp.path().join("raw"));

    let output = run_cli(&[
        "--config".as_ref(),
        config.as_os_str(),
        "--repo".as_ref(),
        std::ffi::OsStr::new("missing"),
    ]);
    assert_eq!(output.status.code(), Some(2));
}

#[test]
fn missing_raw_exits_1() {
    let temp = tempfile::tempdir().unwrap();
    let config = pipeline_config(temp.path(), &temp.path().join("raw"));

    let output = run_cli(&[
        "--config".as_ref(),
        config.as_os_str(),
        "--repo".as_ref(),
        std::ffi::OsStr::new("fixture"),
    ]);
    assert_eq!(output.status.code(), Some(1));
}

#[test]
fn invalid_repo_id_exits_2() {
    let temp = tempfile::tempdir().unwrap();
    let config = pipeline_config(temp.path(), &temp.path().join("raw"));

    let output = run_cli(&[
        "--config".as_ref(),
        config.as_os_str(),
        "--raw".as_ref(),
        std::ffi::OsStr::new("whatever.raw"),
        "--repo-id".as_ref(),
        std::ffi::OsStr::new("../escape"),
    ]);
    assert_eq!(output.status.code(), Some(2));
}

#[test]
fn raw_without_repo_id_exits_2() {
    let temp = tempfile::tempdir().unwrap();
    let config = pipeline_config(temp.path(), &temp.path().join("raw"));

    let output = run_cli(&[
        "--config".as_ref(),
        config.as_os_str(),
        "--raw".as_ref(),
        std::ffi::OsStr::new("whatever.raw"),
    ]);
    assert_eq!(output.status.code(), Some(2));
}
