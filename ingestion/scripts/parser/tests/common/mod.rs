#![allow(dead_code)]

//! Fixture dùng chung: tạo repo Git thật và chạy đúng argv của Python extractor.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

pub const AUTHOR_NAME: &str = "Nguyễn Văn A";
pub const AUTHOR_EMAIL: &str = "a@example.com";

pub fn git(repo: &Path, args: &[&str], envs: &[(&str, &str)]) -> Output {
    let mut command = Command::new("git");
    command
        .arg("-C")
        .arg(repo)
        .args(["-c", "commit.gpgsign=false", "-c", "core.autocrlf=false"])
        .args(args);
    for (key, value) in envs {
        command.env(key, value);
    }
    command.output().expect("không chạy được git")
}

pub fn git_ok(repo: &Path, args: &[&str], envs: &[(&str, &str)]) -> Output {
    let output = git(repo, args, envs);
    assert!(
        output.status.success(),
        "git {args:?} thất bại: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

pub fn init_repo(path: &Path) {
    let output = Command::new("git")
        .args(["-c", "init.defaultBranch=main", "init", "--quiet"])
        .arg(path)
        .output()
        .expect("không chạy được git init");
    assert!(
        output.status.success(),
        "git init thất bại: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

pub fn write_file(repo: &Path, relative: &str, data: &[u8]) {
    let path = repo.join(relative);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, data).unwrap();
}

pub fn commit(repo: &Path, message: &str, date: &str, name: &str, email: &str, allow_empty: bool) {
    git_ok(repo, &["add", "-A"], &[]);
    let envs = [
        ("GIT_AUTHOR_DATE", date),
        ("GIT_COMMITTER_DATE", date),
        ("GIT_AUTHOR_NAME", name),
        ("GIT_AUTHOR_EMAIL", email),
        ("GIT_COMMITTER_NAME", name),
        ("GIT_COMMITTER_EMAIL", email),
    ];
    let mut args = vec!["commit", "--quiet", "-m", message];
    if allow_empty {
        args.push("--allow-empty");
    }
    git_ok(repo, &args, &envs);
}

/// Sáu commit xác định: root, multiline, rename, binary, empty, path có space.
pub fn build_history_repo(path: &Path) {
    init_repo(path);
    write_file(path, "README.md", b"hello\n");
    commit(
        path,
        "root commit",
        "2020-12-30T10:00:00+00:00",
        AUTHOR_NAME,
        AUTHOR_EMAIL,
        false,
    );

    write_file(path, "src/a.py", b"print('a')\n");
    commit(
        path,
        "add a\n\nmulti-line body\nsecond line",
        "2020-12-31T10:00:00+00:00",
        "Test User",
        "test@example.com",
        false,
    );

    git_ok(path, &["mv", "src/a.py", "src/b.py"], &[]);
    commit(
        path,
        "rename a to b",
        "2021-01-01T10:00:00+00:00",
        "Test User",
        "test@example.com",
        false,
    );

    write_file(path, "img/logo.png", b"\x89PNG\r\n\x1a\n\x00\x00\x00binary");
    commit(
        path,
        "add binary",
        "2021-01-04T10:00:00+00:00",
        "Test User",
        "test@example.com",
        false,
    );

    commit(
        path,
        "empty commit",
        "2021-01-05T10:00:00+00:00",
        "Test User",
        "test@example.com",
        true,
    );

    write_file(path, "docs/my file.txt", b"space\n");
    commit(
        path,
        "space path",
        "2021-01-06T10:00:00+00:00",
        "Test User",
        "test@example.com",
        false,
    );
}

/// Sáu commit xen kẽ hai tuần (topology tuyến tính, author date không đơn điệu)
/// để mô phỏng partition bounce khi log chạy theo thứ tự mặc định (mới nhất trước).
pub fn build_bounce_repo(path: &Path) {
    init_repo(path);
    let dates = [
        "2021-01-04T10:00:00+00:00",
        "2021-01-11T10:00:00+00:00",
        "2021-01-04T11:00:00+00:00",
        "2021-01-11T11:00:00+00:00",
        "2021-01-05T10:00:00+00:00",
        "2021-01-12T10:00:00+00:00",
    ];
    for (index, date) in dates.iter().enumerate() {
        write_file(path, &format!("file{index}.txt"), b"x\n");
        commit(
            path,
            &format!("bounce commit {index}"),
            date,
            AUTHOR_NAME,
            AUTHOR_EMAIL,
            false,
        );
    }
}

/// Repo có một merge commit thật để kiểm chứng `--diff-merges=first-parent`.
pub fn build_merge_repo(path: &Path) {
    init_repo(path);
    write_file(path, "base.txt", b"base\n");
    commit(
        path,
        "base",
        "2021-02-01T10:00:00+00:00",
        AUTHOR_NAME,
        AUTHOR_EMAIL,
        false,
    );

    git_ok(path, &["checkout", "--quiet", "-b", "feature"], &[]);
    write_file(path, "feature.txt", b"feature\n");
    commit(
        path,
        "feature",
        "2021-02-02T10:00:00+00:00",
        AUTHOR_NAME,
        AUTHOR_EMAIL,
        false,
    );

    git_ok(path, &["checkout", "--quiet", "main"], &[]);
    write_file(path, "main.txt", b"main\n");
    commit(
        path,
        "main",
        "2021-02-03T10:00:00+00:00",
        AUTHOR_NAME,
        AUTHOR_EMAIL,
        false,
    );

    let envs = [
        ("GIT_AUTHOR_DATE", "2021-02-04T10:00:00+00:00"),
        ("GIT_COMMITTER_DATE", "2021-02-04T10:00:00+00:00"),
        ("GIT_AUTHOR_NAME", AUTHOR_NAME),
        ("GIT_AUTHOR_EMAIL", AUTHOR_EMAIL),
        ("GIT_COMMITTER_NAME", AUTHOR_NAME),
        ("GIT_COMMITTER_EMAIL", AUTHOR_EMAIL),
    ];
    git_ok(
        path,
        &[
            "merge",
            "--quiet",
            "--no-ff",
            "-m",
            "merge feature",
            "feature",
        ],
        &envs,
    );
}

/// Phản chiếu chính xác argv của `ingestion/extractor.py::build_git_command`.
pub fn extractor_args(repository: &Path) -> Vec<std::ffi::OsString> {
    let format = "--format=--COMMIT--%x00%H%x00%P%x00%aI%x00%an%x00%ae%x00%s%x00%b";
    let mut args: Vec<std::ffi::OsString> = vec![
        "-c".into(),
        "core.quotepath=false".into(),
        "-c".into(),
        "log.showSignature=false".into(),
        "-c".into(),
        "i18n.logOutputEncoding=UTF-8".into(),
        "--no-pager".into(),
        "-C".into(),
        repository.as_os_str().to_owned(),
        "log".into(),
        "--all".into(),
        "--root".into(),
        "--diff-merges=first-parent".into(),
        "--no-renames".into(),
        "--no-mailmap".into(),
        "--no-show-signature".into(),
        "--encoding=UTF-8".into(),
        format.into(),
        "--numstat".into(),
        "-z".into(),
        "--no-ext-diff".into(),
        "--no-textconv".into(),
        "--no-color".into(),
    ];
    args.insert(0, "git".into());
    args
}

/// Chạy extractor trực tiếp bằng git (byte framing giống Python).
pub fn extract_raw(repository: &Path, raw_path: &Path) -> PathBuf {
    if let Some(parent) = raw_path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let stdout = std::fs::File::create(raw_path).unwrap();
    let output = Command::new("git")
        .args(extractor_args(repository).into_iter().skip(1))
        .stdout(stdout)
        .stderr(std::process::Stdio::piped())
        .output()
        .expect("không chạy được extractor");
    assert!(
        output.status.success(),
        "extractor thất bại: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    raw_path.to_path_buf()
}

/// Repo fixture + raw đã trích xuất, trả về (raw_path, tempdir).
pub fn fixture_raw() -> (PathBuf, tempfile::TempDir) {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    build_history_repo(&repo);
    let raw = temp.path().join("raw").join("fixture").join("history.raw");
    extract_raw(&repo, &raw);
    (raw, temp)
}

pub fn raw_token(bytes: &[u8]) -> Vec<u8> {
    let mut out = bytes.to_vec();
    out.push(0);
    out
}

/// Dựng một commit thủ công: marker + 7 header field + các token raw.
pub fn synthetic_commit(header: &[&[u8]], body_tokens: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"--COMMIT--\0");
    assert_eq!(header.len(), 7, "header phải có đúng 7 field");
    for field in header {
        out.extend_from_slice(field);
        out.push(0);
    }
    for token in body_tokens {
        out.extend_from_slice(token);
        out.push(0);
    }
    out
}

pub const VALID_HASH: &str = "0123456789abcdef0123456789abcdef01234567";
pub const PARENT_HASH: &str = "1111111111111111111111111111111111111111";

pub const FIXTURE_REPO_ID: &str = "fixture_repo";

pub fn parser_config(temp: &Path) -> churn_parser::config::ParserConfig {
    use churn_parser::config::Compression;

    churn_parser::config::ParserConfig {
        raw_root: temp.join("raw"),
        output_root: temp.join("parquet"),
        checkpoint_root: temp.join("checkpoints"),
        quarantine_root: temp.join("quarantine"),
        read_buffer_bytes: 64,
        target_fragment_bytes: 1 << 30,
        max_rows_per_fragment: 1000,
        max_buffered_bytes: 1 << 30,
        max_buffered_rows: 1000,
        compression: Compression::Zstd,
        compression_level: 3,
        schema_version: 1,
        resume_enabled: true,
    }
}

pub fn run_options(temp: &Path, raw: PathBuf) -> churn_parser::runner::RunOptions {
    let parser = parser_config(temp);
    churn_parser::runner::RunOptions {
        output_root: parser.output_root.clone(),
        checkpoint_root: parser.checkpoint_root.clone(),
        parser,
        raw_path: raw,
        repo_id: FIXTURE_REPO_ID.to_string(),
        resume_enabled: true,
        stop_after_commits: None,
    }
}

pub fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_files(&path, out);
        } else {
            out.push(path);
        }
    }
}

pub fn files_under(dir: &Path, suffix: &str) -> Vec<PathBuf> {
    let mut files = Vec::new();
    collect_files(dir, &mut files);
    files
        .into_iter()
        .filter(|path| path.to_string_lossy().ends_with(suffix))
        .collect()
}

pub fn count_fragments(root: &Path, dataset: &str) -> usize {
    files_under(root, ".parquet")
        .into_iter()
        .filter(|path| {
            path.parent()
                .and_then(|parent| parent.file_name())
                .map(|name| name == dataset)
                .unwrap_or(false)
        })
        .count()
}
