mod common;

use std::fs::File;
use std::path::Path;

use churn_parser::error::ParserError;
use churn_parser::grammar::LogParser;
use churn_parser::model::ParsedCommit;

use common::{raw_token, synthetic_commit, VALID_HASH};

fn parse_file(path: &Path) -> Vec<ParsedCommit> {
    let file = File::open(path).unwrap();
    let mut parser = LogParser::new(file, 0, 4096, path);
    let mut commits = Vec::new();
    while let Some(commit) = parser.next_commit().unwrap() {
        commits.push(commit);
    }
    commits
}

fn parse_bytes(bytes: &[u8]) -> Result<Vec<ParsedCommit>, ParserError> {
    let mut parser = LogParser::new(bytes, 0, 16, "memory");
    let mut commits = Vec::new();
    while let Some(commit) = parser.next_commit()? {
        commits.push(commit);
    }
    Ok(commits)
}

#[test]
fn parses_real_git_fixture() {
    let (raw, _temp) = common::fixture_raw();
    let commits = parse_file(&raw);

    assert_eq!(commits.len(), 6);
    for pair in commits.windows(2) {
        assert_eq!(pair[0].end_offset, pair[1].start_offset);
    }

    // Extractor mới không dùng `--reverse`: log đi theo thứ tự mặc định (mới nhất trước).
    let subjects: Vec<&str> = commits
        .iter()
        .map(|commit| commit.record.subject.as_str())
        .collect();
    assert_eq!(
        subjects,
        [
            "space path",
            "empty commit",
            "add binary",
            "rename a to b",
            "add a",
            "root commit",
        ]
    );

    let root = &commits[5];
    assert!(root.record.parent_hashes.is_empty());
    assert_eq!(root.record.subject, "root commit");
    assert_eq!(root.record.author_name, common::AUTHOR_NAME);
    assert_eq!(root.record.author_email, common::AUTHOR_EMAIL);
    assert_eq!(root.record.author_date.to_rfc3339(), "2020-12-30T10:00:00+00:00");
    assert_eq!(root.changes.len(), 1);
    assert_eq!(root.changes[0].file_path, "README.md");
    assert_eq!(root.changes[0].added_lines, Some(1));
    assert_eq!(root.changes[0].deleted_lines, Some(0));

    let multiline = &commits[4];
    assert_eq!(multiline.record.subject, "add a");
    assert!(multiline.record.body.contains("multi-line body"));
    assert!(multiline.record.body.contains("second line"));

    // `--no-renames`: rename được biểu diễn thành một lần xóa và một lần thêm.
    let rename = &commits[3];
    assert_eq!(rename.record.author_date.to_rfc3339(), "2021-01-01T10:00:00+00:00");
    assert_eq!(rename.changes.len(), 2);
    let mut paths: Vec<&str> = rename
        .changes
        .iter()
        .map(|change| change.file_path.as_str())
        .collect();
    paths.sort_unstable();
    assert_eq!(paths, ["src/a.py", "src/b.py"]);
    assert_eq!(
        rename
            .changes
            .iter()
            .map(|change| (change.added_lines, change.deleted_lines))
            .fold((0, 0), |acc, counts| (
                acc.0 + counts.0.unwrap_or(0),
                acc.1 + counts.1.unwrap_or(0)
            )),
        (1, 1)
    );

    let binary = &commits[2];
    assert_eq!(binary.changes.len(), 1);
    assert_eq!(binary.changes[0].file_path, "img/logo.png");
    assert_eq!(binary.changes[0].added_lines, None);
    assert_eq!(binary.changes[0].deleted_lines, None);

    assert!(commits[1].changes.is_empty());
    assert_eq!(commits[1].record.subject, "empty commit");

    assert_eq!(commits[0].changes[0].file_path, "docs/my file.txt");
}

#[test]
fn parses_merge_commit_with_first_parent_diff() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    common::build_merge_repo(&repo);
    let raw = common::extract_raw(&repo, &temp.path().join("raw/fixture_repo/history.raw"));

    let commits = parse_file(&raw);
    let merge = commits
        .iter()
        .find(|commit| commit.record.subject == "merge feature")
        .expect("phải có merge commit trong raw");

    assert_eq!(merge.record.parent_hashes.len(), 2);
    // `--diff-merges=first-parent`: merge chỉ chứa thay đổi so với cha đầu.
    assert_eq!(merge.changes.len(), 1);
    assert_eq!(merge.changes[0].file_path, "feature.txt");
    assert_eq!(merge.changes[0].added_lines, Some(1));
    assert_eq!(merge.changes[0].deleted_lines, Some(0));
}

#[test]
fn real_format_has_lf_prefix_and_no_lf_after_marker() {
    let (raw, _temp) = common::fixture_raw();
    let bytes = std::fs::read(raw).unwrap();

    // Gate framing: LF chỉ đứng trước token numstat đầu tiên.
    assert!(bytes.windows(b"\n1\t0\tREADME.md\0".len()).any(|w| w == b"\n1\t0\tREADME.md\0"));
    assert!(!bytes.windows(b"--COMMIT--\n".len()).any(|w| w == b"--COMMIT--\n"));
}

#[test]
fn rename_path_may_equal_marker() {
    let empty: &[u8] = b"";
    let first = synthetic_commit(
        &[
            VALID_HASH.as_bytes(),
            empty,
            b"2021-01-01T00:00:00+00:00",
            b"A",
            b"a@example.com",
            b"subject",
            empty,
        ],
        &[
            b"1\t0\t".to_vec(),
            b"old.txt".to_vec(),
            b"--COMMIT--".to_vec(),
        ],
    );
    let second = synthetic_commit(
        &[
            b"2222222222222222222222222222222222222222",
            empty,
            b"2021-01-02T00:00:00+00:00",
            b"A",
            b"a@example.com",
            b"second",
            empty,
        ],
        &[b"\n2\t1\tnew.txt".to_vec()],
    );

    let mut raw = first;
    raw.extend_from_slice(&second);

    let commits = parse_bytes(&raw).unwrap();
    assert_eq!(commits.len(), 2);
    assert_eq!(commits[0].changes[0].file_path, "--COMMIT--");
    assert_eq!(commits[1].changes[0].file_path, "new.txt");
}

#[test]
fn converts_author_date_offset_to_utc_and_escapes_invalid_utf8() {
    let empty: &[u8] = b"";
    let raw = synthetic_commit(
        &[
            VALID_HASH.as_bytes(),
            empty,
            b"2021-01-01T00:00:00+07:00",
            b"Nguyen",
            empty,
            b"unicode path",
            empty,
        ],
        &[b"1\t2\tcaf\xe9.py".to_vec()],
    );

    let commits = parse_bytes(&raw).unwrap();
    let commit = &commits[0];
    assert_eq!(commit.record.author_date.to_rfc3339(), "2020-12-31T17:00:00+00:00");
    assert_eq!(commit.record.author_email, "");
    assert_eq!(commit.changes[0].file_path, "caf%E9.py");
    assert_eq!(commit.changes[0].added_lines, Some(1));
    assert_eq!(commit.changes[0].deleted_lines, Some(2));
}

#[test]
fn keeps_valid_utf8_path_and_author_unchanged() {
    let empty: &[u8] = b"";
    let raw = synthetic_commit(
        &[
            VALID_HASH.as_bytes(),
            empty,
            b"2021-01-01T00:00:00+00:00",
            "Nguyễn Văn A".as_bytes(),
            b"a@example.com",
            "đường dẫn unicode".as_bytes(),
            empty,
        ],
        &["1\t0\tdocs/đường dẫn.txt".as_bytes().to_vec()],
    );

    let commits = parse_bytes(&raw).unwrap();
    assert_eq!(commits[0].record.author_name, "Nguyễn Văn A");
    assert_eq!(commits[0].record.subject, "đường dẫn unicode");
    assert_eq!(commits[0].changes[0].file_path, "docs/đường dẫn.txt");
}

#[test]
fn binary_rename_uses_null_counts_and_target_path() {
    let empty: &[u8] = b"";
    let raw = synthetic_commit(
        &[
            VALID_HASH.as_bytes(),
            empty,
            b"2021-01-01T00:00:00+00:00",
            b"A",
            b"a@example.com",
            b"binary rename",
            empty,
        ],
        &[
            b"-\t-\t".to_vec(),
            b"old.bin".to_vec(),
            b"new.bin".to_vec(),
        ],
    );

    let commits = parse_bytes(&raw).unwrap();
    let change = &commits[0].changes[0];
    assert_eq!(change.added_lines, None);
    assert_eq!(change.deleted_lines, None);
    assert_eq!(change.file_path, "new.bin");
}

#[test]
fn rejects_truncated_token() {
    let empty: &[u8] = b"";
    let mut raw = synthetic_commit(
        &[
            VALID_HASH.as_bytes(),
            empty,
            b"2021-01-01T00:00:00+00:00",
            b"A",
            b"a@example.com",
            b"subject",
            empty,
        ],
        &[b"1\t0\tfile.txt".to_vec()],
    );
    raw.pop();

    let error = parse_bytes(&raw).unwrap_err();
    assert!(matches!(error, ParserError::Format { .. }));
    assert_eq!(error.exit_code(), 1);
}

#[test]
fn rejects_malformed_numstat() {
    let empty: &[u8] = b"";
    let raw = synthetic_commit(
        &[
            VALID_HASH.as_bytes(),
            empty,
            b"2021-01-01T00:00:00+00:00",
            b"A",
            b"a@example.com",
            b"subject",
            empty,
        ],
        &[raw_token(b"123")],
    );

    let error = parse_bytes(&raw).unwrap_err();
    assert!(matches!(error, ParserError::Format { .. }));
}

#[test]
fn rejects_mixed_dash_and_number() {
    let empty: &[u8] = b"";
    let raw = synthetic_commit(
        &[
            VALID_HASH.as_bytes(),
            empty,
            b"2021-01-01T00:00:00+00:00",
            b"A",
            b"a@example.com",
            b"subject",
            empty,
        ],
        &[raw_token(b"-\t2\tfile.txt")],
    );

    let error = parse_bytes(&raw).unwrap_err();
    assert!(matches!(error, ParserError::Format { .. }));
}

#[test]
fn rejects_missing_leading_marker() {
    let error = parse_bytes(b"garbage\0").unwrap_err();
    assert!(matches!(error, ParserError::Format { .. }));
}

#[test]
fn rejects_empty_raw() {
    let error = parse_bytes(b"").unwrap_err();
    assert!(matches!(error, ParserError::Format { offset: 0, .. }));
}

#[test]
fn rejects_truncated_header() {
    let raw = b"--COMMIT--\0abc\0";
    // Có marker + 1 field thì phải là header cụt, không phải EOF sạch.
    let error = parse_bytes(raw).unwrap_err();
    assert!(matches!(error, ParserError::Format { .. }));
}
