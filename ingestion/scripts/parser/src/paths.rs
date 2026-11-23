//! `repo_id`, tuần ISO (thứ Hai) và đường dẫn partition.

use chrono::{Datelike, Days, NaiveDate};

use crate::error::ParserError;

/// Sinh `repo_id` giống `ingestion/config.py::repo_id_for`.
pub fn repo_id_for(name: &str, clone_url: &str) -> String {
    let trimmed = clone_url.trim().trim_end_matches('/');
    let without_git = trimmed.strip_suffix(".git").unwrap_or(trimmed);

    let candidate = match without_git.rsplit_once('/') {
        Some((prefix, repo)) => {
            let owner = prefix
                .rsplit(['/', ':'])
                .next()
                .unwrap_or_default()
                .trim();
            if owner.is_empty() || repo.is_empty() {
                name.to_string()
            } else {
                format!("{owner}_{repo}")
            }
        }
        None => name.to_string(),
    };

    slugify(&candidate)
}

fn slugify(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut previous_was_separator = false;
    for ch in input.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            out.push(ch);
            previous_was_separator = false;
        } else if !previous_was_separator {
            out.push('_');
            previous_was_separator = true;
        }
    }

    let trimmed = out.trim_matches(|c| matches!(c, '.' | '_' | '-'));
    if trimmed.is_empty() {
        "repo".to_string()
    } else {
        trimmed.to_string()
    }
}

/// `repo_id` dùng làm tên thư mục/partition: chỉ cho phép ký tự an toàn.
pub fn validate_repo_id(repo_id: &str) -> Result<(), ParserError> {
    if repo_id.is_empty() {
        return Err(ParserError::Config("repo_id không được rỗng".into()));
    }
    if !repo_id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err(ParserError::Config(format!(
            "repo_id chỉ được chứa chữ, số, '.', '_', '-': {repo_id:?}"
        )));
    }
    Ok(())
}

/// Thứ Hai của tuần chứa `date`.
pub fn week_start(date: NaiveDate) -> NaiveDate {
    date - Days::new(u64::from(date.weekday().num_days_from_monday()))
}

/// Chuyển byte Git sang String không mất dữ liệu.
///
/// - UTF-8 hợp lệ: giữ nguyên.
/// - Có byte không hợp lệ: escape `%` thành `%25` và byte lỗi thành `%XX`
///   (chữ hoa), nhờ vậy có thể giải ngược chính xác về byte gốc.
pub fn encode_lossless(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => text.to_string(),
        Err(_) => {
            let mut out = String::with_capacity(bytes.len());
            for &byte in bytes {
                if byte == b'%' {
                    out.push_str("%25");
                } else if (0x20..=0x7E).contains(&byte) {
                    out.push(byte as char);
                } else {
                    out.push_str(&format!("%{byte:02X}"));
                }
            }
            out
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Partition {
    pub repo: String,
    pub year: i32,
    pub week_start: NaiveDate,
}

impl Partition {
    pub fn from_date(repo: &str, date: NaiveDate) -> Self {
        let start = week_start(date);
        Self {
            repo: repo.to_string(),
            year: start.year(),
            week_start: start,
        }
    }

    /// `<repo_id>/year=YYYY/week_start=YYYY-MM-DD` dùng dấu '/' cho cả Windows.
    pub fn relative_dir(&self) -> String {
        format!(
            "repo={}/year={}/week_start={}",
            self.repo,
            self.year,
            self.week_start.format("%Y-%m-%d")
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn date(y: i32, m: u32, d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, d).unwrap()
    }

    #[test]
    fn repo_id_matches_python_examples() {
        assert_eq!(
            repo_id_for("linux", "https://github.com/torvalds/linux.git"),
            "torvalds_linux"
        );
        assert_eq!(
            repo_id_for("Sqlite", "https://github.com/sqlite/sqlite.git"),
            "sqlite_sqlite"
        );
        assert_eq!(repo_id_for("My Repo", ""), "My_Repo");
        assert_eq!(
            repo_id_for("x", "git@github.com:owner/repo.git"),
            "owner_repo"
        );
    }

    #[test]
    fn week_start_is_monday() {
        assert_eq!(week_start(date(2023, 1, 1)), date(2022, 12, 26));
        assert_eq!(week_start(date(2021, 1, 1)), date(2020, 12, 28));
        assert_eq!(week_start(date(2021, 1, 4)), date(2021, 1, 4));
    }

    #[test]
    fn partition_uses_year_of_week_start() {
        let partition = Partition::from_date("sqlite_sqlite", date(2021, 1, 1));
        assert_eq!(partition.year, 2020);
        assert_eq!(
            partition.relative_dir(),
            "repo=sqlite_sqlite/year=2020/week_start=2020-12-28"
        );
    }

    #[test]
    fn future_author_date_is_partitioned_as_is() {
        // Linux có commit author date rác (2030) — parser giữ nguyên, không lọc.
        let partition = Partition::from_date("torvalds_linux", date(2030, 8, 14));
        assert_eq!(partition.year, 2030);
        assert_eq!(partition.week_start, date(2030, 8, 12));
    }

    #[test]
    fn lossless_encoding_keeps_valid_utf8_and_escapes_invalid_bytes() {
        assert_eq!(encode_lossless("Nguyễn 100%".as_bytes()), "Nguyễn 100%");
        assert_eq!(encode_lossless(b"a\xFFb%c"), "a%FFb%25c");
    }
}
