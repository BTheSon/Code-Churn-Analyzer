//! Bản ghi đã parse (chưa gắn partition).

use chrono::{DateTime, Utc};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitRecord {
    pub hash: String,
    pub parent_hashes: Vec<String>,
    pub author_date: DateTime<Utc>,
    pub author_name: String,
    pub author_email: String,
    pub subject: String,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileChangeRecord {
    /// `None` = file nhị phân (numstat `-`/`-`).
    pub added_lines: Option<u64>,
    pub deleted_lines: Option<u64>,
    /// Đường dẫn file của record. Extractor hiện dùng `--no-renames` nên rename
    /// xuất hiện thành hai record (xóa path cũ, thêm path mới); raw cũ có rename
    /// vẫn được lưu path đích, không có `old_file_path`.
    pub file_path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCommit {
    pub record: CommitRecord,
    pub changes: Vec<FileChangeRecord>,
    /// Offset bắt đầu marker `--COMMIT--` của commit này.
    pub start_offset: u64,
    /// Offset bắt đầu marker của commit kế tiếp, hoặc kích thước raw tại EOF.
    pub end_offset: u64,
}
