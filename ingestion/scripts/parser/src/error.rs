use std::path::PathBuf;

/// Lỗi của parser. `exit_code` quyết định mã thoát CLI.
#[derive(Debug, thiserror::Error)]
pub enum ParserError {
    #[error("lỗi cấu hình: {0}")]
    Config(String),
    #[error("lỗi I/O {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("raw log không hợp lệ tại byte {offset}: {message}")]
    Format { offset: u64, message: String },
    #[error("checkpoint không khớp: {0}")]
    Checkpoint(String),
    #[error("lỗi Parquet: {0}")]
    Parquet(String),
}

impl ParserError {
    pub fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        ParserError::Io {
            path: path.into(),
            source,
        }
    }

    /// 0 = thành công, 1 = lỗi parse/IO/Parquet, 2 = cấu hình/checkpoint/usage.
    pub fn exit_code(&self) -> i32 {
        match self {
            ParserError::Config(_) | ParserError::Checkpoint(_) => 2,
            ParserError::Io { .. } | ParserError::Format { .. } | ParserError::Parquet(_) => 1,
        }
    }
}

impl From<parquet::errors::ParquetError> for ParserError {
    fn from(error: parquet::errors::ParquetError) -> Self {
        ParserError::Parquet(error.to_string())
    }
}

impl From<arrow::error::ArrowError> for ParserError {
    fn from(error: arrow::error::ArrowError) -> Self {
        ParserError::Parquet(error.to_string())
    }
}
