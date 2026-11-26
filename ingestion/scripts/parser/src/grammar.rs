//! State machine parse raw log.
//!
//! Framing (đã kiểm chứng trên Git 2.46) do
//! `ingestion/extractor.py::build_git_command` sinh ra với `--diff-merges=first-parent`,
//! `--no-renames` và thứ tự log mặc định (mới nhất trước):
//!
//! ```text
//! --COMMIT--\0<hash>\0<parents>\0<aI>\0<an>\0<ae>\0<subject>\0<body>\0
//! \n<added>\t<deleted>\t<path>\0
//! <added>\t<deleted>\t\0<old>\0<new>\0   (legacy: raw cũ có --find-renames)
//! -\t-\t<path>\0
//! ```
//!
//! Merge commit có nhiều parent và numstat so với cha đầu tiên. Với `--no-renames`,
//! rename xuất hiện thành hai record xóa + thêm; nhánh rename giữ lại để vẫn đọc được
//! raw cũ. `--COMMIT--` chỉ được nhận diện tại ranh giới record.

use std::io::Read;
use std::path::Path;

use chrono::{DateTime, Utc};

use crate::error::ParserError;
use crate::model::{CommitRecord, FileChangeRecord, ParsedCommit};
use crate::paths::encode_lossless;
use crate::raw_reader::{Token, TokenReader};

pub const COMMIT_MARKER: &[u8] = b"--COMMIT--";

pub struct LogParser<R: Read> {
    tokens: TokenReader<R>,
    pending: Option<Token>,
    started: bool,
}

impl<R: Read> LogParser<R> {
    pub fn new(reader: R, start_offset: u64, buffer_bytes: usize, path: impl AsRef<Path>) -> Self {
        let path = path.as_ref().to_path_buf();
        Self {
            tokens: TokenReader::new(reader, start_offset, buffer_bytes, &path),
            pending: None,
            started: false,
        }
    }

    /// Commit kế tiếp; `None` khi hết raw.
    pub fn next_commit(&mut self) -> Result<Option<ParsedCommit>, ParserError> {
        let marker = match self.take_token()? {
            Some(token) => token,
            None => {
                if !self.started && self.tokens.offset() == 0 {
                    return Err(ParserError::Format {
                        offset: 0,
                        message: "raw rỗng, không có commit nào".into(),
                    });
                }
                return Ok(None);
            }
        };
        self.started = true;
        let start_offset = marker.start;

        if marker.bytes != COMMIT_MARKER {
            return Err(ParserError::Format {
                offset: marker.start,
                message: format!(
                    "mong đợi marker --COMMIT--, nhận {:?}",
                    preview(&marker.bytes)
                ),
            });
        }

        let hash_token = self.require_header_field("commit hash", start_offset)?;
        let parents_token = self.require_header_field("parents", start_offset)?;
        let date_token = self.require_header_field("author date", start_offset)?;
        let name_token = self.require_header_field("author name", start_offset)?;
        let email_token = self.require_header_field("author email", start_offset)?;
        let subject_token = self.require_header_field("subject", start_offset)?;
        let body_token = self.require_header_field("body", start_offset)?;

        let hash = encode_lossless(&hash_token.bytes);
        if hash.is_empty() || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(ParserError::Format {
                offset: hash_token.start,
                message: format!("commit hash không hợp lệ: {:?}", preview(&hash_token.bytes)),
            });
        }

        let parents = parse_parents(&parents_token.bytes);
        let date_text = std::str::from_utf8(&date_token.bytes).map_err(|_| ParserError::Format {
            offset: date_token.start,
            message: format!("author date không phải UTF-8 tại commit {hash}"),
        })?;
        let author_date = DateTime::parse_from_rfc3339(date_text)
            .map_err(|error| ParserError::Format {
                offset: date_token.start,
                message: format!("author date không hợp lệ tại commit {hash}: {error}"),
            })?
            .with_timezone(&Utc);

        let record = CommitRecord {
            hash,
            parent_hashes: parents,
            author_date,
            author_name: encode_lossless(&name_token.bytes),
            author_email: encode_lossless(&email_token.bytes),
            subject: encode_lossless(&subject_token.bytes),
            body: encode_lossless(&body_token.bytes),
        };

        let mut changes = Vec::new();
        let end_offset = loop {
            match self.take_token()? {
                None => break self.tokens.offset(),
                Some(token) if token.bytes == COMMIT_MARKER => {
                    let boundary = token.start;
                    self.pending = Some(token);
                    break boundary;
                }
                Some(token) => changes.push(self.parse_change(token)?),
            }
        };

        Ok(Some(ParsedCommit {
            record,
            changes,
            start_offset,
            end_offset,
        }))
    }

    fn take_token(&mut self) -> Result<Option<Token>, ParserError> {
        if let Some(token) = self.pending.take() {
            return Ok(Some(token));
        }
        self.tokens.next_token()
    }

    fn require_header_field(
        &mut self,
        label: &str,
        commit_offset: u64,
    ) -> Result<Token, ParserError> {
        self.take_token()?.ok_or_else(|| ParserError::Format {
            offset: commit_offset,
            message: format!("header commit bị cắt cụt: thiếu {label}"),
        })
    }

    fn parse_change(&mut self, token: Token) -> Result<FileChangeRecord, ParserError> {
        let data = token
            .bytes
            .strip_prefix(b"\n")
            .unwrap_or(token.bytes.as_slice());

        let first_tab = find_tab(data, 0).ok_or_else(|| ParserError::Format {
            offset: token.start,
            message: format!("numstat thiếu TAB đầu: {:?}", preview(data)),
        })?;
        let second_tab = find_tab(data, first_tab + 1).ok_or_else(|| ParserError::Format {
            offset: token.start,
            message: format!("numstat thiếu TAB thứ hai: {:?}", preview(data)),
        })?;

        let added_raw = &data[..first_tab];
        let deleted_raw = &data[first_tab + 1..second_tab];
        let path_bytes = &data[second_tab + 1..];

        let (added_lines, deleted_lines) = parse_counts(added_raw, deleted_raw, token.start)?;

        let file_path = if path_bytes.is_empty() {
            let _old_path = self.take_token()?.ok_or_else(|| ParserError::Format {
                offset: token.start,
                message: "rename record thiếu đường dẫn cũ".into(),
            })?;
            let new_path = self.take_token()?.ok_or_else(|| ParserError::Format {
                offset: token.start,
                message: "rename record thiếu đường dẫn mới".into(),
            })?;
            encode_lossless(&new_path.bytes)
        } else {
            encode_lossless(path_bytes)
        };

        Ok(FileChangeRecord {
            added_lines,
            deleted_lines,
            file_path,
        })
    }
}

fn find_tab(data: &[u8], from: usize) -> Option<usize> {
    data.get(from..)?
        .iter()
        .position(|&byte| byte == b'\t')
        .map(|position| position + from)
}

fn parse_counts(
    added_raw: &[u8],
    deleted_raw: &[u8],
    offset: u64,
) -> Result<(Option<u64>, Option<u64>), ParserError> {
    match (added_raw, deleted_raw) {
        (b"-", b"-") => Ok((None, None)),
        (b"-", _) | (_, b"-") => Err(ParserError::Format {
            offset,
            message: "numstat có một trường '-' và một trường số".into(),
        }),
        _ => Ok((Some(parse_u64(added_raw, offset)?), Some(parse_u64(deleted_raw, offset)?))),
    }
}

fn parse_u64(raw: &[u8], offset: u64) -> Result<u64, ParserError> {
    let text = std::str::from_utf8(raw).map_err(|_| ParserError::Format {
        offset,
        message: format!("numstat không phải số: {:?}", preview(raw)),
    })?;
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ParserError::Format {
            offset,
            message: format!("numstat không phải số nguyên không âm: {text:?}"),
        });
    }
    text.parse::<u64>().map_err(|error| ParserError::Format {
        offset,
        message: format!("numstat vượt miền u64: {text:?} ({error})"),
    })
}

fn parse_parents(raw: &[u8]) -> Vec<String> {
    raw.split(|byte| byte.is_ascii_whitespace())
        .filter(|part| !part.is_empty())
        .map(|part| encode_lossless(part))
        .collect()
}

fn preview(bytes: &[u8]) -> String {
    const LIMIT: usize = 60;
    let mut text = String::new();
    for &byte in bytes.iter().take(LIMIT) {
        if (0x20..=0x7E).contains(&byte) {
            text.push(byte as char);
        } else {
            text.push_str(&format!("\\x{byte:02X}"));
        }
    }
    if bytes.len() > LIMIT {
        text.push('…');
    }
    text
}
