//! Đọc token NUL-terminated theo luồng trên raw file, giữ offset tuyệt đối.

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};

use crate::error::ParserError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    pub bytes: Vec<u8>,
    /// Offset byte đầu tiên của token trong raw file.
    pub start: u64,
    /// Offset ngay sau NUL kết thúc token.
    pub end: u64,
}

pub struct TokenReader<R: Read> {
    inner: BufReader<R>,
    offset: u64,
    path: PathBuf,
}

impl<R: Read> TokenReader<R> {
    pub fn new(reader: R, start_offset: u64, buffer_bytes: usize, path: impl AsRef<Path>) -> Self {
        Self {
            inner: BufReader::with_capacity(buffer_bytes.max(1), reader),
            offset: start_offset,
            path: path.as_ref().to_path_buf(),
        }
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Trả token kế tiếp; `None` nếu đã ở EOF đúng ranh giới token.
    pub fn next_token(&mut self) -> Result<Option<Token>, ParserError> {
        let start = self.offset;
        let mut bytes = Vec::new();

        loop {
            let (chunk_len, found_nul) = {
                let buffer = self
                    .inner
                    .fill_buf()
                    .map_err(|error| ParserError::io(&self.path, error))?;

                if buffer.is_empty() {
                    if bytes.is_empty() && self.offset == start {
                        return Ok(None);
                    }
                    return Err(ParserError::Format {
                        offset: start,
                        message: "token không kết thúc bằng NUL (raw bị cắt cụt)".into(),
                    });
                }

                match buffer.iter().position(|&byte| byte == 0) {
                    Some(position) => {
                        bytes.extend_from_slice(&buffer[..position]);
                        (position + 1, true)
                    }
                    None => {
                        bytes.extend_from_slice(buffer);
                        (buffer.len(), false)
                    }
                }
            };

            self.inner.consume(chunk_len);
            self.offset += chunk_len as u64;

            if found_nul {
                return Ok(Some(Token {
                    bytes,
                    start,
                    end: self.offset,
                }));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(data: &[u8]) -> Vec<Token> {
        let mut reader = TokenReader::new(data, 0, 4, "memory");
        let mut out = Vec::new();
        while let Some(token) = reader.next_token().unwrap() {
            out.push(token);
        }
        out
    }

    #[test]
    fn splits_on_nul_across_buffer_boundaries() {
        let parsed = tokens(b"abc\0defg\0h\0");
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].bytes, b"abc");
        assert_eq!(parsed[0].start, 0);
        assert_eq!(parsed[0].end, 4);
        assert_eq!(parsed[1].bytes, b"defg");
        assert_eq!(parsed[1].start, 4);
        assert_eq!(parsed[2].bytes, b"h");
        assert_eq!(parsed[2].end, 11);
    }

    #[test]
    fn keeps_empty_tokens() {
        let parsed = tokens(b"a\0\0b\0");
        assert_eq!(parsed[1].bytes, b"");
        assert_eq!(parsed[1].start, 2);
    }

    #[test]
    fn rejects_truncated_token() {
        let mut reader = TokenReader::new(&b"abc"[..], 0, 4, "memory");
        let error = reader.next_token().unwrap_err();
        assert!(matches!(error, ParserError::Format { offset: 0, .. }));
    }

    #[test]
    fn offset_continues_from_start_offset() {
        let mut reader = TokenReader::new(&b"abc\0"[..], 100, 4, "memory");
        let token = reader.next_token().unwrap().unwrap();
        assert_eq!(token.start, 100);
        assert_eq!(token.end, 104);
        assert!(reader.next_token().unwrap().is_none());
    }
}
