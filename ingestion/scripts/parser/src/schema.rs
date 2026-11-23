//! Arrow schema cho hai dataset Parquet.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

pub const COMMITS_DATASET: &str = "commits";
pub const FILE_CHANGES_DATASET: &str = "file_changes";

pub const META_SCHEMA_VERSION: &str = "churn.schema_version";
pub const META_PARSER_VERSION: &str = "churn.parser_version";

fn utf8(name: &str, nullable: bool) -> Field {
    Field::new(name, DataType::Utf8, nullable)
}

fn utc_timestamp(name: &str, unit: TimeUnit) -> Field {
    Field::new(
        name,
        DataType::Timestamp(unit, Some(Arc::from("UTC"))),
        false,
    )
}

pub fn commits_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        utf8("repo", false),
        utf8("commit_hash", false),
        Field::new(
            "parent_hashes",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            false,
        ),
        utc_timestamp("author_date", TimeUnit::Microsecond),
        utf8("author_name", false),
        utf8("author_email", false),
        utf8("subject", false),
        utf8("body", false),
    ]))
}

pub fn file_changes_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        utf8("repo", false),
        utf8("commit_hash", false),
        utc_timestamp("author_date", TimeUnit::Microsecond),
        utf8("author_name", false),
        utf8("author_email", false),
        utf8("file_path", false),
        Field::new("added_lines", DataType::UInt64, true),
        Field::new("deleted_lines", DataType::UInt64, true),
        Field::new("loc_after", DataType::UInt64, true),
        Field::new("is_bugfix", DataType::Boolean, true),
        utf8("churn_type", true),
        Field::new("schema_version", DataType::UInt16, false),
        utc_timestamp("updated_at", TimeUnit::Millisecond),
    ]))
}

pub fn dataset_schema(dataset: &str) -> Arc<Schema> {
    match dataset {
        COMMITS_DATASET => commits_schema(),
        FILE_CHANGES_DATASET => file_changes_schema(),
        other => unreachable!("dataset không hợp lệ: {other}"),
    }
}
