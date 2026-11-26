mod common;

use std::path::{Path, PathBuf};

use arrow::array::{Array, AsArray, StringArray};
use arrow::datatypes::{DataType, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::metadata::ParquetMetaData;

use churn_parser::runner;

fn fixture() -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    common::build_history_repo(&repo);
    let raw = common::extract_raw(&repo, &temp.path().join("raw/fixture_repo/history.raw"));
    runner::run(common::run_options(temp.path(), raw)).unwrap();
    let output = temp.path().join("parquet");
    (temp, output)
}

fn read_file(path: &Path) -> (arrow::datatypes::SchemaRef, Vec<RecordBatch>, ParquetMetaData) {
    let file = std::fs::File::open(path).unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let schema = builder.schema().clone();
    let metadata = builder.metadata().as_ref().clone();
    let reader = builder.build().unwrap();
    let batches = reader.map(|batch| batch.unwrap()).collect();
    (schema, batches, metadata)
}

fn dataset_files(output: &Path, dataset: &str) -> Vec<PathBuf> {
    common::files_under(output, ".parquet")
        .into_iter()
        .filter(|path| {
            path.parent()
                .and_then(|parent| parent.file_name())
                .map(|name| name == dataset)
                .unwrap_or(false)
        })
        .collect()
}

#[test]
fn commits_schema_nullability_and_metadata() {
    let (_temp, output) = fixture();
    let files = dataset_files(&output, "commits");
    assert_eq!(files.len(), 2);

    let (schema, batches, metadata) = read_file(&files[0]);

    for field in schema.fields() {
        assert!(
            !field.is_nullable(),
            "cột {} phải non-null",
            field.name()
        );
    }
    assert_eq!(
        schema.field_with_name("author_date").unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert!(matches!(
        schema.field_with_name("parent_hashes").unwrap().data_type(),
        DataType::List(_)
    ));

    let key_values = metadata
        .file_metadata()
        .key_value_metadata()
        .expect("phải có metadata");
    let schema_version = key_values
        .iter()
        .find(|kv| kv.key == "churn.schema_version")
        .and_then(|kv| kv.value.as_deref());
    let parser_version = key_values
        .iter()
        .find(|kv| kv.key == "churn.parser_version")
        .and_then(|kv| kv.value.as_deref());
    assert_eq!(schema_version, Some("1"));
    assert_eq!(parser_version, Some(env!("CARGO_PKG_VERSION")));

    for column in metadata.row_groups()[0].columns() {
        assert!(matches!(column.compression(), Compression::ZSTD(_)));
    }

    let repo_column = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    for row in 0..repo_column.len() {
        assert_eq!(repo_column.value(row), common::FIXTURE_REPO_ID);
    }
}

#[test]
fn commits_rows_match_fixture() {
    let (_temp, output) = fixture();
    let mut total = 0usize;
    let mut subjects = Vec::new();
    for file in dataset_files(&output, "commits") {
        let (_, batches, _) = read_file(&file);
        for batch in batches {
            total += batch.num_rows();
            let subject = batch.column(6).as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..subject.len() {
                subjects.push(subject.value(row).to_string());
            }
        }
    }

    assert_eq!(total, 6);
    assert!(subjects.contains(&"root commit".to_string()));
    assert!(subjects.contains(&"empty commit".to_string()));
}

#[test]
fn file_changes_null_semantics_and_uncomputed_columns() {
    let (_temp, output) = fixture();
    let mut total = 0usize;
    let mut binary_rows = 0usize;
    let mut normal_rows = 0usize;

    for file in dataset_files(&output, "file_changes") {
        let (schema, batches, _) = read_file(&file);
        assert!(schema.field_with_name("added_lines").unwrap().is_nullable());
        assert!(schema.field_with_name("deleted_lines").unwrap().is_nullable());
        assert!(schema.field_with_name("loc_after").unwrap().is_nullable());
        assert!(schema.field_with_name("is_bugfix").unwrap().is_nullable());
        assert!(schema.field_with_name("churn_type").unwrap().is_nullable());
        assert!(!schema.field_with_name("schema_version").unwrap().is_nullable());

        for batch in batches {
            total += batch.num_rows();
            let changes = batch.column(5).as_any().downcast_ref::<StringArray>().unwrap();

            for row in 0..changes.len() {
                let path = changes.value(row);
                let added_null = batch.column(6).is_null(row);
                let deleted_null = batch.column(7).is_null(row);

                if path == "img/logo.png" {
                    assert!(added_null && deleted_null, "binary phải NULL/null");
                    binary_rows += 1;
                } else {
                    assert!(!added_null && !deleted_null, "file thường phải có số dòng");
                    normal_rows += 1;
                }

                assert!(batch.column(8).is_null(row), "loc_after phải NULL");
                assert!(batch.column(9).is_null(row), "is_bugfix phải NULL");
                assert!(batch.column(10).is_null(row), "churn_type phải NULL");
                assert!(!batch.column(11).is_null(row), "schema_version phải có");
                assert!(!batch.column(12).is_null(row), "updated_at phải có");
            }
        }
    }

    // `--no-renames`: rename thành 2 file change (xóa src/a.py + thêm src/b.py).
    assert_eq!(total, 6);
    assert_eq!(binary_rows, 1);
    assert_eq!(normal_rows, 5);
}

#[test]
fn commits_parent_hash_list_roundtrips() {
    let (_temp, output) = fixture();
    let mut files = dataset_files(&output, "commits");
    files.sort();

    let mut list_lengths = Vec::new();
    for file in files {
        let (_, batches, _) = read_file(&file);
        for batch in batches {
            let parents = batch.column(2).as_list::<i32>();
            for row in 0..parents.len() {
                list_lengths.push(parents.value(row).len());
            }
        }
    }

    assert_eq!(list_lengths.len(), 6);
    assert_eq!(list_lengths.iter().filter(|&&len| len == 0).count(), 1);
    assert_eq!(list_lengths.iter().filter(|&&len| len == 1).count(), 5);
}

#[test]
fn file_changes_author_date_is_utc_micros() {
    let (_temp, output) = fixture();
    let file = dataset_files(&output, "file_changes").remove(0);
    let (schema, _, _) = read_file(&file);
    assert_eq!(
        schema.field_with_name("author_date").unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(
        schema.field_with_name("updated_at").unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
    );
}
