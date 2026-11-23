//! CLI `churn-parser`: parse raw Git log và ghi Parquet.

use std::path::PathBuf;

use clap::Parser;
use tracing_subscriber::EnvFilter;

use churn_parser::config::{self, Compression, ParserConfig};
use churn_parser::error::ParserError;
use churn_parser::paths::{repo_id_for, validate_repo_id};
use churn_parser::runner::{self, RunOptions};

/// Parse raw `git log --numstat -z` thành dataset Parquet.
#[derive(Debug, Parser)]
#[command(name = "churn-parser", version, about)]
struct Cli {
    /// File cấu hình dùng chung `config/repos.yaml`.
    #[arg(long, default_value = "config/repos.yaml")]
    config: PathBuf,

    /// Chỉ chạy repository có tên này (lặp lại được).
    #[arg(long = "repo", value_name = "NAME")]
    repos: Vec<String>,

    /// Chế độ một file: raw log cụ thể.
    #[arg(long)]
    raw: Option<PathBuf>,

    /// Chế độ một file: repo_id cho raw ở `--raw`.
    #[arg(long = "repo-id")]
    repo_id: Option<String>,

    /// Ghi đè `parser.output_root`.
    #[arg(long = "output-root")]
    output_root: Option<PathBuf>,

    /// Ghi đè `parser.checkpoint_root`.
    #[arg(long = "checkpoint-root")]
    checkpoint_root: Option<PathBuf>,

    /// Bật resume (mặc định lấy từ cấu hình).
    #[arg(long, conflicts_with = "no_resume")]
    resume: bool,

    /// Tắt resume.
    #[arg(long = "no-resume", conflicts_with = "resume")]
    no_resume: bool,

    /// Ghi đè `parser.compression` (zstd|snappy|uncompressed).
    #[arg(long)]
    compression: Option<String>,

    /// Ghi đè `parser.compression_level`.
    #[arg(long = "compression-level")]
    compression_level: Option<i32>,
}

fn main() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();

    std::process::exit(run_cli(Cli::parse()));
}

fn run_cli(cli: Cli) -> i32 {
    let loaded = match config::load(&cli.config) {
        Ok(loaded) => loaded,
        Err(error) => {
            eprintln!("LỖI CẤU HÌNH: {error}");
            return error.exit_code();
        }
    };

    let mut parser_config = loaded.parser;
    if let Err(error) = apply_overrides(&mut parser_config, &cli) {
        eprintln!("LỖI CẤU HÌNH: {error}");
        return error.exit_code();
    }

    let mut exit_code = 0;
    let mut runs: Vec<(String, Result<runner::RunSummary, ParserError>)> = Vec::new();

    match (&cli.raw, &cli.repo_id) {
        (Some(raw), Some(repo_id)) => {
            if let Err(error) = validate_repo_id(repo_id) {
                eprintln!("LỖI CLI: {error}");
                return 2;
            }
            match runner::run(RunOptions {
                parser: parser_config.clone(),
                raw_path: raw.clone(),
                repo_id: repo_id.clone(),
                output_root: parser_config.output_root.clone(),
                checkpoint_root: parser_config.checkpoint_root.clone(),
                resume_enabled: parser_config.resume_enabled,
                stop_after_commits: None,
            }) {
                Ok(summary) => runs.push((repo_id.clone(), Ok(summary))),
                Err(error) => {
                    eprintln!("LỖI [{repo_id}]: {error}");
                    runs.push((repo_id.clone(), Err(error)));
                }
            }
        }
        (Some(_), None) => {
            eprintln!("LỖI CLI: --raw cần đi kèm --repo-id");
            return 2;
        }
        (None, Some(_)) => {
            eprintln!("LỖI CLI: --repo-id chỉ dùng cùng --raw");
            return 2;
        }
        (None, None) => {
            let selected = match select_repositories(
                &loaded.repositories,
                &cli.repos,
                &parser_config.raw_root,
            ) {
                Ok(selected) => selected,
                Err(error) => {
                    eprintln!("LỖI CẤU HÌNH: {error}");
                    return error.exit_code();
                }
            };

            if selected.is_empty() {
                println!("Không có repository nào cần parse.");
                return 0;
            }

            for (repo_id, raw_path) in selected {
                let options = RunOptions {
                    parser: parser_config.clone(),
                    raw_path: raw_path.clone(),
                    repo_id: repo_id.clone(),
                    output_root: parser_config.output_root.clone(),
                    checkpoint_root: parser_config.checkpoint_root.clone(),
                    resume_enabled: parser_config.resume_enabled,
                    stop_after_commits: None,
                };
                match runner::run(options) {
                    Ok(summary) => runs.push((repo_id, Ok(summary))),
                    Err(error) => {
                        eprintln!("LỖI [{repo_id}] {}: {error}", raw_path.display());
                        runs.push((repo_id, Err(error)));
                    }
                }
            }
        }
    }

    println!("\n===== TỔNG KẾT =====");
    for (repo_id, result) in &runs {
        match result {
            Ok(summary) => {
                println!(
                    "  [{repo_id}] commits={} file_changes(this run)={} fragments={} saves={} finished={} from_offset={}",
                    summary.commits_completed,
                    summary.file_changes_written,
                    summary.fragments_written,
                    summary.checkpoint_saves,
                    summary.finished,
                    summary.resumed_from_offset
                );
            }
            Err(error) => {
                exit_code = exit_code.max(error.exit_code());
                println!("  [{repo_id}] lỗi: {error}");
            }
        }
    }

    exit_code
}

fn apply_overrides(config: &mut ParserConfig, cli: &Cli) -> Result<(), ParserError> {
    if let Some(output_root) = &cli.output_root {
        config.output_root = output_root.clone();
    }
    if let Some(checkpoint_root) = &cli.checkpoint_root {
        config.checkpoint_root = checkpoint_root.clone();
    }
    if let Some(value) = &cli.compression {
        config.compression = match value.trim().to_ascii_lowercase().as_str() {
            "zstd" => Compression::Zstd,
            "snappy" => Compression::Snappy,
            "uncompressed" | "none" => Compression::Uncompressed,
            other => {
                return Err(ParserError::Config(format!(
                    "--compression phải là zstd|snappy|uncompressed, nhận {other:?}"
                )))
            }
        };
    }
    if let Some(level) = cli.compression_level {
        config.compression_level = level;
    }
    if config.compression == Compression::Zstd && !(1..=22).contains(&config.compression_level) {
        return Err(ParserError::Config(
            "compression_level cho zstd phải trong khoảng 1..=22".into(),
        ));
    }
    if cli.resume {
        config.resume_enabled = true;
    }
    if cli.no_resume {
        config.resume_enabled = false;
    }
    Ok(())
}

fn select_repositories(
    repositories: &[config::RepoEntry],
    wanted: &[String],
    raw_root: &std::path::Path,
) -> Result<Vec<(String, PathBuf)>, ParserError> {
    if !wanted.is_empty() {
        let known: Vec<&str> = repositories
            .iter()
            .map(|repository| repository.name.as_str())
            .collect();
        let unknown: Vec<&str> = wanted
            .iter()
            .map(String::as_str)
            .filter(|name| !known.contains(name))
            .collect();
        if !unknown.is_empty() {
            return Err(ParserError::Config(format!(
                "không có repository trong config: {}",
                unknown.join(", ")
            )));
        }
    }

    Ok(repositories
        .iter()
        .filter(|repository| repository.enabled)
        .filter(|repository| {
            wanted.is_empty() || wanted.iter().any(|name| name == &repository.name)
        })
        .map(|repository| {
            let repo_id = repo_id_for(&repository.name, &repository.clone_url);
            let raw = raw_root.join(&repo_id).join("history.raw");
            (repo_id, raw)
        })
        .collect())
}
