//! Command-line surface (clap). Every catalog/table option can also come from
//! the TOML config file (`--config`) or the environment; flags win over the
//! environment, which wins over the file.

use clap::{Args, Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

/// Exit codes, documented in `--help`.
pub const EXIT_OK: i32 = 0;
pub const EXIT_ERROR: i32 = 1;
pub const EXIT_VALIDATION_FAILED: i32 = 2;
pub const EXIT_REFUSED: i32 = 3;

#[derive(Parser, Debug)]
#[command(
    name = "ducklake-migrate",
    version,
    about = "Migrate Hive, Hudi, Delta and Iceberg tables to DuckLake",
    after_help = "Exit codes: 0 success; 1 error; 2 validation failed; 3 some tables were refused or \
                  blocked (the others were processed)."
)]
pub struct Cli {
    /// TOML config file (catalog, data_path, tables, caps, storage options, ...).
    #[arg(long, short = 'c', global = true, env = "DLM_CONFIG")]
    pub config: Option<PathBuf>,
    /// Print machine-readable JSON on stdout instead of the human summary.
    #[arg(long, global = true)]
    pub json: bool,
    /// More logging (-v debug, -vv trace). `RUST_LOG` overrides.
    #[arg(long, short = 'v', global = true, action = clap::ArgAction::Count)]
    pub verbose: u8,
    /// Only warnings and errors in the log.
    #[arg(long, short = 'q', global = true)]
    pub quiet: bool,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// List source tables and classify their formats.
    Discover(DiscoverArgs),
    /// Build a migration plan and check it against the catalog caps.
    Plan(PlanArgs),
    /// Apply a plan to a DuckLake catalog (resumable).
    Apply(ApplyArgs),
    /// Check migrated tables against an independent reader (tiers 2 and 3).
    Validate(ValidateArgs),
    /// Plan, apply and validate in one go.
    Migrate(MigrateArgs),
    /// List source refs and what was dropped.
    Refs(RefsArgs),
    /// Show plans, runs, files and validations recorded in the ledger.
    Status(StatusArgs),
    /// Check that neither system's GC can delete files the other still uses.
    Guard,
    /// Mark validated tables as owned by DuckLake.
    Cutover,
    /// Incrementally sync source commits made since the last run.
    Sync,
    /// Print the catalog caps the planner enforces.
    Caps,
}

/// Source tables given on the command line.
#[derive(Args, Debug, Clone, Default)]
pub struct TableArgs {
    /// A source table: `<name>=<format>:<location>[,metadata=<url>][,target=<schema.table>]`.
    /// `<name>` is `namespace.table`; `<format>` is iceberg, delta, hudi, hive or auto.
    /// Repeatable; adds to the config file's `[[tables]]`.
    #[arg(long = "table", short = 't', value_name = "SPEC")]
    pub tables: Vec<String>,
    /// Only these tables (source names or DuckLake `schema.table`), from the
    /// config file and flags.
    #[arg(long = "only", value_name = "NAME")]
    pub only: Vec<String>,
}

/// Where the DuckLake catalog is.
#[derive(Args, Debug, Clone, Default)]
pub struct CatalogArgs {
    /// Catalog database: `postgres:<libpq DSN>`, `postgres://...` or `sqlite:<path>`.
    #[arg(long, env = "DLM_CATALOG", hide_env_values = true)]
    pub catalog: Option<String>,
    /// Postgres schema holding the `ducklake_*` tables (DuckLake METADATA_SCHEMA).
    #[arg(long, env = "DLM_METADATA_SCHEMA")]
    pub metadata_schema: Option<String>,
    /// Postgres schema of the migration ledger (default `dlm`, or
    /// `<metadata_schema>_dlm` when a metadata schema is set).
    #[arg(long, env = "DLM_LEDGER_SCHEMA")]
    pub ledger_schema: Option<String>,
    /// DuckLake DATA_PATH (needed when the catalog is created; re-emitted
    /// delete files go under it).
    #[arg(long, env = "DLM_DATA_PATH")]
    pub data_path: Option<String>,
    /// DuckLake spec to target: 1.1 (default) or 1.0.
    #[arg(long, env = "DLM_SPEC")]
    pub spec: Option<String>,
}

#[derive(Args, Debug, Clone, Default)]
pub struct DiscoverArgs {
    #[command(flatten)]
    pub tables: TableArgs,
}

#[derive(Args, Debug, Clone, Default)]
pub struct PlanOpts {
    /// History policy: latest (default). since:/last:/full/squash: arrive in milestone 3.
    #[arg(long, env = "DLM_HISTORY")]
    pub history: Option<String>,
    /// DuckLake schema for tables without an explicit target (default `main`).
    #[arg(long, env = "DLM_TARGET_SCHEMA")]
    pub target_schema: Option<String>,
    /// Rename a table: `<source name>=<schema.table>` (or `=<table>`). Repeatable.
    #[arg(long = "rename", value_name = "SRC=DST")]
    pub renames: Vec<String>,
    /// Skip the HEAD of every data file during load (no ETags in the plan).
    #[arg(long)]
    pub no_check_files: bool,
    /// Footer reads in flight.
    #[arg(long, default_value_t = 64)]
    pub footer_concurrency: usize,
    /// Top-level columns whose min/max stats are not kept. Repeatable.
    #[arg(long = "skip-stats-column", value_name = "COLUMN")]
    pub skip_stats_columns: Vec<String>,
    /// DuckLake expire_older_than set on apply (the rollback window).
    #[arg(long)]
    pub rollback_window: Option<String>,
}

#[derive(Args, Debug, Clone, Default)]
pub struct PlanArgs {
    #[command(flatten)]
    pub tables: TableArgs,
    #[command(flatten)]
    pub catalog: CatalogArgs,
    #[command(flatten)]
    pub opts: PlanOpts,
    /// Write the plan JSON here.
    #[arg(long, short = 'o')]
    pub out: Option<PathBuf>,
}

#[derive(Args, Debug, Clone, Default)]
pub struct ApplyOpts {
    /// DuckDB CLI with the DuckLake extension, used to create an empty catalog.
    #[arg(long, env = "DLM_DUCKDB_BIN")]
    pub duckdb_bin: Option<PathBuf>,
    /// Create an empty catalog with the extension's DDL copied verbatim
    /// (tests, machines without DuckDB). Without it and without a DuckDB
    /// binary, apply refuses to create a catalog.
    #[arg(long)]
    pub bootstrap_ddl: bool,
    /// Apply even if tier 1 failed for the plan.
    #[arg(long)]
    pub force: bool,
}

#[derive(Args, Debug, Clone, Default)]
pub struct ApplyArgs {
    /// Plan JSON file, or a plan id stored in the ledger.
    #[arg(long, short = 'p')]
    pub plan: String,
    #[command(flatten)]
    pub catalog: CatalogArgs,
    #[command(flatten)]
    pub opts: ApplyOpts,
}

/// Which independent reader tier 3 compares against.
#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReaderChoice {
    /// The DuckDB extension when it loads, else the reference reader.
    #[default]
    Auto,
    /// The DuckDB extension (iceberg_scan, delta_scan).
    Extension,
    /// The reference reader (pyiceberg, deltalake, ...).
    Reference,
    /// Both the extension and the reference reader.
    Both,
}

#[derive(Args, Debug, Clone, Default)]
pub struct ValidateOpts {
    /// Tier 3 source reader.
    #[arg(long, value_enum)]
    pub reader: Option<ReaderChoice>,
    /// DuckDB CLI with the DuckLake extension (tier 3).
    #[arg(long, env = "DLM_DUCKDB_BIN")]
    pub duckdb_bin: Option<PathBuf>,
    /// Treat name maps that miss a nullable live column as warnings
    /// (files written before the column was added).
    #[arg(long)]
    pub lenient_name_maps: bool,
    /// Skip tier 3 (catalog invariants only). The tables then do not pass.
    #[arg(long)]
    pub no_parity: bool,
    /// Write the validation report JSON here.
    #[arg(long)]
    pub report_out: Option<PathBuf>,
}

#[derive(Args, Debug, Clone, Default)]
pub struct ValidateArgs {
    /// Plan JSON file or plan id (default: the newest applied plan in the ledger).
    #[arg(long, short = 'p')]
    pub plan: Option<String>,
    #[command(flatten)]
    pub catalog: CatalogArgs,
    #[command(flatten)]
    pub opts: ValidateOpts,
    /// Only these DuckLake tables (`schema.table`).
    #[arg(long = "only", value_name = "TABLE")]
    pub only: Vec<String>,
}

#[derive(Args, Debug, Clone, Default)]
pub struct MigrateArgs {
    #[command(flatten)]
    pub tables: TableArgs,
    #[command(flatten)]
    pub catalog: CatalogArgs,
    #[command(flatten)]
    pub plan: PlanOpts,
    #[command(flatten)]
    pub apply: ApplyOpts,
    /// Tier 3 source reader.
    #[arg(long, value_enum)]
    pub reader: Option<ReaderChoice>,
    #[arg(long)]
    pub lenient_name_maps: bool,
    #[arg(long)]
    pub no_parity: bool,
    /// Write the plan JSON here.
    #[arg(long, short = 'o')]
    pub out: Option<PathBuf>,
    /// Write the validation report JSON here.
    #[arg(long)]
    pub report_out: Option<PathBuf>,
}

#[derive(Args, Debug, Clone, Default)]
pub struct RefsArgs {
    #[command(flatten)]
    pub catalog: CatalogArgs,
    /// Only this DuckLake table (`schema.table`).
    #[arg(long)]
    pub table: Option<String>,
}

#[derive(Args, Debug, Clone, Default)]
pub struct StatusArgs {
    #[command(flatten)]
    pub catalog: CatalogArgs,
}
