//! `ducklake-migrate`: discover, plan, apply, validate, guard, cutover and sync.
//!
//! Milestone 0 only wires up the command surface. Each subcommand reports which
//! milestone implements it.

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "ducklake-migrate",
    version,
    about = "Migrate Hive, Hudi, Delta and Iceberg tables to DuckLake"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List source tables and classify their formats.
    Discover,
    /// Build a migration plan and check it against the catalog caps.
    Plan,
    /// Apply a plan to a DuckLake catalog.
    Apply,
    /// Check migrated tables against an independent reader.
    Validate,
    /// Check that neither system's GC can delete files the other still uses.
    Guard,
    /// Mark validated tables as owned by DuckLake.
    Cutover,
    /// Incrementally sync source commits made since the last run.
    Sync,
    /// Print the catalog caps the planner enforces.
    Caps,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let milestone = match cli.command {
        Command::Caps => {
            let caps = dlm_model::caps::CatalogCaps::default();
            println!("{}", caps.describe());
            return Ok(());
        }
        Command::Discover | Command::Plan | Command::Apply | Command::Validate => "M1",
        Command::Guard | Command::Cutover | Command::Sync => "M5",
    };
    anyhow::bail!("not implemented yet: this command lands in milestone {milestone}")
}
