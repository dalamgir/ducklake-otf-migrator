//! `ducklake-migrate`: discover, plan, apply, validate, guard, cutover and sync.

use clap::Parser;
use dlm_cli::args::{Cli, EXIT_ERROR};
use tracing_subscriber::EnvFilter;

fn main() {
    let cli = Cli::parse();
    let default = if cli.quiet {
        "warn"
    } else {
        match cli.verbose {
            0 => "info",
            1 => "debug",
            _ => "trace",
        }
    };
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_target(false)
        .init();
    let secret = dlm_cli::run::secret_for_errors(&cli);
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: can't start the async runtime: {e}");
            std::process::exit(EXIT_ERROR);
        }
    };
    let code = match rt.block_on(dlm_cli::run::run(cli)) {
        Ok(code) => code,
        Err(e) => {
            let msg = format!("{e:#}");
            let msg = dlm_cli::config::scrub(&msg, secret.as_deref());
            eprintln!("error: {msg}");
            EXIT_ERROR
        }
    };
    std::process::exit(code);
}
