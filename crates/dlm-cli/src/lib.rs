//! `ducklake-migrate` as a library: command-line types, config, the
//! discover/plan/apply/validate pipeline and output. `main.rs` is a thin
//! wrapper so integration tests can drive the same code.

pub mod args;
pub mod config;
pub mod discover;
pub mod pipeline;
pub mod run;
