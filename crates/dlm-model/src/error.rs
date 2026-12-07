//! Error taxonomy shared by every crate.
//!
//! Errors stop work; things a table merely can't do metadata-only are
//! [`crate::table::Blocker`]s instead, so the planner can route around them.

use thiserror::Error;

pub type Result<T, E = DlmError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum DlmError {
    /// The source uses a feature this tool refuses (unknown format version,
    /// encryption, Hudi bootstrap skeletons, ...). Not retryable.
    #[error("unsupported: {0}")]
    Unsupported(String),
    /// Source metadata is malformed or self-inconsistent.
    #[error("invalid source metadata: {0}")]
    InvalidSource(String),
    /// Object storage failure (missing object, permission, network).
    #[error("storage: {0}")]
    Storage(String),
    /// A file changed between plan and apply (size or ETag differs).
    #[error("drift: {0}")]
    Drift(String),
    /// Catalog database failure.
    #[error("catalog: {0}")]
    Catalog(String),
    /// The plan would push the catalog past a cap from `caps`.
    #[error("cap exceeded: {0}")]
    CapExceeded(String),
    /// An invariant check failed (validation tiers 1 and 2).
    #[error("invariant violated: {0}")]
    Invariant(String),
    /// Parity between DuckLake and the independent reader failed (tier 3/4).
    #[error("validation failed: {0}")]
    Validation(String),
    #[error("config: {0}")]
    Config(String),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Other(String),
}

impl DlmError {
    pub fn other(e: impl std::fmt::Display) -> Self {
        DlmError::Other(e.to_string())
    }
}

impl From<serde_json::Error> for DlmError {
    fn from(e: serde_json::Error) -> Self {
        DlmError::Other(format!("json: {e}"))
    }
}
