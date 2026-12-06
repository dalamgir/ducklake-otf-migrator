//! Neutral table model, plan types and error taxonomy.
//!
//! Plain structs with serde and no Arrow types, so the format libraries'
//! different Arrow versions never meet. Readers produce a [`table::SourceTable`];
//! the planner turns source tables into a [`plan::MigrationPlan`]; the catalog
//! writer applies plans. Nothing in this crate does I/O.
//!
//! The shapes follow the design doc's "Neutral table model" section. The rules
//! that matter:
//!
//! * Field ids are the identity everywhere ([`schema::FieldId`]).
//! * Column binding is per file ([`table::ColumnBinding`]), not per table.
//! * Partition values are typed and come from metadata, never from a path.
//! * Deletes are first-class ([`table::DeleteChange`]), never inferred from
//!   add/remove pairs.
//! * Blockers are data, not errors ([`table::Blocker`]).

pub mod caps;
pub mod error;
pub mod footer;
pub mod ids;
pub mod plan;
pub mod reader;
pub mod schema;
pub mod spec;
pub mod table;
pub mod value;

pub use error::{DlmError, Result};
