//! Neutral table model, plan types and error taxonomy.
//!
//! Plain structs with serde and no Arrow types, so the format libraries'
//! different Arrow versions never meet. Milestone 0 adds only the spec version
//! and the catalog caps; the table model itself arrives in milestone 1.

pub mod caps;
pub mod spec;
