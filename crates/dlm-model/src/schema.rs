//! Schemas: a tree of fields keyed by stable field ids.

use crate::value::Value;
use serde::{Deserialize, Serialize};

/// A field id. Iceberg field ids, Delta `delta.columnMapping.id`, Hudi
/// InternalSchema ids, or ids from the deterministic allocator for formats
/// without them. The planner copies these into DuckLake `column_id`s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FieldId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SchemaId(pub i64);

/// Where the field ids of a source schema came from. Recorded so a re-plan of
/// an id-less format reproduces the same ids.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldIdSource {
    /// Native field ids (Iceberg, Delta column mapping, Hudi `.hoodie/.schema`).
    Native,
    /// Assigned by `allocate_field_ids` from (table, path, first-seen schema).
    Allocated,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    pub id: SchemaId,
    pub fields: Vec<Field>,
    pub id_source: FieldIdSource,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Field {
    pub id: FieldId,
    /// Logical (user-visible) name.
    pub name: String,
    /// Physical column name in data files when it differs from `name`
    /// (Delta column mapping name mode). `None` means "same as name".
    pub physical_name: Option<String>,
    pub ty: DataType,
    pub nullable: bool,
    /// Iceberg v3 initial-default; value for rows in files that lack the field.
    pub initial_default: Option<Value>,
    pub write_default: Option<Value>,
    pub doc: Option<String>,
}

impl Field {
    pub fn new(id: i64, name: impl Into<String>, ty: DataType, nullable: bool) -> Self {
        Field {
            id: FieldId(id),
            name: name.into(),
            physical_name: None,
            ty,
            nullable,
            initial_default: None,
            write_default: None,
            doc: None,
        }
    }

    pub fn physical(&self) -> &str {
        self.physical_name.as_deref().unwrap_or(&self.name)
    }

    /// Direct children for nested types (struct fields, list element, map key and value).
    pub fn children(&self) -> Vec<&Field> {
        self.ty.children()
    }
}

/// Logical types common to the four formats. Anything a format has that
/// DuckLake can't store is carried as `Unsupported` and reported as a blocker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum DataType {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Decimal {
        precision: u8,
        scale: u8,
    },
    Date,
    /// Time of day, microseconds.
    Time,
    /// Timestamp without time zone.
    Timestamp {
        unit: TimeUnit,
    },
    /// Timestamp with time zone (stored UTC).
    TimestampTz {
        unit: TimeUnit,
    },
    String,
    Binary,
    FixedBinary {
        length: u32,
    },
    Uuid,
    Json,
    Variant,
    Geometry,
    Interval,
    Struct {
        fields: Vec<Field>,
    },
    List {
        element: Box<Field>,
    },
    Map {
        key: Box<Field>,
        value: Box<Field>,
    },
    Unsupported {
        name: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeUnit {
    Millis,
    Micros,
    Nanos,
}

impl DataType {
    pub fn children(&self) -> Vec<&Field> {
        match self {
            DataType::Struct { fields } => fields.iter().collect(),
            DataType::List { element } => vec![element.as_ref()],
            DataType::Map { key, value } => vec![key.as_ref(), value.as_ref()],
            _ => vec![],
        }
    }

    pub fn is_nested(&self) -> bool {
        matches!(
            self,
            DataType::Struct { .. } | DataType::List { .. } | DataType::Map { .. }
        )
    }
}

impl Schema {
    /// Every field in the tree, depth first, parents before children.
    pub fn all_fields(&self) -> Vec<&Field> {
        fn walk<'a>(f: &'a Field, out: &mut Vec<&'a Field>) {
            out.push(f);
            for c in f.children() {
                walk(c, out);
            }
        }
        let mut out = Vec::new();
        for f in &self.fields {
            walk(f, &mut out);
        }
        out
    }

    pub fn field(&self, id: FieldId) -> Option<&Field> {
        self.all_fields().into_iter().find(|f| f.id == id)
    }

    pub fn max_field_id(&self) -> Option<FieldId> {
        self.all_fields().iter().map(|f| f.id).max()
    }

    /// Top-level field by logical name.
    pub fn top_level(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|f| f.name == name)
    }
}

/// Deterministic field-id allocation for formats without native ids (Hive,
/// Hudi without `.hoodie/.schema`, Delta without column mapping).
///
/// `known` maps a dotted field path (`a.b.element`) to the id it was given the
/// first time it was seen (loaded from the ledger on a re-plan); new paths get
/// `max(known) + 1, ...` in depth-first order. Run it over schemas oldest first.
pub fn allocate_field_ids(fields: &mut [Field], known: &mut std::collections::BTreeMap<String, FieldId>) {
    fn next_id(known: &std::collections::BTreeMap<String, FieldId>) -> FieldId {
        FieldId(known.values().map(|f| f.0).max().unwrap_or(0) + 1)
    }
    fn walk(prefix: &str, f: &mut Field, known: &mut std::collections::BTreeMap<String, FieldId>) {
        let path = if prefix.is_empty() {
            f.name.clone()
        } else {
            format!("{prefix}.{}", f.name)
        };
        let id = match known.get(&path) {
            Some(id) => *id,
            None => {
                let id = next_id(known);
                known.insert(path.clone(), id);
                id
            }
        };
        f.id = id;
        match &mut f.ty {
            DataType::Struct { fields } => {
                for c in fields {
                    walk(&path, c, known);
                }
            }
            DataType::List { element } => walk(&path, element, known),
            DataType::Map { key, value } => {
                walk(&path, key, known);
                walk(&path, value, known);
            }
            _ => {}
        }
    }
    for f in fields {
        walk("", f, known);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn allocation_is_stable_across_schema_versions() {
        let mut known = BTreeMap::new();
        let mut v1 = vec![
            Field::new(0, "a", DataType::Int64, true),
            Field::new(
                0,
                "m",
                DataType::Map {
                    key: Box::new(Field::new(0, "key", DataType::String, false)),
                    value: Box::new(Field::new(0, "value", DataType::Int32, true)),
                },
                true,
            ),
        ];
        allocate_field_ids(&mut v1, &mut known);
        assert_eq!(v1[0].id, FieldId(1));
        assert_eq!(v1[1].id, FieldId(2));
        // v2 adds a column before the old ones; old ids must not move.
        let mut v2 = vec![
            Field::new(0, "z", DataType::Boolean, true),
            Field::new(0, "a", DataType::Int64, true),
        ];
        allocate_field_ids(&mut v2, &mut known);
        assert_eq!(v2[0].id, FieldId(5));
        assert_eq!(v2[1].id, FieldId(1));
    }
}
