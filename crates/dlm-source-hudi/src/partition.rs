//! Partition paths into typed values.
//!
//! Hudi keeps partition columns inside its base files (hudi-rs refuses
//! `hoodie.datasource.write.drop.partition.columns=true`, table/validation.rs),
//! so DuckLake reads the column data from the files and the partition values
//! here only feed DuckLake's file pruning. They must therefore equal the
//! column values, which holds only for key generators that write the field's
//! `toString()` as the path segment (SIMPLE, COMPLEX, SPARK_SQL). Timestamp
//! and custom generators derive paths from values (`2023/04/01/12`); such
//! tables get no DuckLake partition spec and a `LostFeature` note.
//!
//! Segment parsing follows hudi-rs table/partition.rs `parse_segments`:
//! hive-style `k=v` segments must name the field in config order, otherwise
//! segments are positional; values are percent-decoded when
//! `hoodie.datasource.write.partitionpath.urlencode` is on, and
//! `__HIVE_DEFAULT_PARTITION__` is a null (or, for string fields, also an
//! empty string, which is why such a value disables the spec).

use dlm_model::schema::DataType;
use dlm_model::value::Value;
use std::collections::HashMap;

/// Java `PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH`.
pub const DEFAULT_PARTITION_PATH: &str = "__HIVE_DEFAULT_PARTITION__";

/// hudi-rs keygen/mod.rs `KeyGeneratorKind`, as far as partition paths go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyGenKind {
    /// Path segments are the fields' string values (SIMPLE, COMPLEX, SPARK_SQL).
    ValuePaths,
    NonPartitioned,
    /// Paths are derived from values (TIMESTAMP, CUSTOM, user classes).
    DerivedPaths,
}

/// hudi-rs keygen/mod.rs `KeyGeneratorKind::from_class`/`from_type` and
/// `key_generator_kind`'s inference: the class wins over the type, and with
/// neither a `field:type` partition spec means the custom generator.
pub fn keygen_kind(props: &HashMap<String, String>, partition_fields: &[String]) -> (KeyGenKind, String) {
    let declared = |k: &str| props.get(k).map(|v| v.trim()).filter(|v| !v.is_empty());
    if let Some(class) = declared("hoodie.table.keygenerator.class") {
        let kind = match class {
            "org.apache.hudi.keygen.SimpleKeyGenerator"
            | "org.apache.hudi.keygen.SimpleAvroKeyGenerator"
            | "org.apache.hudi.keygen.ComplexKeyGenerator"
            | "org.apache.hudi.keygen.ComplexAvroKeyGenerator"
            | "org.apache.spark.sql.hudi.command.SqlKeyGenerator" => KeyGenKind::ValuePaths,
            "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
            | "org.apache.hudi.keygen.NonpartitionedAvroKeyGenerator" => KeyGenKind::NonPartitioned,
            _ => KeyGenKind::DerivedPaths,
        };
        return (kind, class.to_string());
    }
    if let Some(t) = declared("hoodie.table.keygenerator.type") {
        let kind = match t.to_ascii_uppercase().as_str() {
            "SIMPLE" | "SIMPLE_AVRO" | "COMPLEX" | "COMPLEX_AVRO" | "SPARK_SQL" => KeyGenKind::ValuePaths,
            "NON_PARTITION" | "NON_PARTITION_AVRO" => KeyGenKind::NonPartitioned,
            _ => KeyGenKind::DerivedPaths,
        };
        return (kind, t.to_string());
    }
    if partition_fields.is_empty() {
        (KeyGenKind::NonPartitioned, "inferred NON_PARTITION".into())
    } else if partition_fields.iter().any(|f| f.contains(':')) {
        (KeyGenKind::DerivedPaths, "inferred CUSTOM".into())
    } else {
        (KeyGenKind::ValuePaths, "inferred SIMPLE/COMPLEX".into())
    }
}

/// Whether a column type can take its partition value from a `toString()`
/// path segment exactly. Timestamps, decimals and floats are written in
/// generator- and version-dependent renderings, so they are not trusted.
pub fn path_typed(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::String
            | DataType::Date
    )
}

/// Raw segment strings for each partition field, in config order.
/// `Err` describes a path that doesn't fit the layout.
pub fn split_segments(
    partition_path: &str,
    fields: &[String],
    hive_style: bool,
    url_encoded: bool,
) -> Result<Vec<Option<String>>, String> {
    let parts: Vec<&str> = if partition_path.is_empty() {
        vec![]
    } else {
        partition_path.split('/').collect()
    };
    if parts.len() != fields.len() {
        return Err(format!(
            "partition path '{partition_path}' has {} segment(s) but the table has {} partition field(s)",
            parts.len(),
            fields.len()
        ));
    }
    let mut out = vec![];
    for (field, part) in fields.iter().zip(parts) {
        let raw = if hive_style {
            match part.split_once('=') {
                Some((k, v)) if k == field => v,
                _ => {
                    return Err(format!(
                        "partition path '{partition_path}' segment '{part}' is not '{field}=<value>'"
                    ));
                }
            }
        } else {
            part
        };
        if raw == DEFAULT_PARTITION_PATH {
            out.push(None);
            continue;
        }
        out.push(Some(if url_encoded {
            percent_decode(raw)
        } else {
            raw.to_string()
        }));
    }
    Ok(out)
}

/// Type one segment value. `None` (the default partition) is a null.
pub fn typed_value(raw: Option<&str>, ty: &DataType) -> Result<Value, String> {
    let Some(s) = raw else { return Ok(Value::Null) };
    let err = || format!("partition value '{s}' is not a valid {ty:?}");
    Ok(match ty {
        DataType::Boolean => match s.to_ascii_lowercase().as_str() {
            "true" => Value::Boolean(true),
            "false" => Value::Boolean(false),
            _ => return Err(err()),
        },
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Value::Int(s.parse().map_err(|_| err())?)
        }
        DataType::String => Value::String(s.to_string()),
        DataType::Date => {
            let d = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").map_err(|_| err())?;
            let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch");
            Value::Date((d - epoch).num_days() as i32)
        }
        _ => return Err(err()),
    })
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let hex = |c: u8| (c as char).to_digit(16);
            if let (Some(h), Some(l)) = (hex(b[i + 1]), hex(b[i + 2])) {
                out.push((h * 16 + l) as u8);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| s.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn segments() {
        let fields = f(&["byteField", "shortField"]);
        assert_eq!(
            split_segments("byteField=10/shortField=300", &fields, true, false).unwrap(),
            vec![Some("10".into()), Some("300".into())]
        );
        assert!(split_segments("10/300", &fields, true, false).is_err());
        assert_eq!(
            split_segments("10/__HIVE_DEFAULT_PARTITION__", &fields, false, false).unwrap(),
            vec![Some("10".into()), None]
        );
        assert_eq!(
            split_segments("a%2Fb/x", &fields, false, true).unwrap(),
            vec![Some("a/b".into()), Some("x".into())]
        );
        assert!(split_segments("2023/04/01", &fields, false, false).is_err());
        assert_eq!(
            split_segments("", &[], false, false).unwrap(),
            Vec::<Option<String>>::new()
        );
    }

    #[test]
    fn typing() {
        assert_eq!(typed_value(Some("10"), &DataType::Int32).unwrap(), Value::Int(10));
        assert_eq!(
            typed_value(Some("1970-01-02"), &DataType::Date).unwrap(),
            Value::Date(1)
        );
        assert_eq!(typed_value(None, &DataType::Int32).unwrap(), Value::Null);
        assert!(typed_value(Some("x"), &DataType::Int64).is_err());
    }

    #[test]
    fn keygens() {
        let mut p = HashMap::new();
        p.insert("hoodie.table.keygenerator.type".to_string(), "COMPLEX".to_string());
        assert_eq!(keygen_kind(&p, &f(&["a"])).0, KeyGenKind::ValuePaths);
        p.insert(
            "hoodie.table.keygenerator.class".to_string(),
            "org.apache.hudi.keygen.TimestampBasedKeyGenerator".to_string(),
        );
        assert_eq!(keygen_kind(&p, &f(&["a"])).0, KeyGenKind::DerivedPaths);
        assert_eq!(
            keygen_kind(&HashMap::new(), &f(&["a:SIMPLE"])).0,
            KeyGenKind::DerivedPaths
        );
        assert_eq!(keygen_kind(&HashMap::new(), &[]).0, KeyGenKind::NonPartitioned);
    }
}
