//! DuckLake catalog spec versions the writer can target.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// A writable DuckLake spec version. 1.1 is the default target; 1.0 is kept
/// for readers that have not caught up (decided 2026-12-06).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
pub enum SpecVersion {
    #[serde(rename = "1.0")]
    V1_0,
    #[default]
    #[serde(rename = "1.1")]
    V1_1,
}

impl SpecVersion {
    pub fn as_str(self) -> &'static str {
        match self {
            SpecVersion::V1_0 => "1.0",
            SpecVersion::V1_1 => "1.1",
        }
    }
}

impl fmt::Display for SpecVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SpecVersion {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "1.0" => Ok(SpecVersion::V1_0),
            "1.1" => Ok(SpecVersion::V1_1),
            other => Err(format!(
                "unsupported DuckLake spec version '{other}' (expected 1.0 or 1.1)"
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        for v in [SpecVersion::V1_0, SpecVersion::V1_1] {
            assert_eq!(v.as_str().parse::<SpecVersion>().unwrap(), v);
        }
        assert!("2.0-dev1".parse::<SpecVersion>().is_err());
        assert_eq!(SpecVersion::default(), SpecVersion::V1_1);
    }
}
