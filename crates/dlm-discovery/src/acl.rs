//! ACL export: grants as (principal, object, privilege) rows for rebuilding
//! access at the catalog database / IAM layer. Nothing here migrates a grant
//! (design answer 14).

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Grant {
    /// Lake Formation principal ARN / IAM identifier, Unity user or group.
    pub principal: String,
    /// `catalog`, `database`, `schema`, `table`, `columns`, `data_location`, ...
    pub object_type: String,
    /// Dotted object name (`db.table`, `catalog.schema.table`), or a location.
    pub object: String,
    /// `SELECT`, `ALTER`, `ALL`, `USE_SCHEMA`, ...
    pub privilege: String,
    /// The principal may grant this privilege onward.
    pub grantable: bool,
    /// Which API reported it (`lakeformation`, `unity`).
    pub source: String,
}

fn csv_field(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

/// CSV with a header row, sorted for stable diffs.
pub fn render_acl_csv(grants: &[Grant]) -> String {
    let mut g = grants.to_vec();
    g.sort();
    let mut out = String::from("principal,object_type,object,privilege,grantable,source\n");
    for x in g {
        out.push_str(&format!(
            "{},{},{},{},{},{}\n",
            csv_field(&x.principal),
            csv_field(&x.object_type),
            csv_field(&x.object),
            csv_field(&x.privilege),
            x.grantable,
            csv_field(&x.source)
        ));
    }
    out
}

/// A Markdown table for people.
pub fn render_acl_markdown(grants: &[Grant]) -> String {
    let mut g = grants.to_vec();
    g.sort();
    let esc = |s: &str| s.replace('|', "\\|");
    let mut out = String::from(
        "Grants are exported for review and are not migrated.\n\n\
         | principal | object type | object | privilege | grantable | source |\n\
         |---|---|---|---|---|---|\n",
    );
    for x in g {
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} |\n",
            esc(&x.principal),
            esc(&x.object_type),
            esc(&x.object),
            esc(&x.privilege),
            if x.grantable { "yes" } else { "no" },
            esc(&x.source)
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_sorted_and_escaped() {
        let g = vec![
            Grant {
                principal: "b".into(),
                object_type: "table".into(),
                object: "db.t".into(),
                privilege: "SELECT".into(),
                grantable: false,
                source: "unity".into(),
            },
            Grant {
                principal: "a,\"x\"".into(),
                object_type: "table".into(),
                object: "db.t".into(),
                privilege: "ALL".into(),
                grantable: true,
                source: "unity".into(),
            },
        ];
        let csv = render_acl_csv(&g);
        let lines: Vec<&str> = csv.lines().collect();
        assert_eq!(lines[1], "\"a,\"\"x\"\"\",table,db.t,ALL,true,unity");
        assert_eq!(lines[2], "b,table,db.t,SELECT,false,unity");
        assert!(render_acl_markdown(&g).contains("| b | table | db.t | SELECT | no | unity |"));
    }
}
