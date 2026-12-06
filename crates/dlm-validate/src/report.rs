//! Validation reports: per-table results of each tier, serialisable as JSON
//! (stored in `dlm.validation`) and rendered as a Markdown summary.
//!
//! A table passes only if every tier passes. Tier 4 (time travel) is
//! `NotApplicable` unless history was migrated; a tier that was never run
//! counts as a failure, so a report can't pass by omission.

use dlm_model::ids::TimestampMicros;
use serde::{Deserialize, Serialize};
use std::fmt::Write as _;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    /// Plan invariants, before commit.
    PlanInvariants,
    /// Catalog invariants, after commit.
    CatalogInvariants,
    /// DuckLake vs an independent reader.
    Parity,
    /// Parity at sampled historical snapshots (milestone 3).
    TimeTravel,
}

impl Tier {
    pub fn number(self) -> u8 {
        match self {
            Tier::PlanInvariants => 1,
            Tier::CatalogInvariants => 2,
            Tier::Parity => 3,
            Tier::TimeTravel => 4,
        }
    }
    pub fn title(self) -> &'static str {
        match self {
            Tier::PlanInvariants => "plan invariants",
            Tier::CatalogInvariants => "catalog invariants",
            Tier::Parity => "parity",
            Tier::TimeTravel => "time travel",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "status", content = "reason")]
pub enum TierStatus {
    Passed,
    Failed,
    /// The tier could not run (reader unavailable, catalog unreachable).
    /// Counts as not passed.
    Error(String),
    /// The tier does not apply (tier 4 without migrated history).
    NotApplicable(String),
}

/// One named check inside a tier.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Check {
    pub name: String,
    pub passed: bool,
    /// A warning is reported but never fails the tier.
    #[serde(default)]
    pub warning: bool,
    pub detail: String,
    /// Individual violations (capped at [`MAX_VIOLATIONS`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub violations: Vec<String>,
    /// Violations beyond the cap that were counted but not listed.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub omitted_violations: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// Violations listed per check; the rest are only counted.
pub const MAX_VIOLATIONS: usize = 50;

impl Check {
    pub fn pass(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Check {
            name: name.into(),
            passed: true,
            warning: false,
            detail: detail.into(),
            violations: vec![],
            omitted_violations: 0,
        }
    }

    pub fn fail(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Check {
            passed: false,
            ..Check::pass(name, detail)
        }
    }

    /// Passed if `violations` is empty, failed otherwise.
    pub fn from_violations(name: impl Into<String>, ok_detail: impl Into<String>, violations: Vec<String>) -> Self {
        if violations.is_empty() {
            return Check::pass(name, ok_detail);
        }
        let n = violations.len();
        let mut c = Check::fail(name, format!("{n} violation(s)"));
        c.set_violations(violations);
        c
    }

    /// A non-failing warning carrying `violations`; passes silently when empty.
    pub fn warn_from(name: impl Into<String>, ok_detail: impl Into<String>, violations: Vec<String>) -> Self {
        if violations.is_empty() {
            return Check::pass(name, ok_detail);
        }
        let n = violations.len();
        let mut c = Check::pass(name, format!("{n} warning(s)"));
        c.warning = true;
        c.set_violations(violations);
        c
    }

    fn set_violations(&mut self, mut v: Vec<String>) {
        if v.len() > MAX_VIOLATIONS {
            self.omitted_violations = (v.len() - MAX_VIOLATIONS) as u64;
            v.truncate(MAX_VIOLATIONS);
        }
        self.violations = v;
    }
}

/// Tier 3 result for one source reader.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParityResult {
    /// Human-readable reader name (`iceberg_scan`, `reference_reader:delta`, ...).
    pub reader: String,
    /// Columns compared (DuckLake logical names).
    pub columns: Vec<String>,
    /// Source columns excluded as hidden/ignored (`_hoodie_*`, ...).
    pub excluded_source_columns: Vec<String>,
    /// Column-set and type differences.
    pub schema_issues: Vec<String>,
    pub partitions: Vec<PartitionParity>,
    /// `Some` when rows were sampled: how.
    pub sample: Option<String>,
}

impl ParityResult {
    pub fn passed(&self) -> bool {
        self.partitions.iter().all(|p| p.mismatches.is_empty())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionParity {
    pub label: String,
    /// SQL predicate applied to both sides; `None` for the whole table.
    pub predicate: Option<String>,
    /// Row count on the DuckLake side (for the summary).
    pub lake_rows: Option<String>,
    pub mismatches: Vec<Mismatch>,
}

/// A metric that differs between DuckLake and the source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mismatch {
    /// `count`, `null_count`, `min`, `max`, `checksum`, or `missing_partition`.
    pub metric: String,
    pub column: Option<String>,
    pub ducklake: Option<String>,
    pub source: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TierReport {
    pub tier: Tier,
    pub status: TierStatus,
    pub checks: Vec<Check>,
    /// Tier 3/4 only: one entry per independent reader.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parity: Vec<ParityResult>,
}

impl TierReport {
    /// Status derived from the checks and parity results.
    pub fn from_checks(tier: Tier, checks: Vec<Check>) -> Self {
        let mut r = TierReport {
            tier,
            status: TierStatus::Passed,
            checks,
            parity: vec![],
        };
        r.recompute();
        r
    }

    pub fn error(tier: Tier, reason: impl Into<String>) -> Self {
        TierReport {
            tier,
            status: TierStatus::Error(reason.into()),
            checks: vec![],
            parity: vec![],
        }
    }

    pub fn not_applicable(tier: Tier, reason: impl Into<String>) -> Self {
        TierReport {
            tier,
            status: TierStatus::NotApplicable(reason.into()),
            checks: vec![],
            parity: vec![],
        }
    }

    /// Re-derive `status` after checks or parity were added. `Error` and
    /// `NotApplicable` are kept.
    pub fn recompute(&mut self) {
        if matches!(self.status, TierStatus::Error(_) | TierStatus::NotApplicable(_)) {
            return;
        }
        let ok = self.checks.iter().all(|c| c.passed) && self.parity.iter().all(|p| p.passed());
        self.status = if ok { TierStatus::Passed } else { TierStatus::Failed };
    }

    pub fn passed(&self) -> bool {
        self.status == TierStatus::Passed
    }

    /// Passed, or not applicable.
    pub fn acceptable(&self) -> bool {
        matches!(self.status, TierStatus::Passed | TierStatus::NotApplicable(_))
    }

    pub fn failed_checks(&self) -> impl Iterator<Item = &Check> {
        self.checks.iter().filter(|c| !c.passed)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableReport {
    /// `schema.table` in DuckLake.
    pub table: String,
    pub tier1: Option<TierReport>,
    pub tier2: Option<TierReport>,
    pub tier3: Option<TierReport>,
    pub tier4: Option<TierReport>,
    /// True when the table has equality deletes and tier 3 ran against a
    /// single reader only (design: "A second opinion for equality deletes").
    pub single_reader_verified: bool,
    /// Newest source commit this validation covers, for the cutover
    /// freshness rule ("cutover refuses any table whose last validation is
    /// older than its last source commit").
    pub source_watermark: Option<String>,
    pub source_committed_at: Option<TimestampMicros>,
    pub validated_at: TimestampMicros,
    /// Derived: all tiers pass. Kept in the JSON for readers of `dlm.validation`.
    pub passed: bool,
}

impl TableReport {
    pub fn new(table: impl Into<String>) -> Self {
        TableReport {
            table: table.into(),
            tier1: None,
            tier2: None,
            tier3: None,
            tier4: None,
            single_reader_verified: false,
            source_watermark: None,
            source_committed_at: None,
            validated_at: TimestampMicros::now(),
            passed: false,
        }
    }

    pub fn set_tier(&mut self, r: TierReport) {
        match r.tier {
            Tier::PlanInvariants => self.tier1 = Some(r),
            Tier::CatalogInvariants => self.tier2 = Some(r),
            Tier::Parity => self.tier3 = Some(r),
            Tier::TimeTravel => self.tier4 = Some(r),
        }
        self.passed = self.compute_passed();
    }

    /// Tiers 1–3 must have run and passed; tier 4 must be passed or not
    /// applicable. A missing tier 4 is treated as not applicable in
    /// milestones 1–2 (no history migration yet).
    pub fn compute_passed(&self) -> bool {
        let req = |t: &Option<TierReport>| t.as_ref().is_some_and(|r| r.passed());
        req(&self.tier1) && req(&self.tier2) && req(&self.tier3) && self.tier4.as_ref().is_none_or(|r| r.acceptable())
    }

    pub fn finish(mut self) -> Self {
        self.passed = self.compute_passed();
        self
    }

    pub fn tiers(&self) -> impl Iterator<Item = (Tier, Option<&TierReport>)> {
        [
            (Tier::PlanInvariants, self.tier1.as_ref()),
            (Tier::CatalogInvariants, self.tier2.as_ref()),
            (Tier::Parity, self.tier3.as_ref()),
            (Tier::TimeTravel, self.tier4.as_ref()),
        ]
        .into_iter()
    }

    /// The cutover freshness rule: this validation passed and covers the
    /// source's latest commit.
    pub fn is_fresh_for_cutover(&self, last_source_commit_at: TimestampMicros) -> bool {
        self.passed && self.source_committed_at.is_some_and(|t| t >= last_source_commit_at)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValidationReport {
    pub run_id: uuid::Uuid,
    pub generated_at: TimestampMicros,
    pub tool_version: String,
    pub tables: Vec<TableReport>,
}

impl ValidationReport {
    pub fn new(run_id: uuid::Uuid) -> Self {
        ValidationReport {
            run_id,
            generated_at: TimestampMicros::now(),
            tool_version: env!("CARGO_PKG_VERSION").to_string(),
            tables: vec![],
        }
    }

    pub fn passed(&self) -> bool {
        !self.tables.is_empty() && self.tables.iter().all(|t| t.compute_passed())
    }

    pub fn to_json(&self) -> serde_json::Result<String> {
        serde_json::to_string_pretty(self)
    }

    pub fn from_json(s: &str) -> serde_json::Result<Self> {
        serde_json::from_str(s)
    }

    /// Markdown summary: an overview table, then details of every failure.
    pub fn to_markdown(&self) -> String {
        let mut out = String::new();
        let passed = self.tables.iter().filter(|t| t.compute_passed()).count();
        let _ = writeln!(out, "# Validation report `{}`\n", self.run_id);
        let _ = writeln!(
            out,
            "{} of {} table(s) passed. Tool version {}.\n",
            passed,
            self.tables.len(),
            self.tool_version
        );
        let _ = writeln!(out, "| Table | Result | Tier 1 | Tier 2 | Tier 3 | Tier 4 | Notes |");
        let _ = writeln!(out, "|---|---|---|---|---|---|---|");
        for t in &self.tables {
            let cell = |r: Option<&TierReport>| match r.map(|r| &r.status) {
                None => "not run".to_string(),
                Some(TierStatus::Passed) => "pass".to_string(),
                Some(TierStatus::Failed) => "**FAIL**".to_string(),
                Some(TierStatus::Error(_)) => "**ERROR**".to_string(),
                Some(TierStatus::NotApplicable(_)) => "n/a".to_string(),
            };
            let mut notes = vec![];
            if t.single_reader_verified {
                notes.push("single-reader verified".to_string());
            }
            if let Some(w) = &t.source_watermark {
                notes.push(format!("source `{w}`"));
            }
            let _ = writeln!(
                out,
                "| `{}` | {} | {} | {} | {} | {} | {} |",
                md_escape(&t.table),
                if t.compute_passed() { "pass" } else { "**FAIL**" },
                cell(t.tier1.as_ref()),
                cell(t.tier2.as_ref()),
                cell(t.tier3.as_ref()),
                cell(t.tier4.as_ref()),
                notes.join(", ")
            );
        }
        for t in &self.tables {
            let mut section = String::new();
            for (tier, r) in t.tiers() {
                let Some(r) = r else {
                    if tier != Tier::TimeTravel {
                        let _ = writeln!(section, "- Tier {} ({}): not run", tier.number(), tier.title());
                    }
                    continue;
                };
                if let TierStatus::Error(e) = &r.status {
                    let _ = writeln!(section, "- Tier {} ({}): error: {}", tier.number(), tier.title(), e);
                }
                for c in &r.checks {
                    if c.passed && !c.warning {
                        continue;
                    }
                    let kind = if c.passed { "warning" } else { "failed" };
                    let _ = writeln!(
                        section,
                        "- Tier {} {} `{}`: {}",
                        tier.number(),
                        kind,
                        c.name,
                        md_escape(&c.detail)
                    );
                    for v in &c.violations {
                        let _ = writeln!(section, "  - {}", md_escape(v));
                    }
                    if c.omitted_violations > 0 {
                        let _ = writeln!(section, "  - ... and {} more", c.omitted_violations);
                    }
                }
                for p in &r.parity {
                    for s in &p.schema_issues {
                        let _ = writeln!(
                            section,
                            "- Tier {} `{}` schema: {}",
                            tier.number(),
                            p.reader,
                            md_escape(s)
                        );
                    }
                    let bad: Vec<_> = p.partitions.iter().filter(|x| !x.mismatches.is_empty()).collect();
                    if bad.is_empty() {
                        continue;
                    }
                    let _ = writeln!(
                        section,
                        "- Tier {} parity against `{}`: {} partition(s) differ\n",
                        tier.number(),
                        p.reader,
                        bad.len()
                    );
                    let _ = writeln!(section, "  | Partition | Metric | Column | DuckLake | Source |");
                    let _ = writeln!(section, "  |---|---|---|---|---|");
                    for part in bad {
                        for m in &part.mismatches {
                            let _ = writeln!(
                                section,
                                "  | {} | {} | {} | {} | {} |",
                                md_escape(&part.label),
                                m.metric,
                                m.column.as_deref().map(md_escape).unwrap_or_default(),
                                m.ducklake.as_deref().map(md_escape).unwrap_or_else(|| "NULL".into()),
                                m.source.as_deref().map(md_escape).unwrap_or_else(|| "NULL".into()),
                            );
                        }
                    }
                }
            }
            if !section.is_empty() {
                let _ = writeln!(out, "\n## `{}`\n", md_escape(&t.table));
                out.push_str(&section);
            }
        }
        out
    }
}

fn md_escape(s: &str) -> String {
    let s: String = s.chars().take(500).collect();
    s.replace('|', "\\|").replace('\n', " ")
}
