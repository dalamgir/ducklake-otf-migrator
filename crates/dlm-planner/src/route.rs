//! Routing: what each blocker means for a table in this milestone.

use dlm_model::table::{Blocker, BlockerKind, BlockerScope, RewriteReason};

/// What the planner does about one blocker.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Disposition {
    /// Reported, the table stays metadata-only.
    Warn,
    /// The planner works around it (e.g. drops a truncate partition field).
    Handled,
    /// The table is refused.
    Refuse(String),
    /// A rewrite through the DuckLake extension would handle it. Milestone 2
    /// turns this into `Route::Rewrite` when the rewrite policy allows; in
    /// milestone 1 it refuses (see [`rewrite_or_refuse`]).
    RewriteCandidate(RewriteReason),
}

pub(crate) fn classify(b: &Blocker) -> Disposition {
    let detail = &b.detail;
    match b.kind {
        BlockerKind::LostFeature => Disposition::Warn,
        // Design answer 9: drop the field, rely on min/max.
        BlockerKind::TruncateTransform | BlockerKind::UnknownTransform => Disposition::Handled,
        // History the source already cleaned is reported; live files that are
        // missing make the latest state unreadable.
        BlockerKind::MissingFiles => match b.scope {
            BlockerScope::Commit(_) => Disposition::Warn,
            _ => Disposition::Refuse(format!("missing files: {detail}")),
        },
        BlockerKind::NonParquetFiles => Disposition::RewriteCandidate(RewriteReason::NonParquet(detail.clone())),
        BlockerKind::UnsupportedType => Disposition::RewriteCandidate(RewriteReason::UnsupportedType(detail.clone())),
        BlockerKind::TypeDrift => Disposition::RewriteCandidate(RewriteReason::TypeDrift(detail.clone())),
        BlockerKind::NonHivePartitionLayout => Disposition::RewriteCandidate(RewriteReason::NonHivePartitionLayout),
        BlockerKind::MorLogs => Disposition::RewriteCandidate(RewriteReason::KeyBasedDeletes(format!(
            "Hudi MOR log files ({detail}); compact in the source first"
        ))),
        BlockerKind::HiveAcid => {
            Disposition::RewriteCandidate(RewriteReason::KeyBasedDeletes(format!("Hive ACID deltas ({detail})")))
        }
        // dlm_deletes::resolve_equality_deletes removes this blocker when it
        // resolves every equality delete (milestone 4); one left here means
        // resolution failed or wasn't run. A rewrite through a reader that
        // applies them can still migrate the table (refused unless enabled).
        BlockerKind::EqualityDeletes => Disposition::RewriteCandidate(equality_reason(detail)),
        BlockerKind::Encrypted => Disposition::Refuse(format!("encrypted table: {detail}")),
        BlockerKind::UnsupportedFormatVersion => Disposition::Refuse(format!("unsupported format version: {detail}")),
        BlockerKind::CatalogManaged => Disposition::Refuse(format!("catalog-managed table: {detail}")),
        BlockerKind::Other => Disposition::Refuse(detail.clone()),
    }
}

/// The rewrite reason for equality deletes `dlm-deletes` left unresolved
/// (metadata-only migration needs them resolved to positions, milestone 4).
pub(crate) fn equality_reason(detail: &str) -> RewriteReason {
    RewriteReason::KeyBasedDeletes(format!(
        "unresolved equality deletes ({detail}); metadata-only migration needs \
         dlm_deletes::resolve_equality_deletes to turn them into positions (milestone 4)"
    ))
}

/// The refusal for a table a rewrite could migrate when the plan doesn't
/// allow rewrites (`PlannerOptions::rewrite` is false).
pub(crate) fn rewrite_or_refuse(reason: &RewriteReason) -> String {
    format!("{reason} (needs the milestone 2 rewrite path, which this plan doesn't enable)")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classification() {
        assert_eq!(
            classify(&Blocker::table(BlockerKind::LostFeature, "row lineage")),
            Disposition::Warn
        );
        assert_eq!(
            classify(&Blocker::table(BlockerKind::TruncateTransform, "x")),
            Disposition::Handled
        );
        assert!(matches!(
            classify(&Blocker::table(BlockerKind::NonParquetFiles, "orc")),
            Disposition::RewriteCandidate(_)
        ));
        assert!(matches!(
            classify(&Blocker::table(BlockerKind::Encrypted, "k")),
            Disposition::Refuse(_)
        ));
        let gone = Blocker {
            kind: BlockerKind::MissingFiles,
            scope: BlockerScope::Commit("5".into()),
            detail: "expired".into(),
        };
        assert_eq!(classify(&gone), Disposition::Warn);
        assert!(matches!(
            classify(&Blocker::table(BlockerKind::MissingFiles, "x")),
            Disposition::Refuse(_)
        ));
    }
}
