

# DuckLake migrator: design and architecture
 · 

## Summary
We build ducklake-migrate: a Rust tool that turns each source table's own metadata into DuckLake catalog rows, through a format-neutral model. It leaves Parquet data in place wherever the formats allow. It rewrites through the official DuckLake extension only where they don't. Five choices define it:

Read with the format's own Rust library. That means iceberg-rust, delta-kernel-rs and hudi-rs, plus our own Glue/HMS reader for Hive. The neutral model is plain Rust structs with no Arrow types, so the three libraries' different Arrow versions (59 vs 60) never meet.

Write catalog rows directly, through versioned spec adapters. Both existing converters write rows directly, and both break when the spec changes. iceberg_to_ducklake uses positional INSERT ... VALUES and hard-codes "0.4". Our writer names every column and asks the live catalog for its version. It has one adapter per spec version (1.0 and 1.1 now, 2.0 later) and a conformance suite that reads results back through the real extension.

Always re-emit deletes in DuckLake's own layout. Source delete files are never registered as they are. The extension's reader ignores file_path inside Parquet position-delete files, and it ORs together every blob in a Puffin file. Either one would silently delete the wrong rows.

History is a policy, and the default is latest state only. Full replay walks the main lineage and records every source snapshot id. Tags and branches go into a ledger now, so they can map onto DuckLake's snapshot tags and branches once those ship. Both already exist on DuckLake main as unreleased spec 2.0-dev1.

The migrator is mainly a validator and an ownership guard. Every table is checked against an independent reader before it can be marked as cut over. A file ledger plus a guard command stops either system's GC from deleting files the other still uses.

### Decisions for you
Both choices that change what the tool is for were settled on 2026-12-06:

Migration mode. Decided: freeze-and-cutover first, with incremental sync as milestone 5.

Target spec. Decided: DuckLake 1.1 by default, with 1.0 as an option.
The other 12 open questions are reversible, so they are decided in Answers to the 14 open questions. Comment on any of them to reopen it.

## What reading the source code changed
The research report rested on docs and issues. Reading the code (clones as of 2026-12-04/05, listed in Source files read) confirmed some of its guesses, overturned others, and turned up new constraints. Each finding below drives a design decision.
Finding
Evidence in code
Design consequence
Parquet position-delete files are applied by pos only. file_path is read and then ignored.
ducklake_delete_filter.cpp ScanDeleteFile reads column 1 (pos) and never compares column 0
A multi-file Iceberg delete file registered against one data file deletes the wrong rows. Always split and re-emit per data file.
A Puffin delete file whose blobs carry no ducklake-snapshot-id property has all its blobs ORed together
ducklake_delete_filter.cpp ScanDeletionVectorFile; ducklake_puffin.cpp
Iceberg Puffin files often hold one DV per data file, so they can't be registered as they are. A non-zero blob offset is fine: the reader parses the footer. The report's offset worry was wrong, but there's a worse problem.
Name-mapped partition columns (is_partition) are read only from the file path (k=v), never from ducklake_file_partition_value
ducklake_multi_file_reader.cpp MapColumns; also hit in practice in delta2ducklake IMPLEMENTATION.md
Delta/Hive tables whose partition directories aren't k=v can't be read metadata-only today. This is upstream fix #1 (see Milestones).
add_data_files now accepts files with foreign field ids and binds them by name with a per-file name map
ducklake_add_data_files.cpp HasForeignFieldIds, ValidateParquetFieldIds
The report's "field-ID rejection" is narrower than it said. Binding is still by name only (map_by_name is the only mapping type), so we bind Iceberg and Delta id-mode files by id instead (see Writer).
Next column id = max over ducklake_column and ducklake_file_column_stats
ducklake_metadata_manager.cpp GetNextColumnId
Even in latest-only mode, write ended column rows for every source field id ever used, so new DuckLake columns can't reuse ids still present in old files.
DuckLake has no persisted "external file" flag. created_by_ducklake exists only in transaction memory, and compaction rewrites name-mapped files.
ducklake_transaction.cpp, ducklake_compaction_functions.cpp, ducklake_staged_commit.cpp
The ownership guard is our job (ledger, auto_compact=false, guard checks). Upstream fix #3 asks for a real flag.
main is at spec 2.0-dev1. File and catalog-row visibility move from begin/end_snapshot columns into ducklake_*_visibility event tables. Snapshot tags (ducklake_snapshot_tag, ducklake_create_tag) work. Branches have tables but are refused at attach.
ducklake_metadata_manager_v2_0.cpp, ducklake_version.cpp, test/sql/branches, ducklake_snapshot_tags.cpp
A direct writer must be versioned. Tags can map soon. Branches need the neutral model to keep the lineage DAG, not just a line.
DuckLake now has a REST catalog API (ducklake_rest_serve)
src/rest/rest_api.md
This is a possible later write path that is less coupled to the spec. It's not used in v1.
iceberg_to_ducklake has logic bugs beyond the version check
ducklake_column.cpp operator== compares column_id to column_order. AddTable compares a column to itself, so type changes are never seen. Snapshots are keyed by millisecond timestamp. Partition specs are assumed to only grow. next_row_id is a FIXME.
Port the ideas, not the code. Write a regression test for each bug.
XTable drops a Delta DV update entirely: it cancels the remove+add pair for the same path
DeltaConversionSource.java getTableChangeForCommit
Deleted rows silently come back in the target. Deletes must be first-class in the neutral model, not a side note on files.
delta2ducklake's bugs came from testing against itself. Each was caught only when results were read back through the real extension: map columns crashed without child rows, table.path needed a trailing /, and map columns needed a name map.
delta2ducklake docs/IMPLEMENTATION.md
Every writer test ends with a read through the real DuckLake extension, compared row by row with an independent reader.
hudi-rs reads table versions 6, 8 and 9, refuses bootstrap skeletons, and detects .hoodie/.schema renames, which it refuses
table/validation.rs, table/mod.rs, schema/history.rs
Hudi's own schema history gives stable column ids. Combined with DuckLake's per-file name maps, that lets renamed Hudi tables stay metadata-only.
Arrow/Parquet versions differ: hudi-rs pins 59, iceberg-rust 60, delta-kernel-rs offers both
each Cargo.toml
No Arrow types in the neutral model. Each reader crate keeps its own Arrow version. Build kernel with arrow-60.

## Architecture overview
The pipeline runs in four phases: discover, plan, apply, validate. Each writes its output to the ledger, so a run can stop after plan for review and resume after a crash.
Readers only produce SourceTables. Only the planner decides what becomes a DuckLake snapshot. The three executors are the only code that writes anything, and validation reads both sides through readers we didn't write.

## Rust crate layout
This is one Cargo workspace with 15 crates. Each crate has one job and a narrow dependency set, so a format library's churn stays in its reader crate. Readers depend only on dlm-model and dlm-storage. The writer never sees a source format.
Crate
Job
Key dependencies
dlm-model
Neutral table model, plan types, error taxonomy. Plain structs with serde, no Arrow.
serde, uuid, roaring
dlm-storage
Object store access, path normalisation (s3a:///s3n:// to s3://, percent-decoding), HEAD/ETag checks, ranged footer reads, rate limiting
object_store 0.13/0.14
dlm-parquet
Footer-only reads: physical schema, field ids, row groups, footer_size, column stats with exactness flags
parquet (metadata only)
dlm-discovery
Lists tables from Glue, HMS, Iceberg REST, Unity, or a prefix scan, and sorts each into Iceberg/Delta/Hudi/Hive by its markers
aws-sdk-glue, reqwest, HMS thrift client
dlm-source-iceberg
Snapshot DAG, manifests, schemas, name mapping, delete files, DVs
iceberg 0.10 (Arrow 60)
dlm-source-delta
Snapshot and commit-range replay, DV row indexes, column mapping, ICT timestamps
delta_kernel 0.31 (arrow-60)
dlm-source-hudi
Timeline, file slices per instant, replace commits, schema history
hudi-core 0.7 (Arrow 59)
dlm-source-hive
Partitions and locations from the catalog, file listing inside catalog locations only, ACID detection
dlm-discovery, dlm-parquet
dlm-deletes
Turns every source delete into per-data-file RoaringTreemap position sets, and resolves equality deletes by scanning keys. Writes DuckLake Parquet or Puffin delete files.
roaring, parquet, arrow
dlm-planner
History policy, global timeline merge, ID allocation, column binding, rewrite routing. Output: a MigrationPlan.
dlm-model
dlm-ducklake
Catalog writer: spec adapters (v1.0, v1.1, later v2.0), backends (Postgres, SQLite, DuckDB), stats encoding, commit protocol
tokio-postgres (binary COPY), rusqlite, duckdb
dlm-rewrite
Fallback rewrite path: embedded DuckDB runs INSERT INTO lake.t SELECT ... FROM <source reader> through the official extension
duckdb (bundled) + runtime extensions
dlm-validate
Invariant checks, independent-reader parity, time-travel sampling, reports
duckdb
dlm-ledger
Migration state schema inside the catalog database: plans, runs, file ownership, watermarks, source-id maps
shares the dlm-ducklake backends
dlm-cli
The ducklake-migrate binary: discover, plan, apply, validate, guard, cutover, sync
clap, tracing, tokio
The source crates are cargo features, so a Delta-only deployment doesn't compile hudi-rs's DataFusion tree. Two Arrow majors (59 and 60) in one binary link and run fine in Rust. They cost compile time and binary size, not correctness, because no Arrow value crosses a crate boundary.

## Neutral table model
The model describes a table as a lineage of commits, each a delta of files, deletes and schema. It doesn't describe a table as one snapshot. XTable's InternalSnapshot + TableChange split is the starting point (ConversionSource.java, TableChange.java). We change it in three ways: deletes are first-class, each file says how its columns bind, and commits keep their parents and refs.
<,     // every schema ever seen, for id reservation
    pub specs: BTreeMap]]><,
    pub commits: Vec]]><,           // topologically ordered DAG
    pub refs: Vec]]><,                 // main, other branches, tags
    pub properties: BTreeMap]]><,
    pub capabilities: Vec]]><,     // why parts need rewrite or loss
}

pub struct Commit {
    pub source_id: String,              // Iceberg snapshot id, Delta version, Hudi instant
    pub parent: Option]]><,
    pub committed_at: Timestamp,        // ICT or snapshot ts; source of truth recorded
    pub timestamp_source: TsSource,     // InCommit | Metadata | ObjectLastModified
    pub schema: SchemaId,
    pub operation: OpKind,              // Append, Overwrite, Delete, Compaction (dataChange=false), SchemaOnly
    pub files_added: Vec]]><,
    pub files_removed: Vec]]><,
    pub deletes: Vec]]><,     // first-class: never inferred from add/remove pairs
    pub summary: BTreeMap]]><,
}

pub struct DataFile {
    pub key: FileKey,                   // normalised absolute URL
    pub format: FileFormat,             // only Parquet is metadata-only
    pub size: u64, pub record_count: u64,
    pub spec: SpecId, pub partition: Vec]]><,   // typed, from metadata, never the path
    pub binding: ColumnBinding,
    pub stats: Option]]><,       // source stats; footer stats added later
    pub etag: Option]]><,           // captured at plan time for drift checks
}

pub enum ColumnBinding {
    FieldIds,                                   // Iceberg; Delta id-mode
    ByName(Vec]]><),                   // physical name -> field id, nested
    NeedsRewrite(RewriteReason),
}

pub enum DeleteChange {
    Positions { target: FileKey, source: PositionSource, cardinality: u64 },
    Equality  { file: FileKey, equality_ids: Vec]]><, seq: i64, scope: PartitionScope },
    KeyBased  { reason: RewriteReason },        // Hudi log blocks, Hive ACID deltas
    Clear     { target: FileKey },              // DV replaced or file rewritten
}

pub enum PositionSource {
    IcebergPositionFile { path: ObjectUrl, filter_path: String },
    IcebergDv { puffin: ObjectUrl, offset: u64, length: u64 },
    DeltaDv(DeltaDvDescriptor),                 // inline Z85, or uuid file + offset
    Materialized(RoaringTreemap),
}]]>
The rules that matter:

Field ids are the identity, everywhere. Every format's schema becomes a tree of Field { id, name, type, nullable, initial_default, children }. Iceberg and Delta id-mode supply ids. Delta name-mode uses delta.columnMapping.id. Hudi with .hoodie/.schema uses its InternalSchema ids. Anything else gets ids from a deterministic allocator keyed by (table, path, first-seen schema). Then a re-plan gives the same ids.

Binding is per file, not per table. A Hudi or Hive file written before a rename keeps its old physical name in its own ByName binding. DuckLake stores name maps per file (ducklake_data_file.mapping_id), so renames survive without a rewrite, provided we know each file's writer schema.

Partition values are typed and come from metadata. Iceberg manifests, Delta partitionValues (with a configurable time zone for legacy timestamp values), Glue/HMS partitions. A value is never parsed from a path.

Blockers are data, not errors. A reader reports what it can't express metadata-only (ORC files, equality deletes, MOR logs, truncate transforms, unsupported types). The planner then chooses rewrite, drop or refuse per policy, and the plan says why.

## Per-format readers
Each reader implements one trait. It never lists a directory to decide what's live.
 Result]]><;  // full lineage within opts.history
    async fn load_since(&self, t: &TableIdent, watermark: &str) -> Result]]><<>; // for sync, milestone 5
    fn safe_from(&self, t: &SourceTable, watermark: &str) -> SafeFrom;            // XTable isIncrementalSyncSafeFrom
}]]>

### Iceberg (iceberg-rust 0.10)

Lineage: walk parent-snapshot-id back from refs.main. Other refs are loaded as side lineages for the ledger. Snapshots that no ref reaches (WAP staging, rolled-back) are dropped and reported. This fixes the converter's "all snapshots sorted by time" behaviour.

Per snapshot: read manifests where added_snapshot_id == snapshot, as iceberg_to_ducklake.cpp AddTable does. ADDED and DELETED entries become files_added and files_removed. Manifest entries come from spec::manifest. Partition values keep their spec id, and multi-spec tables are handled by id, not by assuming ids grow.

Field ids: every schemas[] entry is loaded so all ids are reserved. schema.name-mapping.default (spec::name_mapping) is turned into ByName bindings for files that have no field ids. The converter ignores this property. We detect "no field ids" from the footer.

Deletes: position files become IcebergPositionFile (split per file_path later). DVs become IcebergDv with referenced_data_file. Equality deletes become Equality with sequence number and partition scope, matching iceberg-rust's delete_file_index.rs rules (global if unpartitioned, else same partition; applies to seq < delete_seq).

Refuse: unknown format-version (v4 draft), encrypted tables (key_metadata), and row-lineage-dependent reads (reported as lost).

### Delta (delta-kernel-rs 0.31)

Latest state: Snapshot::builder_for(url).build(engine), then scan_builder().with_stats(StatsOptions::all()), then scan_metadata() and visit_scan_files. Each ScanFile gives path, size, partition_values, stats.num_records and dv_info (scan/state.rs). The kernel handles V2 checkpoints, sidecars, log compaction and ICT.

History: CommitRange::builder_for(url, start) with fail_on_data_loss gives per-version add/remove/metadata actions. Deletes come from the deletionVector on each add. A remove+add of the same path with a new DV becomes DeleteChange::Positions plus Clear, and the file row stays. This is the case XTable gets wrong. Earliest replayable version = earliest log file whose data and DV files still exist (HEAD-checked).

Column mapping: id mode gives FieldIds (Parquet field_id = delta.columnMapping.id). Name mode gives ByName with physical names. delta2ducklake's physical_name or name rule applies to stats and partition keys too.

Refuse or route: catalogManaged tables (no filesystem-only read: needs a catalog client, deferred), interval, geo and non-native variant columns (go to rewrite). CHECK, generated and identity columns are reported as lost.

### Hudi (hudi-rs 0.7)

Latest state: Table::get_file_slices(ReadOptions::snapshot(ts)). A COW slice, or a MOR slice with no log files, gives its base file. A MOR slice with log files is a Blocker::MorLogs, and the table is refused with a report unless the operator compacts in the source or asks for a rewrite via the hudi reader. Replace commits are already applied by the file-system view.

History: completed commits in completion-time order (timeline crate, v8/9 layout). Each instant's file slices are diffed against the previous one. Instants whose base files the cleaner removed are skipped and reported.

Schema: if .hoodie/.schema exists, its column ids become field ids, and each base file gets a ByName binding from the schema version at its commit instant. Otherwise bind by name, and refuse rename-shaped changes, as hudi-rs schema/history.rs does. _hoodie_* meta columns are left out of the DuckLake schema. A name map simply doesn't bind them.

Refuse: METADATA_ONLY bootstrap skeletons (hudi-rs refuses them too), and table versions other than 6, 8 or 9.

### Hive (Glue / HMS)

Truth: table and partition StorageDescriptors from the catalog. Files are listed only inside each registered partition location. _temporary, _SUCCESS, .hive-staging* and zero-byte files are excluded, and the excluded list goes into the plan for review.

Schema drift: every footer is read. A column whose physical type changes across partitions is widened if DuckLake's add-files type checker would accept it (DuckLakeParquetTypeChecker). Otherwise the partition goes to rewrite.

Routing: table_type=ICEBERG, spark.sql.sources.provider=delta or hudi, and transactional=true route to the right reader or to rewrite. ORC, Avro, text and ACID go to rewrite.

Partitions become identity partition values from the catalog. Non-k=v locations need upstream fix #1, or a rewrite until then.

## DuckLake catalog writer
The writer inserts rows into the ducklake_* tables directly. add_data_files can't register delete files, set column ids, or keep history. It does so through a spec adapter chosen by reading ducklake_metadata.version from the live catalog. Unknown versions are refused.
Bootstrap through the extension, never our own DDL. An embedded DuckDB runs ATTACH 'ducklake:postgres:...' (DATA_PATH ...) once to create the catalog. delta2ducklake learned this the hard way: each backend's real column types differ from the spec's generic DDL. Then the adapter reads the catalog's actual column lists from information_schema. Every insert names its columns, so an added nullable column (like 1.1's row_group_count) never breaks us. iceberg_to_ducklake's positional VALUES broke on exactly that.
 SpecVersion;                      // V1_0, V1_1, later V2_0
    fn write_file(&self, tx: &mut Batch, f: &PlannedFile);  // 1.x: begin/end columns; 2.0: ducklake_file_visibility events
    fn end_file(&self, tx: &mut Batch, id: FileId, at: SnapshotId);
    fn write_column_stats(&self, tx: &mut Batch, s: &ColStats); // 1.1 adds min/max_is_exact
    fn supports(&self, f: Feature) -> bool;                // EpochTransform, CumulativePuffin, SnapshotTags, Branches
}]]>

### Identifiers

table_id, schema_id, partition_id and mapping_id come from next_catalog_id, and data_file_id and delete_file_id from next_file_id. Both are read from the latest ducklake_snapshot row and allocated in plan order. That's the same split the extension uses (ducklake_transaction.cpp) and delta2ducklake mirrors.

Column ids are table-local and copied from field ids. Iceberg field ids and Delta column-mapping ids become column_id directly, so FieldIds files need no name map (mapping_id NULL), and the reader matches Parquet field_ids (ducklake_multi_file_reader.cpp). Every list and map gets element, key and value child rows. A map without them crashed the extension in delta2ducklake's tests.

Reserved ids: every field id from every historical schema gets a ducklake_column row, ended at its drop snapshot. In latest-only mode, a dropped field gets a row that begins and ends at the migration snapshot. This feeds GetNextColumnId's max().

Row ids: row_id_start is assigned contiguously per table in commit order, and ducklake_table_stats.next_row_id = the sum of record counts. This fixes the converter's next_row_id = record_count FIXME, which breaks after deletes.

### Files, paths and name maps

ducklake_table.path = the source table root with a trailing /. Files under it are stored relative. Files elsewhere (Hive partitions outside the table root) are stored absolute.

ByName bindings become ducklake_column_mapping(type='map_by_name') plus ducklake_name_mapping rows. Identical name maps are shared per table, deduplicated by a hash of the binding. One mapping row set serves thousands of files written under the same schema. The extension already hashes name maps (see add_files_name_map_hash_collision.test).

Stats per file come from the Parquet footer, which is the only place we can get footer_size, row_group_count and exactness flags. Source stats are kept as a cross-check, and a large disagreement flags the file for a full parity scan. Encoding follows DuckLake's VARCHAR rules and is aggregated as typed values, not strings, as delta2ducklake warns.

Partition values go to ducklake_file_partition_value from metadata, with partition_key_index in spec order.

### Commit protocol

One DuckLake snapshot per planned commit, inserted together with all its rows in one database transaction. snapshot_changes uses the extension's vocabulary (created_table:, inserted_into_table:, deleted_from_table:, altered_table:). author='ducklake-migrate'. commit_extra_info holds JSON: {format, table, source_id, ref, run_id}.

Conflict handling: if another writer took the snapshot id, the snapshot_id primary key fails. We then roll back, re-read the next ids, re-allocate and retry. That's the extension's own optimistic scheme. On Postgres we also take pg_advisory_xact_lock so two migrator workers serialise.

Bulk path: on Postgres, rows go through binary COPY into session temp tables, then INSERT ... SELECT into ducklake_* in the same transaction. One transaction covers one commit for one table, or one latest-state import per table chunk (default 50,000 files). The converter's one giant transaction for the whole catalog is not repeated.

SQLite and DuckDB-file backends use the same row model through prepared statements. They're for tests and small lakes only, since both allow one writer at a time.

### The 2.0 adapter (later)
On spec 2.0, data-file and delete-file rows lose their begin_snapshot/end_snapshot columns. They gain events in ducklake_file_visibility / ducklake_delete_file_visibility (branch_id, table_id, file_id, snapshot_id, is_delete). Catalog rows end through ducklake_*_visibility companions. The planner's output doesn't change. Only write_file/end_file do.

## Delete handling
Every source delete is materialised into a per-data-file position set and written as a new DuckLake delete file. Source delete files are never registered. Three reasons: DuckLake's reader ignores file_path in Parquet deletes; it ORs all blobs of a snapshot-less Puffin file; and re-emitted files can't be destroyed by the source's GC.
Source delete
How it becomes positions
Cost
Iceberg position file (v2)
Read (file_path, pos) and group by normalised file_path (the same normalisation as data paths, so s3a:// matches s3://)
Reads the small delete file only
Iceberg DV (v3 Puffin)
Ranged read of [content_offset, +content_size], then iceberg::DeleteVector::deserialize (checks magic, length and CRC)
One ranged GET
Delta DV
DvInfo::get_row_indexes (inline Z85 or deletion_vector_<uuid>.bin slice). A shared .bin holding many DVs is split naturally.
One ranged GET
Iceberg equality delete
Scan the in-scope data files' key columns only: seq < delete_seq, same partition unless global. Match with null = null and record positions.
Reads key columns of affected files. Repeated per historical point in full-history mode.
Hudi MOR log blocks, Hive ACID deltas
Not translatable: updates need new rows. Policy is compact in the source first, or rewrite the table.
Rewrite
Output format. v1 writes one small Parquet positional delete per data file, with file_path set to the DuckLake-resolved path and strictly increasing pos. That's the schema the extension writes itself, and its reader requires the ordering. In full-history mode, a file's delete set changes over time. Each change ends the previous delete file and begins a new cumulative one, which matches the begin/end model the converter uses. On 1.1 an option writes a single Puffin file per data file with one blob per snapshot, tagged ducklake-snapshot-id (the cumulative format the 1.1 reader understands). It's off by default because the extension still marks Puffin writes experimental.
Where new delete files live. Under the DuckLake DATA_PATH (delta2ducklake's choice), in __dlm_deletes/<table_uuid>/. They are DuckLake-owned from birth, so DuckLake GC may manage them freely.
Invariants checked before commit, per data file:

every position < record_count from the footer

the Delta DV cardinality equals the descriptor's cardinality

the Iceberg position count matches the manifest record_count for that file's slice

for Delta, numRecords − |DV| equals the scan's live count
Any mismatch stops that table's commit.

## History policy, tags and branches
The default is latest state only: one DuckLake snapshot per table import. History is opt-in per table and capped by what the source still holds. Every source id is recorded either way, so later versions of the tool can add more history without re-migrating.
Policy
What lands in DuckLake
When to use
latest (default)
1 snapshot per table (or per chunk)
Most tables. No catalog bloat.
since:<ts> / last:<n>
The first kept commit is squashed into a base snapshot, then each later commit is replayed
Recent time travel matters
full
Every replayable commit on the main lineage
Audit tables. Iceberg/Delta only.
squash:<interval>
Commits merged into windows (for example hourly). Delta dataChange=false commits always fold away.
Long, chatty histories
One global timeline. DuckLake snapshots are catalog-wide. Each table's kept commits are merged by committed_at (k-way merge). Ties break by table id, then source order. Commits of different tables that fall in the same millisecond stay separate snapshots, whereas iceberg_to_ducklake merged them because it keyed snapshots by timestamp. A table appears at its first kept commit.
Timestamps come from the best source available: Delta inCommitTimestamp, then Iceberg timestamp-ms or Hudi completion time, then object LastModified (marked low-confidence in the ledger).
Iceberg lineage follows ancestry from refs.main: the states that existed, not the snapshot-log. That's the only choice that gives every DuckLake snapshot a real table state. Rolled-back snapshots are reported, not replayed.

### Designed so tags and branches can map later

The neutral model keeps the whole commit DAG and every ref. The ledger table dlm.source_ref(table, ref_name, kind, source_id, ducklake_snapshot_id) records them all now.

Tags. On spec 2.0 (ducklake_snapshot_tag is on main now), a source tag maps to a DuckLake tag on the matching snapshot. DuckLake tags are catalog-global, so the name is qualified: <schema>.<table>@<tag>. Iceberg max-ref-age-ms becomes expires_at. On 1.x, tags live only in the ledger.

Branches. On 2.0 with branches enabled, a non-main ref becomes a DuckLake branch, parent_branch_snapshot = the snapshot it forked from, replayed from the fork point. Until then, non-main branches are reported and dropped. dlm-cli refs lists what was dropped so nobody is surprised.

commit_extra_info on every migrated snapshot holds the source id(s) it represents. That's enough to rebuild the map even if the ledger is lost.

## File ownership and GC safety
Neither system knows the other exists. So the migrator keeps a file ledger and a guard that refuses to cut over, and alarms, while either side's GC could delete a shared file. DuckLake has no persisted "external file" flag (only the in-memory created_by_ducklake). Its ducklake_expire_snapshots + ducklake_cleanup_old_files and compaction will delete or rewrite registered files once they are ended.
The ledger (dlm.file): one row per registered object, with path, size, etag, table, source_format, ducklake_file_id, owner. Owner is one of source, shared or ducklake. Migrated data files start as shared. Re-emitted delete files and rewrite output start as ducklake.
Lifecycle of a shared prefix:

Plan. guard check reads the source's GC settings and fails the plan if they're unsafe. That covers Delta delta.deletedFileRetentionDuration and scheduled VACUUM jobs (warned, can't be read), Iceberg gc.enabled and expiry jobs, the Hudi cleaner policy, and HMS managed vs external tables (dropping a managed table deletes its data).

Apply. On every migrated table the migrator sets DuckLake options auto_compact=false, expire_older_than = the rollback window, and rewrite_delete_threshold=1.0. Our first ended snapshot then can't trigger cleanup, and deletes can't trigger rewrites.

Dual-run window. guard watch (cron) HEADs a sample of shared files plus every file ended on either side since the last run. A missing or ETag-changed object pages someone and freezes that table's cutover.

Cutover. Writers are frozen at the source, a final sync and validate run, and the ledger flips shared to ducklake. Source GC is then disabled permanently, or the source table is dropped as metadata only (external tables only). The DuckLake options are restored.

Rollback. Within the window, the source metadata is untouched, because the migrator only ever reads it. DuckLake tables can be dropped without data loss, because DuckLake only deletes files it ended and cleaned up, and step 2 keeps that from happening.
Soft-deleted data. Reused files still physically contain rows masked by DVs and columns dropped under column mapping. plan flags tables with GDPR-scope properties (configurable). For those, the policy is rewrite or purge-in-source (REORG ... APPLY (PURGE)) before migrating.
Upstream fix #3 proposes a real external/protected marker on data files. Cleanup and compaction would skip such files until a release call. The guard would then become a backstop rather than the only line of defence.

## Validation
A table is marked migrated only after it passes all four tiers against an independent reader. That reader is never the code that wrote it. Every failure mode in the research is silent, and delta2ducklake's 85 green self-tests missed three real bugs.
Tier
Check
Reader
Runs
1. Plan invariants
Every planned file exists with the planned size and ETag. Positions < record_count. Field ids unique. No file listed twice. Partition tuple arity matches its spec.
dlm-storage, footers
Always, before commit
2. Catalog invariants
Per table: sum(record_count) − sum(delete_count) = the source's live count. Column ids ≥ every reserved id. Every name map binds every live leaf column. next_file_id/next_catalog_id exceed every used id.
SQL on the catalog
Always, after commit
3. Parity
Per partition: count(*), null counts, min/max per column, and an order-independent checksum sum(hash(row)) over all columns. One side reads through the DuckLake extension. The other reads through DuckDB's iceberg_scan / delta_scan / hudi extension, or read_parquet with catalog partitions for Hive.
embedded DuckDB, both sides
Always. Full scan by default; --sample per partition for huge tables
4. Time travel
For full/since history: N sampled snapshots, each compared with the source AS OF the mapped source id, using tier 3's queries
same
When history was migrated
Notes:

A second opinion for equality deletes. The DuckDB Iceberg reader had open equality-delete bugs in 2026 (#940, #1465, #1851). For tables with equality deletes, tier 3 also runs against a Spark or Trino reader when one is configured. Without one, the report marks that table single-reader verified.

Checksums are order-independent. Per-row hash is summed as HUGEINT, so file order and parallelism don't matter. Floats are hashed by bit pattern, and NaNs are normalised.

Reports are JSON plus a Markdown summary per run, stored in dlm.validation. cutover refuses any table whose last validation is older than its last source commit.

## Scale
The limit is the catalog, not the migrator. Milestone 0 is a load test that sets the envelope before any reader is written. The migrator's own work is mostly small ranged GETs, which parallelise well.
Catalog load (the strategic risk). PostHog hit three-minute commits at 15.3M snapshots because each commit re-read catalog-wide stats. Milestone 0 runs a synthetic Postgres catalog (DuckLake 1.1 extension, ducklake_rest_serve optional) at 10k tables × {1M, 10M, 50M} files × {10k, 1M} snapshots. It measures attach time, commit latency of a one-file insert, planning time of a pruned scan, and ducklake_file_column_stats size. The results set hard caps the planner enforces: max snapshots per catalog, files per table, stats columns per file.
Keeping the catalog small:

latest-only by default. History squashing. One snapshot per table import, not per file.

shared name maps (one per distinct writer schema, not per file)

skip_stats_columns for wide tables: count-only stats for columns outside the first N or a configured list. This mirrors Delta's own dataSkippingNumIndexedCols habit.

a small-file report: tables averaging under 32 MB per file are flagged for post-cutover DuckLake compaction, after the ledger flips them to DuckLake-owned
Migrator throughput:

Footers. One 64 KB tail GET per file (a second only if the footer is bigger), at 256–1,024 concurrent requests per worker, with per-prefix throttling to stay under S3's 5,500 GET/s per prefix. 10M files cost about 10M GETs, roughly $4 at $0.0004 per 1,000.

Metadata. Iceberg manifests and Delta checkpoints are read once per table and streamed. They're never fully materialised for tables with millions of files: the kernel's scan_metadata iterator and iceberg-rust's manifest stream are both lazy.

Writes. Binary COPY in 50k-file chunks. Each chunk is one transaction and one snapshot, and is resumable.

Parallelism. Tables are independent until the global timeline merge, so planning fans out per table across workers. Commits are serialised per catalog (DuckLake allows one committer at a time anyway) and batched to amortise latency.

Resumability. Every run writes its plan to dlm.plan. apply is idempotent per (plan, chunk). A crash resumes at the first chunk with no snapshot row.

## Answers to the 14 open questions
#
Question
Decision
Basis
1
Target spec 1.0 or 1.1
1.1 default, 1.0 flag, 2.0 adapter later
Chosen by Daiyan, 2026-12-06
2
Direct catalog writes or extend the extension
Direct writes via versioned adapters. Contribute 3 targeted extension fixes rather than reimplement in C++. Don't fix iceberg_to_ducklake first: its logic bugs go beyond #1717.
Decided (two-way door)
3
Explicit column ids
Yes: column_id is ours to write. The reader matches Parquet field_id when mapping_id is NULL. Reserve all historical ids so GetNextColumnId stays above them.
Answered from code
4
Foreign Puffin DVs
Offsets are fine, but multi-blob files are ORed together, so always re-emit
Answered from code
5
Iceberg-layout position-delete files as-is
Unsafe: file_path is ignored. Re-emit per data file with DuckLake paths.
Answered from code
6
Equality deletes
Positions from key scans with spec-exact scoping. A second reader in validation. Latest-only by default. History is opt-in and costs a scan per kept point.
Decided (two-way door)
7
History policy
latest default; since/squash/full opt-in. Iceberg ancestry from main. Source ids in commit_extra_info and the ledger. Separate snapshots on timestamp ties.
Decided (two-way door)
8
Ownership
No flag exists. Enforce operationally (ledger, guard, table options) and propose an upstream flag. Default rollback window is 14 days.
Decided (two-way door)
9
Partition gaps
Truncate: register under a reduced spec (drop that field, rely on min/max). Void: drop. Metadata-only partition values for name-mapped files don't work today: reader parses paths, so it's upstream fix #1, else rewrite. Delta generated-column partitions are kept as identity values.
Answered from code; rest decided (two-way door)
10
Hudi
COW and log-free MOR slices go metadata-only. MOR with logs is refused with a report by default, because the tool never changes source tables. The operator compacts in the source, or asks for a rewrite via the DuckDB hudi extension. Hide _hoodie_*. Field ids from .hoodie/.schema when present.
Decided (two-way door)
11
Stats source
Footer stats are canonical (needed anyway for footer_size, row groups, exactness). Source stats cross-check.
Decided (two-way door)
12
Scale envelope
Milestone 0 load test sets planner caps before readers are built
Decided (two-way door)
13
Incremental sync
Freeze-and-cutover first; sync in milestone 5
Chosen by Daiyan, 2026-12-06
14
Discovery and governance
Catalogs first (Glue, HMS, REST, Unity); prefix scan only for catalog-less lakes. Route by table properties and markers. ACLs exported as a report (principal, object, privilege) for rebuilding at the catalog database / IAM layer. Not migrated automatically.
Decided (two-way door)
None of these is a one-way door. Each is a code path or a default that a later release can change, and a catalog migrated under one choice can be re-migrated under another, because the tool only reads source tables. The one-way steps are operational: cutting a table over, switching off source GC, compacting or purging a source table, and dropping source metadata. The tool never takes any of them unless an operator runs an explicit cutover or guard command for that table.

## Milestones and upstream contributions
The build order puts the riskiest unknowns first: catalog scale, then writer correctness on the best-served format. Each milestone ends with a gate.

M0, scale envelope. Synthetic catalog load test on Postgres plus the 1.1 extension. Gate: planner caps agreed.

M1, writer + Iceberg, latest state. dlm-model, dlm-storage, dlm-parquet, dlm-ducklake (1.1 adapter, Postgres + DuckDB backends), dlm-source-iceberg, re-emitted position deletes and DVs, tiers 1–3 validation. Regression tests for every iceberg_to_ducklake bug listed above. Gate: the Iceberg spec test tables plus 3 real tables pass parity.

M2, Delta and Hive. Kernel-based reader (column mapping, DVs), Glue/HMS discovery, Hive reader with drift checks, rewrite path via embedded DuckDB. Gate: delta2ducklake's fixture set (table-with-dv-small, dv-with-columnmapping, table-with-columnmapping-mode-id and others) passes parity.

M3, history and refs. Timeline merge, since/squash/full, Delta history, ledger refs, tier 4 validation, the 1.0 adapter.

M4, Hudi and equality deletes. hudi-rs reader, .hoodie/.schema bindings, MOR routing, equality-delete resolver with a second-reader check.

M5, incremental sync and guard. load_since, watermarks, guard watch, cutover workflow. 2.0 adapter (tags, then branches) once upstream releases it.

### Upstream contributions to duckdb/ducklake

Fix #1: read name-mapped is_partition values from ducklake_file_partition_value when the path has no k=v segment (ducklake_multi_file_reader.cpp MapColumns). This unblocks metadata-only Delta and Hive tables with non-Hive layouts.

Fix #2: have the Puffin reader select blobs by referenced-data-file when no ducklake-snapshot-id is present, instead of ORing them all. Engine-written Iceberg DVs could then be registered as they are.

Fix #3: a persisted external marker on data files. Compaction, expire and cleanup skip such files until a ducklake_release_files call.
Each fix is small and self-contained with a sqllogictest. The migrator works without them. They widen the metadata-only path and harden ownership.

## Source files read
Shallow clones of each default branch, as of 2026-12-06.
Repository (commit)
Files drawn from
duckdb/ducklake (c4c50e7, 2026-11-27)
src/storage/ducklake_metadata_manager.cpp (table DDL, GetNextColumnId, file visibility), src/metadata_manager/ducklake_metadata_manager_v1_1.cpp, ..._v2_0.cpp, src/common/ducklake_version.cpp, src/functions/ducklake_add_data_files.cpp, src/storage/ducklake_multi_file_reader.cpp, src/storage/ducklake_delete_filter.cpp, src/storage/ducklake_puffin.cpp, src/storage/ducklake_transaction.cpp, src/functions/ducklake_compaction_functions.cpp, src/functions/ducklake_options.cpp, src/functions/ducklake_snapshot_tags.cpp, src/rest/rest_api.md, test/sql/branches/, test/sql/add_files/
duckdb/duckdb-iceberg (d44753f, 2026-12-04)
src/function/ducklake/iceberg_to_ducklake.cpp, ducklake_column.cpp, ducklake_data_file.cpp, ducklake_delete_file.cpp, ducklake_snapshot.cpp, ducklake_partition_column.cpp
bmsuisse/delta2ducklake (6ba7ae1, 2026-07-23)
docs/IMPLEMENTATION.md, src/delta2ducklake/ducklake/writer.py, delta/deletion_vector.py, delta/state.py, delta/stats.py
apache/incubator-xtable (51180af, 2026-12-05)
xtable-api/.../spi/extractor/ConversionSource.java, spi/sync/ConversionTarget.java, spi/sync/TableFormatSync.java, model/InternalTable.java, InternalSnapshot.java, TableChange.java, storage/InternalDataFile.java, metadata/TableSyncMetadata.java, xtable-core/.../delta/DeltaConversionSource.java, hudi/HudiDataFileExtractor.java, conversion/ConversionController.java
delta-io/delta-kernel-rs (d7e2a54, 0.31.0)
kernel/src/scan/mod.rs, scan/state.rs (ScanFile, DvInfo), commit_range/mod.rs, incremental_scan/mod.rs, snapshot/mod.rs, kernel/Cargo.toml
apache/hudi-rs (55b5ef3, 0.7.0-dev)
crates/core/src/table/mod.rs (get_file_slices), table/validation.rs, file_group/file_slice.rs, timeline/mod.rs, schema/history.rs, config/read_options.rs
apache/iceberg-rust (ea17ba2, 0.10.1)
crates/iceberg/src/spec/manifest/entry.rs, spec/manifest/data_file.rs, spec/name_mapping/, delete_file_index.rs, delete_vector.rs, puffin/
The research report this design answers: Migrating data lakes to DuckLake. PR states for ducklake #1851 and #1968 couldn't be checked through the GitHub API from here. The code on main shows tags working and branches scaffolded but refused.
