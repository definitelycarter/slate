//! Logical export / import: a manifest-driven, backend-neutral dump and reload.
//!
//! Where [`Database::backup`](crate::Database::backup) copies a backend's *native*
//! files (a RocksDB checkpoint, a redb file copy) and can only be restored by the
//! same backend, a *logical* dump is **catalog + document streams** in the native
//! BSON representation — portable across backends. It is the format for
//! cross-backend migration (redb → RocksDB), dev seeding, and recovery when a
//! physical file is suspect.
//!
//! ## On-disk layout
//!
//! ```text
//! dump/
//!   manifest.bson   ← collection defs: key paths, every index with its options,
//!                     the validator / trigger / UDF bindings, and the name of
//!                     each collection's stream file
//!   0001.bson       ← one document stream per collection, named by the
//!   0002.bson         manifest (`0001.bson`, `0002.bson`, … in manifest order)
//! ```
//!
//! Stream file names are generated, never derived from the column-family or
//! collection name. Those names are not restricted, so a derived name could
//! collide (cf `a.b` + collection `c` and cf `a` + collection `b.c`) or leave
//! the dump directory (a collection named `/../x`). Import checks every stream
//! name the manifest gives it before touching the database: each must be a
//! plain file name inside the dump directory, and no two may name the same file
//! (the same name, or two names the file system stores as one file).
//!
//! ## Links are never followed
//!
//! The manifest and every stream file must be regular files: import refuses a
//! symbolic link (or any other special file) in their place, so a planted link
//! cannot make it read from outside the dump directory. Export removes whatever
//! entry already has a file's name and creates the file afresh, failing if
//! something appears there in between, so it never writes through a link or into
//! a file shared by a hard link.
//!
//! A document-stream file is the concatenation of each document's raw BSON bytes.
//! BSON is self-framing — its first four little-endian bytes are the document's
//! total length — so a reader streams document-by-document without a separate
//! framing format, and a writer never has to materialize the whole collection.
//!
//! ## Indexes are rebuilt, not dumped
//!
//! The manifest records every index definition — secondary indexes with their
//! component fields and uniqueness, vector indexes with their dimensionality,
//! metric and element width — but index entries are never written to the dump.
//! On import the collection is recreated with its index definitions and the
//! documents are re-inserted, so the engine builds correctly encoded index entries for the *target* backend's current encoding version —
//! the same "records are the source of truth" rebuild the index-encoding
//! migration and [`repair`](crate::Database::repair) already rely on. That keeps
//! the dump small and means an import can never carry stale index encodings.
//!
//! ## Bindings are recreated by name
//!
//! Validator, trigger and UDF bindings are stored as `(name, native function
//! name)` pairs — the same symbol table `validators().list()` etc. return. Native
//! code never travels in a dump: the importing process must register the same
//! functions (`DatabaseBuilder::with_validator` / `with_trigger` / `with_udf`).
//! A binding whose target is not registered is still recreated, exactly like
//! binding to an unregistered function by hand — it is reported by
//! [`Database::dangling_bindings`](crate::Database::dangling_bindings) and a
//! dangling validator or trigger blocks writes to its collection (fail-safe).
//!
//! Bindings are recreated after the collection's documents are loaded, and take
//! effect from the next transaction: the dumped documents are restored as data,
//! so validators do not re-judge them and triggers do not re-fire.
//!
//! ## Format versions
//!
//! Version 4 (current) carries the full definition above, including each
//! collection's stream file name and whether each unique index is sparse.
//! Version 3 was the same without the sparse flag, and imports with every index
//! non-sparse (no index could be sparse then). Version 2 also named every
//! stream `<cf>.<collection>.bson`; version 1 also recorded only index
//! identities plus the unique subset, and no vector indexes or bindings. Both
//! still import: each stream name is derived with the old rule, and each v1
//! identity is split back into its component fields. Import refuses an old
//! manifest whose derived names collide or would leave the dump directory,
//! because that dump cannot have stored each collection's documents
//! separately.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};
use slate_engine::{Catalog, EngineError, VectorIndexSpec};
use slate_store::Store;

use crate::Database;
use crate::error::DbError;
use crate::v2::{
    IndexOptions, TriggerFunction, UdfFunction, ValidatorFunction, VectorIndexOptions,
};

/// File name of the manifest within a dump directory.
const MANIFEST_FILE: &str = "manifest.bson";

/// Extension of a document-stream file.
const STREAM_EXTENSION: &str = "bson";

/// Documents per `insert`/`upsert` batch on import. Bounds peak memory so a
/// multi-GB dump reloads without ever being fully resident.
const IMPORT_BATCH: usize = 1000;

/// How an import resolves a dumped document that collides with the target
/// collection: its primary key is already there (an equal number of another type
/// counts), or a unique index already holds one of its values for another
/// document. Defaults to
/// [`Error`](OnCollision::Error).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnCollision {
    /// Abort the import (the whole transaction rolls back) on the first
    /// collision of either kind. The default: an import into a fresh database
    /// can only hit this on a genuinely duplicated dump.
    #[default]
    Error,
    /// Replace the document with the same primary key (`upsert`), which keeps
    /// the key as it was stored. A unique
    /// index value held by a *different* document is not replaced: it aborts
    /// the import with [`DbError::UniqueViolation`], like `Error`.
    Overwrite,
    /// Keep what is there and skip the dumped document, on a primary-key or a
    /// unique-index collision. A skipped document is checked before anything
    /// runs for it, so it fires no trigger and writes nothing.
    Skip,
}

/// Options for [`Database::export`].
#[derive(Debug, Clone, Default)]
pub struct ExportOptions {
    /// Export only this `(cf, collection)`; `None` dumps the whole database.
    pub only: Option<(String, String)>,
}

/// Options for [`Database::import`].
///
/// The default imports every collection ([`only`](Self::only) `None`) and errors
/// on the first collision ([`OnCollision::Error`]).
#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    /// Import only this collection (by name); `None` imports every collection in
    /// the manifest.
    pub only: Option<String>,
    /// Collision behavior when a document's primary key or a unique-index
    /// value is already taken.
    pub on_collision: OnCollision,
}

/// Outcome of an [`export`](Database::export): which collections were dumped and
/// how many documents each contributed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportReport {
    /// `(cf, collection, document_count)` for every collection written.
    pub collections: Vec<(String, String, u64)>,
}

impl ExportReport {
    /// Total documents written across every collection.
    pub fn total_documents(&self) -> u64 {
        self.collections.iter().map(|(_, _, n)| *n).sum()
    }
}

/// Outcome of an [`import`](Database::import).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportReport {
    /// `(cf, collection, documents_loaded)` for every collection read. With
    /// [`OnCollision::Skip`] the count is documents *actually inserted*, not the
    /// number present in the dump.
    pub collections: Vec<(String, String, u64)>,
}

impl ImportReport {
    /// Total documents loaded across every collection.
    pub fn total_documents(&self) -> u64 {
        self.collections.iter().map(|(_, _, n)| *n).sum()
    }
}

/// One collection's full definition in the manifest. Everything import needs to
/// recreate the collection before reloading its documents: its key paths, every
/// index with its options, its validator / trigger / UDF bindings, and the file
/// its documents are streamed to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CollectionDef {
    pub cf: String,
    pub name: String,
    /// The document-stream file, relative to the dump directory. Export
    /// generates it (`0001.bson`, … in manifest order); import requires a plain
    /// file name, unique within the manifest.
    pub file: String,
    pub pk_path: String,
    pub ttl_path: String,
    /// Every secondary index, single-field or compound (including the TTL
    /// path's index).
    pub indexes: Vec<IndexDef>,
    /// Every flat vector index, with its dimensionality, metric and element
    /// width.
    pub vector_indexes: Vec<VectorIndexSpec>,
    /// Validator bindings.
    pub validators: Vec<BindingDef>,
    /// Trigger bindings.
    pub triggers: Vec<BindingDef>,
    /// UDF bindings (`udf.<name>` → native function).
    pub functions: Vec<BindingDef>,
}

/// A secondary index definition: its component fields (one for a single-field
/// index, several for a compound one, in key order), whether it is unique, and
/// whether a unique index is sparse.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    pub fields: Vec<String>,
    pub unique: bool,
    /// See [`IndexOptions::sparse`]. Absent from manifests before version 4,
    /// which read it as `false`.
    #[serde(default)]
    pub sparse: bool,
}

/// A native binding: the binding's `name` and the native function it targets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindingDef {
    pub name: String,
    pub func: String,
}

impl BindingDef {
    fn from_pairs(pairs: Vec<(String, String)>) -> Vec<Self> {
        pairs
            .into_iter()
            .map(|(name, func)| Self { name, func })
            .collect()
    }
}

/// The catalog half of a dump: every collection's definition. Serialized to
/// `manifest.bson`. Versioned so a format change is detected rather than
/// misread; see the module docs for what each version carries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// Format version. Bumped only on an incompatible layout change.
    pub version: u32,
    pub collections: Vec<CollectionDef>,
}

/// Current manifest format version.
const MANIFEST_VERSION: u32 = 4;

/// The version-2 manifest: the full collection definition, but no stream file
/// name (it was derived as `<cf>.<collection>.bson`). Read-only — kept so older
/// dumps still import.
#[derive(Debug, Deserialize)]
struct ManifestV2 {
    collections: Vec<CollectionDefV2>,
}

#[derive(Debug, Deserialize)]
struct CollectionDefV2 {
    cf: String,
    name: String,
    pk_path: String,
    ttl_path: String,
    indexes: Vec<IndexDef>,
    vector_indexes: Vec<VectorIndexSpec>,
    validators: Vec<BindingDef>,
    triggers: Vec<BindingDef>,
    functions: Vec<BindingDef>,
}

impl From<CollectionDefV2> for CollectionDef {
    fn from(v2: CollectionDefV2) -> Self {
        let file = legacy_stream_file_name(&v2.cf, &v2.name);
        CollectionDef {
            cf: v2.cf,
            name: v2.name,
            file,
            pk_path: v2.pk_path,
            ttl_path: v2.ttl_path,
            indexes: v2.indexes,
            vector_indexes: v2.vector_indexes,
            validators: v2.validators,
            triggers: v2.triggers,
            functions: v2.functions,
        }
    }
}

/// The version-1 manifest: index identities (compound ones joined with
/// `\x01`) plus the unique subset, and nothing else. Read-only — kept so older
/// dumps still import.
#[derive(Debug, Deserialize)]
struct ManifestV1 {
    collections: Vec<CollectionDefV1>,
}

#[derive(Debug, Deserialize)]
struct CollectionDefV1 {
    cf: String,
    name: String,
    pk_path: String,
    ttl_path: String,
    indexes: Vec<String>,
    unique_indexes: Vec<String>,
}

impl From<CollectionDefV1> for CollectionDef {
    fn from(v1: CollectionDefV1) -> Self {
        let unique: HashSet<&str> = v1.unique_indexes.iter().map(String::as_str).collect();
        let indexes = v1
            .indexes
            .iter()
            .map(|identity| IndexDef {
                fields: slate_engine::split_index_fields(identity),
                unique: unique.contains(identity.as_str()),
                sparse: false,
            })
            .collect();
        let file = legacy_stream_file_name(&v1.cf, &v1.name);
        CollectionDef {
            cf: v1.cf,
            name: v1.name,
            file,
            pk_path: v1.pk_path,
            ttl_path: v1.ttl_path,
            indexes,
            vector_indexes: Vec::new(),
            validators: Vec::new(),
            triggers: Vec::new(),
            functions: Vec::new(),
        }
    }
}

/// Just the `version` field, decoded first to pick the layout to read.
#[derive(Deserialize)]
struct VersionProbe {
    version: u32,
}

impl Manifest {
    /// Read and decode a manifest from `dir/manifest.bson`, upgrading an older
    /// format version to the current in-memory shape, and check that every
    /// stream file it names is safe to open (see [`check_stream_files`]).
    fn read(dir: &Path) -> Result<Self, DbError> {
        let manifest = Self::decode(dir)?;
        check_stream_files(dir, &manifest.collections)?;
        Ok(manifest)
    }

    /// Decode `dir/manifest.bson` without checking its stream file names.
    fn decode(dir: &Path) -> Result<Self, DbError> {
        let path = dir.join(MANIFEST_FILE);
        let mut bytes = Vec::new();
        open_regular_file(&path)?
            .read_to_end(&mut bytes)
            .map_err(|e| {
                DbError::InvalidDocument(format!("cannot read {}: {e}", path.display()))
            })?;
        let malformed =
            |e: bson::error::Error| DbError::InvalidDocument(format!("malformed manifest: {e}"));
        // The version probe skips unknown fields, but skipping recurses too.
        let raw = bson::RawDocument::from_bytes(&bytes).map_err(malformed)?;
        slate_rawbson::check_depth(raw)
            .map_err(|e| DbError::InvalidDocument(format!("malformed manifest: {e}")))?;
        let probe: VersionProbe = bson::deserialize_from_slice(&bytes).map_err(malformed)?;
        match probe.version {
            // Version 3 lacks only `IndexDef::sparse`, which defaults to false.
            3 | MANIFEST_VERSION => {
                let manifest: Manifest = bson::deserialize_from_slice(&bytes).map_err(malformed)?;
                Ok(Manifest {
                    version: MANIFEST_VERSION,
                    collections: manifest.collections,
                })
            }
            2 => {
                let v2: ManifestV2 = bson::deserialize_from_slice(&bytes).map_err(malformed)?;
                Ok(Manifest {
                    version: MANIFEST_VERSION,
                    collections: v2
                        .collections
                        .into_iter()
                        .map(CollectionDef::from)
                        .collect(),
                })
            }
            1 => {
                let v1: ManifestV1 = bson::deserialize_from_slice(&bytes).map_err(malformed)?;
                Ok(Manifest {
                    version: MANIFEST_VERSION,
                    collections: v1
                        .collections
                        .into_iter()
                        .map(CollectionDef::from)
                        .collect(),
                })
            }
            other => Err(DbError::InvalidDocument(format!(
                "unsupported dump format version {other} (expected 1 to {MANIFEST_VERSION})"
            ))),
        }
    }

    /// Serialize and write the manifest to `dir/manifest.bson`.
    fn write(&self, dir: &Path) -> Result<(), DbError> {
        let bytes = bson::serialize_to_vec(self)?;
        let path = dir.join(MANIFEST_FILE);
        create_fresh_file(&path)
            .and_then(|mut f| f.write_all(&bytes))
            .map_err(|e| {
                DbError::InvalidDocument(format!("cannot write {}: {e}", path.display()))
            })?;
        Ok(())
    }
}

/// The generated document-stream file name for the collection at `position`
/// (0-based) in the manifest: `0001.bson`, `0002.bson`, …. Made of digits only,
/// so it is always a plain file name and never collides with another position's.
fn stream_file_name(position: usize) -> String {
    format!("{:04}.{STREAM_EXTENSION}", position + 1)
}

/// The stream file name a version 1 or 2 dump used: `<cf>.<collection>.bson`.
/// Only for reading those dumps; [`check_stream_files`] refuses the ones that
/// collide or leave the dump directory.
fn legacy_stream_file_name(cf: &str, collection: &str) -> String {
    format!("{cf}.{collection}.{STREAM_EXTENSION}")
}

/// Check every stream file a manifest in `dir` names before import opens any of
/// them.
///
/// Each name must be a single plain path component — not empty, not `.` or
/// `..`, and with no `/`, `\\` or NUL — so the file is inside the dump
/// directory. A stream file that exists must be a regular file, not a symbolic
/// link or other special file. No two collections may name the same file, and
/// none may name the manifest: not the same name, and not two names the file
/// system stores as one file (`A.bson` and `a.bson` on a case-insensitive file
/// system, or two hard links). On unix that is decided by file identity
/// (device and inode), so `A.bson` and `a.bson` that really are two files on a
/// case-sensitive file system are fine; elsewhere names are compared without
/// case. Any of these means the dump cannot have stored each collection's
/// documents separately, or would read from outside it, so import refuses it
/// rather than load the wrong documents.
///
/// A stream file that does not exist is left for the import to report when it
/// opens it, so a dump missing a collection that is not imported still loads.
fn check_stream_files(dir: &Path, defs: &[CollectionDef]) -> Result<(), DbError> {
    let shared = |file: &str, first: &str, second: &CollectionDef| {
        DbError::InvalidDocument(format!(
            "dump stream file {file:?} for collection {:?} in column family {:?} is the \
             same file as {first}; the dump cannot hold both",
            second.name, second.cf
        ))
    };
    let describe = |def: &CollectionDef| {
        format!(
            "the stream of collection {:?} in column family {:?}",
            def.name, def.cf
        )
    };

    // By exact name, then by what the file system stores.
    let mut names: HashMap<&str, &CollectionDef> = HashMap::with_capacity(defs.len());
    let mut files: HashMap<FileIdentity, Option<&CollectionDef>> =
        HashMap::with_capacity(defs.len() + 1);
    if let Some(meta) = regular_file_metadata(&dir.join(MANIFEST_FILE))? {
        files.insert(file_identity(MANIFEST_FILE, &meta), None);
    }
    for def in defs {
        if !is_plain_file_name(&def.file) {
            return Err(DbError::InvalidDocument(format!(
                "dump stream file {:?} for collection {:?} in column family {:?} is not a \
                 plain file name inside the dump directory",
                def.file, def.name, def.cf
            )));
        }
        if def.file == MANIFEST_FILE {
            return Err(shared(&def.file, "the manifest", def));
        }
        if let Some(other) = names.insert(&def.file, def) {
            return Err(shared(&def.file, &describe(other), def));
        }
        let Some(meta) = regular_file_metadata(&dir.join(&def.file))? else {
            continue;
        };
        match files.insert(file_identity(&def.file, &meta), Some(def)) {
            None => {}
            Some(None) => return Err(shared(&def.file, "the manifest", def)),
            Some(Some(other)) => return Err(shared(&def.file, &describe(other), def)),
        }
    }
    Ok(())
}

/// What makes two directory entries one file. On unix, the device and inode.
#[cfg(unix)]
type FileIdentity = (u64, u64);

/// What makes two directory entries one file. Without inode numbers, the name
/// compared without case, as the default Windows file system stores it.
#[cfg(not(unix))]
type FileIdentity = String;

#[cfg(unix)]
fn file_identity(_name: &str, meta: &std::fs::Metadata) -> FileIdentity {
    use std::os::unix::fs::MetadataExt;
    (meta.dev(), meta.ino())
}

#[cfg(not(unix))]
fn file_identity(name: &str, _meta: &std::fs::Metadata) -> FileIdentity {
    name.to_lowercase()
}

/// The metadata of the regular file at `path`, read without following a link;
/// `None` if nothing is there. A symbolic link or any other non-regular entry
/// is an error, so a dump cannot point import at a file outside it.
fn regular_file_metadata(path: &Path) -> Result<Option<std::fs::Metadata>, DbError> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok(Some(meta)),
        Ok(_) => Err(DbError::InvalidDocument(format!(
            "{} is not a regular file; a dump file is never read through a link",
            path.display()
        ))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(DbError::InvalidDocument(format!(
            "cannot read {}: {e}",
            path.display()
        ))),
    }
}

/// Open the regular file at `path` for reading, never through a link: the
/// entry must be a regular file ([`regular_file_metadata`]), and on unix the
/// opened file must be that same file, so a link swapped in between the check
/// and the open is refused too.
fn open_regular_file(path: &Path) -> Result<File, DbError> {
    let Some(expected) = regular_file_metadata(path)? else {
        return Err(DbError::InvalidDocument(format!(
            "cannot open {}: no such file",
            path.display()
        )));
    };
    let file = File::open(path)
        .map_err(|e| DbError::InvalidDocument(format!("cannot open {}: {e}", path.display())))?;
    #[cfg(unix)]
    {
        let opened = file.metadata().map_err(|e| {
            DbError::InvalidDocument(format!("cannot read {}: {e}", path.display()))
        })?;
        if file_identity("", &opened) != file_identity("", &expected) {
            return Err(DbError::InvalidDocument(format!(
                "{} changed while it was being opened",
                path.display()
            )));
        }
    }
    #[cfg(not(unix))]
    let _ = expected;
    Ok(file)
}

/// Create `path` as a new, empty regular file for export, never writing
/// through what was there. Any existing entry with that name is removed first
/// (a link is removed, not its target), then the file is created with
/// `create_new`, which fails rather than follow a link that appeared in
/// between. Creating over the old entry instead (`File::create`) would follow a
/// planted link out of the dump directory, and would truncate a file shared by
/// a hard link with one outside it.
fn create_fresh_file(path: &Path) -> std::io::Result<File> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
}

/// Whether `name` is one plain file-name component: joined onto a directory, it
/// names a file directly inside that directory on every platform.
fn is_plain_file_name(name: &str) -> bool {
    if name.is_empty() || name.contains(['/', '\\', '\0']) {
        return false;
    }
    let mut components = Path::new(name).components();
    matches!(
        (components.next(), components.next()),
        (Some(Component::Normal(c)), None) if c == name
    )
}

impl<S: Store> Database<S> {
    /// Export the database (or a single collection) to a logical dump under
    /// `dir`, creating `dir` if needed.
    ///
    /// Writes `manifest.bson` (collection definitions) plus one document stream
    /// per collection, named `0001.bson`, `0002.bson`, … in manifest order (the
    /// manifest records each collection's file). Every file lands directly in
    /// `dir`, whatever the column-family and collection names. Documents are read
    /// through a single read-only transaction so the dump is a coherent snapshot,
    /// and streamed document-by-document so the whole database is never resident.
    ///
    /// The dump is backend-neutral: export from a redb `Database`,
    /// [`import`](Self::import) into a RocksDB one.
    pub fn export(
        &self,
        dir: impl AsRef<Path>,
        options: ExportOptions,
    ) -> Result<ExportReport, DbError> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir).map_err(|e| {
            DbError::InvalidDocument(format!("cannot create {}: {e}", dir.display()))
        })?;

        // One read-only transaction backs the whole export, so every collection
        // is read from the same consistent snapshot.
        let txn = self.begin(true)?;

        let targets: Vec<(String, String)> = match &options.only {
            // Clone two short collection-name strings out of the borrowed options
            // to own the single-target list (the alternative borrows `options`
            // for the loop below, which we'd rather not tie its lifetime to).
            Some((cf, name)) => vec![(cf.clone(), name.clone())],
            None => txn.list_collections()?,
        };

        let mut defs = Vec::with_capacity(targets.len());
        let mut report = Vec::with_capacity(targets.len());
        for (position, (cf, name)) in targets.iter().enumerate() {
            let def = collection_def(self, &txn, cf, name, stream_file_name(position))?;
            let count = write_collection_stream(dir, self, &txn, cf, name, &def.file)?;
            defs.push(def);
            // Clone the two name strings into the report; `cf`/`name` are
            // borrowed from `targets` and still needed by later iterations.
            report.push((cf.clone(), name.clone(), count));
        }

        let manifest = Manifest {
            version: MANIFEST_VERSION,
            collections: defs,
        };
        manifest.write(dir)?;

        // Read-only: nothing to commit, release the snapshot.
        let _ = txn.rollback();
        Ok(ExportReport {
            collections: report,
        })
    }

    /// Import a logical dump from `dir` into this database.
    ///
    /// Reads `manifest.bson` and checks the stream file it names for each
    /// collection (see the module docs); a bad name fails the import before
    /// anything is written. Then recreates each collection with its full
    /// definition (key paths, secondary / compound / unique indexes and vector
    /// indexes), then streams the dumped documents back in — the engine
    /// rebuilds correctly-encoded index entries for *this* backend as the
    /// documents land. The whole import runs in one write transaction, so any
    /// failure (a malformed stream, a collision the [`OnCollision`] mode does
    /// not skip) rolls the entire import back rather than leaving it
    /// half-applied. Finally the collection's validator, trigger and UDF
    /// bindings are recreated by name; see the module docs for how an
    /// unregistered target behaves.
    ///
    /// A collection that already exists is reused (its definition is taken as
    /// given, the manifest's is not re-applied); [`ImportOptions::on_collision`]
    /// then governs primary-key and unique-index collisions with its documents,
    /// and its validators and triggers run for each document written. Importing
    /// into a fresh database recreates everything from the manifest.
    pub fn import(
        &self,
        dir: impl AsRef<Path>,
        options: ImportOptions,
    ) -> Result<ImportReport, DbError> {
        let dir = dir.as_ref();
        let manifest = Manifest::read(dir)?;

        let txn = self.begin(false)?;
        let existing: std::collections::HashSet<(String, String)> =
            txn.list_collections()?.into_iter().collect();

        let mut report = Vec::new();
        for def in &manifest.collections {
            if let Some(only) = &options.only
                && &def.name != only
            {
                continue;
            }

            // Clone the names to build a lookup key; the `HashSet` is keyed by
            // owned `(String, String)` and `def` is borrowed and reused below.
            let created = !existing.contains(&(def.cf.clone(), def.name.clone()));
            if created {
                create_collection_from_def(self, &txn, def)?;
            }

            let count = read_collection_stream(dir, self, &txn, def, options.on_collision)?;

            // Bindings land after the documents: the dump is restored as data,
            // not re-validated or re-triggered. (They take effect from the next
            // transaction either way — the hook snapshot is frozen at `begin`.)
            if created {
                create_bindings_from_def(self, &txn, def)?;
            }
            // Clone the names into the report; `def` is borrowed from the
            // manifest and reused by the remaining iterations.
            report.push((def.cf.clone(), def.name.clone(), count));
        }

        txn.commit()?;
        Ok(ImportReport {
            collections: report,
        })
    }
}

/// Read one collection's full definition from the catalog within `txn`, with
/// `file` as its stream file name.
fn collection_def<S: Store>(
    db: &Database<S>,
    txn: &crate::database::Transaction<'_, S>,
    cf: &str,
    name: &str,
    file: String,
) -> Result<CollectionDef, DbError> {
    let handle = txn.engine_txn().collection(cf, name)?;
    let unique: HashSet<&str> = handle.unique_indexes().iter().map(String::as_str).collect();
    let sparse: HashSet<&str> = handle.sparse_indexes().iter().map(String::as_str).collect();
    let indexes = handle
        .indexes()
        .iter()
        .map(|identity| IndexDef {
            fields: slate_engine::split_index_fields(identity),
            unique: unique.contains(identity.as_str()),
            sparse: sparse.contains(identity.as_str()),
        })
        .collect();
    let collection = db.cf(cf).collection(name);
    Ok(CollectionDef {
        cf: handle.cf_name().to_string(),
        name: handle.name().to_string(),
        file,
        pk_path: handle.pk_path().to_string(),
        ttl_path: handle.ttl_path().to_string(),
        indexes,
        // The specs are owned by the catalog snapshot; the manifest needs its
        // own copy to serialize (one small struct per vector index).
        vector_indexes: handle.vector_indexes().to_vec(),
        validators: BindingDef::from_pairs(collection.validators().list(txn)?),
        triggers: BindingDef::from_pairs(collection.triggers().list(txn)?),
        functions: BindingDef::from_pairs(collection.functions().list(txn)?),
    })
}

/// Recreate a collection from its manifest definition: the collection itself,
/// then every secondary index (compound ones from their component fields,
/// unique ones as unique) and every vector index with its options. The TTL
/// path's index is auto-created by `create_collection`, so it is skipped here.
fn create_collection_from_def<S: Store>(
    db: &Database<S>,
    txn: &crate::database::Transaction<'_, S>,
    def: &CollectionDef,
) -> Result<(), DbError> {
    db.cf(&def.cf)
        .collections()
        .create(&def.name)
        .pk_path(&def.pk_path)
        .ttl_path(&def.ttl_path)
        .execute(txn)?;

    let collection = db.cf(&def.cf).collection(&def.name);
    let indexes = collection.indexes();
    for index in &def.indexes {
        // The TTL index is auto-created with the collection; don't redefine it.
        if let [field] = index.fields.as_slice()
            && field == &def.ttl_path
        {
            continue;
        }
        let options = IndexOptions {
            unique: index.unique,
            sparse: index.sparse,
        };
        indexes
            .create(index.fields.as_slice(), options)
            .execute(txn)?;
    }
    for spec in &def.vector_indexes {
        let options = VectorIndexOptions::new(spec.dims, spec.metric, spec.dtype);
        indexes.create(spec.path.as_str(), options).execute(txn)?;
    }
    Ok(())
}

/// Recreate a collection's validator, trigger and UDF bindings by name. A
/// target that isn't registered in this process is bound anyway — bindings are
/// lazy — and surfaces through `Database::dangling_bindings`.
fn create_bindings_from_def<S: Store>(
    db: &Database<S>,
    txn: &crate::database::Transaction<'_, S>,
    def: &CollectionDef,
) -> Result<(), DbError> {
    let collection = db.cf(&def.cf).collection(&def.name);
    for b in &def.validators {
        collection
            .validators()
            .create(&b.name, ValidatorFunction::from_name(&b.func))
            .execute(txn)?;
    }
    for b in &def.triggers {
        collection
            .triggers()
            .create(&b.name, TriggerFunction::from_name(&b.func))
            .execute(txn)?;
    }
    for b in &def.functions {
        collection
            .functions()
            .create(&b.name, UdfFunction::from_name(&b.func))
            .execute(txn)?;
    }
    Ok(())
}

/// Stream every document of one collection into `dir/file`, returning the
/// document count. Reads through the supplied read-only transaction (the export
/// snapshot) so the file is coherent with the manifest.
fn write_collection_stream<S: Store>(
    dir: &Path,
    db: &Database<S>,
    txn: &crate::database::Transaction<'_, S>,
    cf: &str,
    collection: &str,
    file: &str,
) -> Result<u64, DbError> {
    let path: PathBuf = dir.join(file);
    let file = create_fresh_file(&path)
        .map_err(|e| DbError::InvalidDocument(format!("cannot write {}: {e}", path.display())))?;
    let mut writer = BufWriter::new(file);

    // A full scan with no filter yields every document; iterate raw so each one
    // is written in its native BSON representation with no deserialize round-trip.
    let mut count = 0u64;
    for doc in db
        .cf(cf)
        .collection(collection)
        .find(bson::Document::new())
        .iter_raw(txn)?
    {
        let doc = doc?;
        writer.write_all(doc.as_bytes()).map_err(|e| {
            DbError::InvalidDocument(format!("cannot write {}: {e}", path.display()))
        })?;
        count += 1;
    }
    writer
        .flush()
        .map_err(|e| DbError::InvalidDocument(format!("cannot flush {}: {e}", path.display())))?;
    Ok(count)
}

/// Read a collection's document stream (`def.file`, already checked by
/// [`check_stream_files`]) and load it into the target collection within `txn`,
/// returning the number of documents loaded (for [`OnCollision::Skip`], the
/// number actually inserted). Documents are read and inserted in bounded
/// batches so a large dump never fully materializes.
fn read_collection_stream<S: Store>(
    dir: &Path,
    db: &Database<S>,
    txn: &crate::database::Transaction<'_, S>,
    def: &CollectionDef,
    on_collision: OnCollision,
) -> Result<u64, DbError> {
    let (cf, collection) = (def.cf.as_str(), def.name.as_str());
    let path = dir.join(&def.file);
    let file = open_regular_file(&path)?;
    let mut reader = DocStreamReader::new(BufReader::new(file), path);

    let mut count = 0u64;
    let mut batch: Vec<bson::RawDocumentBuf> = Vec::with_capacity(IMPORT_BATCH);
    while let Some(doc) = reader.next_doc()? {
        batch.push(doc);
        if batch.len() >= IMPORT_BATCH {
            count += flush_batch(db, txn, cf, collection, &mut batch, on_collision)?;
        }
    }
    count += flush_batch(db, txn, cf, collection, &mut batch, on_collision)?;
    Ok(count)
}

/// Apply one batch of documents under the chosen collision policy and clear it,
/// returning how many were loaded.
fn flush_batch<S: Store>(
    db: &Database<S>,
    txn: &crate::database::Transaction<'_, S>,
    cf: &str,
    collection: &str,
    batch: &mut Vec<bson::RawDocumentBuf>,
    on_collision: OnCollision,
) -> Result<u64, DbError> {
    if batch.is_empty() {
        return Ok(0);
    }
    let loaded = match on_collision {
        // Plain insert: a pre-existing `_id` surfaces as `DuplicateKey`, which
        // aborts the whole import (the transaction is dropped uncommitted).
        OnCollision::Error => {
            db.cf(cf)
                .collection(collection)
                .insert_many(batch.drain(..))
                .execute(txn)?
                .affected
        }
        // Replace whatever is there.
        OnCollision::Overwrite => {
            db.cf(cf)
                .collection(collection)
                .upsert_many(batch.drain(..))
                .execute(txn)?
                .affected
        }
        // Insert only the documents that collide with nothing: no live
        // document with the same primary key, and no unique-index value
        // another document holds. Each is checked before it is written, so a
        // skipped document runs no trigger and writes nothing. One at a time,
        // so a skipped document (or an earlier one in the batch whose value it
        // repeats) is judged against everything inserted so far.
        OnCollision::Skip => {
            let coll = db.cf(cf).collection(collection);
            let engine = txn.engine_txn();
            let handle = engine.collection(cf, collection)?;
            let mut loaded = 0u64;
            for doc in batch.drain(..) {
                let doc = with_primary_key(doc, handle.pk_path())?;
                match engine.check_insert(&handle, &doc) {
                    Ok(()) => {}
                    Err(EngineError::DuplicateKey(_) | EngineError::UniqueViolation { .. }) => {
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                }
                // Anything that fails now — a validator, a trigger, or a
                // trigger's write that took the slot after the check — aborts
                // the import, which rolls back with the transaction.
                loaded += coll.insert_one(doc).execute(txn)?.affected;
            }
            loaded
        }
    };
    Ok(loaded)
}

/// `doc` with a primary key at `pk_path`: unchanged if it has one, otherwise
/// with a new `ObjectId` appended, as an insert would add. Generating it here
/// means the collision check and the insert see the same document. (A dumped
/// document lacks the key only when the target collection already existed with
/// a different primary-key path.)
fn with_primary_key(
    mut doc: bson::RawDocumentBuf,
    pk_path: &str,
) -> Result<bson::RawDocumentBuf, DbError> {
    if doc.get(pk_path)?.is_none() {
        let key = bson::raw::CString::try_from(pk_path)
            .map_err(|e| DbError::InvalidDocument(format!("invalid pk path {pk_path:?}: {e}")))?;
        doc.append(key, bson::oid::ObjectId::new());
    }
    Ok(doc)
}

/// A streaming reader over a concatenation of raw BSON documents.
///
/// BSON is self-framing: a document's first four little-endian bytes are its
/// total byte length. The reader peels one length-prefixed document off the
/// stream at a time, so an arbitrarily large dump file is read in bounded memory.
struct DocStreamReader<R: Read> {
    reader: R,
    path: PathBuf,
}

impl<R: Read> DocStreamReader<R> {
    fn new(reader: R, path: PathBuf) -> Self {
        Self { reader, path }
    }

    /// Read the next document, or `None` at a clean end of stream.
    fn next_doc(&mut self) -> Result<Option<bson::RawDocumentBuf>, DbError> {
        // First four bytes: the document length (which includes these four).
        let mut len_buf = [0u8; 4];
        match self.reader.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => {
                return Err(DbError::InvalidDocument(format!(
                    "cannot read {}: {e}",
                    self.path.display()
                )));
            }
        }
        let len = i32::from_le_bytes(len_buf);
        if len < 5 {
            return Err(DbError::InvalidDocument(format!(
                "{}: corrupt document length {len}",
                self.path.display()
            )));
        }

        // Read the rest of the document into a buffer that begins with the length
        // prefix, so the bytes form a complete BSON document.
        let total = len as usize;
        let mut buf = vec![0u8; total];
        buf[..4].copy_from_slice(&len_buf);
        self.reader.read_exact(&mut buf[4..]).map_err(|e| {
            DbError::InvalidDocument(format!(
                "{}: truncated document (expected {total} bytes): {e}",
                self.path.display()
            ))
        })?;

        let doc = bson::RawDocumentBuf::from_bytes(buf)
            .map_err(|e| DbError::InvalidDocument(format!("{}: {e}", self.path.display())))?;
        Ok(Some(doc))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DEFAULT_CF, DatabaseBuilder};
    use bson::doc;
    use slate_store::MemoryStore;
    use std::str::FromStr;

    fn mem_db() -> Database<MemoryStore> {
        DatabaseBuilder::new().open(MemoryStore::new()).unwrap()
    }

    /// Build a populated source database with two collections, indexes (one
    /// unique), custom pk/ttl paths, and BSON-specific types (ObjectId, DateTime,
    /// Decimal128) to prove the dump is lossless.
    fn populated() -> Database<MemoryStore> {
        let db = mem_db();
        let txn = db.begin(false).unwrap();

        db.collections().create("users").execute(&txn).unwrap();
        db.collection("users")
            .indexes()
            .create("city", IndexOptions::default())
            .execute(&txn)
            .unwrap();
        db.collection("users")
            .indexes()
            .create("email", IndexOptions::unique())
            .execute(&txn)
            .unwrap();
        db.collection("users")
            .insert_many(vec![
                doc! { "_id": "1", "name": "ada", "city": "London",
                "email": "ada@x.io", "joined": bson::DateTime::from_millis(1_000),
                "oid": bson::oid::ObjectId::new(),
                "balance": bson::Decimal128::from_str("12.34").unwrap() }, // FromStr in scope
                doc! { "_id": "2", "name": "alan", "city": "London",
                "email": "alan@x.io" },
                doc! { "_id": "3", "name": "grace", "city": "York",
                "email": "grace@x.io" },
            ])
            .execute(&txn)
            .unwrap();

        // A second collection with a non-default pk/ttl path.
        db.collections()
            .create("events")
            .pk_path("key")
            .ttl_path("expires")
            .execute(&txn)
            .unwrap();
        db.collection("events")
            .insert_many(vec![
                doc! { "key": "e1", "kind": "click" },
                doc! { "key": "e2", "kind": "view" },
            ])
            .execute(&txn)
            .unwrap();

        txn.commit().unwrap();
        db
    }

    /// Gather a collection's documents into a sorted-by-id vec for comparison,
    /// independent of storage order.
    fn dump_docs<S: Store>(
        db: &Database<S>,
        cf: &str,
        collection: &str,
        pk: &str,
    ) -> Vec<bson::Document> {
        let txn = db.begin(true).unwrap();
        let mut docs: Vec<bson::Document> = db
            .cf(cf)
            .collection(collection)
            .find(doc! {})
            .iter::<bson::Document>(&txn)
            .unwrap()
            .map(|d| d.unwrap())
            .collect();
        txn.rollback().unwrap();
        docs.sort_by(|a, b| {
            let ka = a.get(pk).and_then(|v| v.as_str()).unwrap_or("");
            let kb = b.get(pk).and_then(|v| v.as_str()).unwrap_or("");
            ka.cmp(kb)
        });
        docs
    }

    #[test]
    fn round_trip_whole_db_into_fresh() {
        let src = populated();
        let dir = tempfile::tempdir().unwrap();

        let report = src.export(dir.path(), ExportOptions::default()).unwrap();
        assert_eq!(report.total_documents(), 5);

        // Import into a brand-new, empty database.
        let dst = mem_db();
        let imported = dst.import(dir.path(), ImportOptions::default()).unwrap();
        assert_eq!(imported.total_documents(), 5);

        // Documents are identical, including BSON-specific types.
        assert_eq!(
            dump_docs(&src, DEFAULT_CF, "users", "_id"),
            dump_docs(&dst, DEFAULT_CF, "users", "_id")
        );
        assert_eq!(
            dump_docs(&src, DEFAULT_CF, "events", "key"),
            dump_docs(&dst, DEFAULT_CF, "events", "key")
        );

        // Catalog is identical (pk/ttl paths and indexes), proving the manifest
        // round-trips the full definition, not just documents.
        let s_txn = src.begin(true).unwrap();
        let d_txn = dst.begin(true).unwrap();
        assert_eq!(
            src.collection("users").schema(&s_txn).unwrap(),
            dst.collection("users").schema(&d_txn).unwrap()
        );
        assert_eq!(
            src.collection("events").schema(&s_txn).unwrap(),
            dst.collection("events").schema(&d_txn).unwrap()
        );
    }

    #[test]
    fn imported_indexes_are_queryable() {
        let src = populated();
        let dir = tempfile::tempdir().unwrap();
        src.export(dir.path(), ExportOptions::default()).unwrap();

        let dst = mem_db();
        dst.import(dir.path(), ImportOptions::default()).unwrap();

        // The `city` index was rebuilt from the records on import: a query that
        // would use it returns the right rows.
        let txn = dst.begin(true).unwrap();
        let names: Vec<String> = dst
            .collection("users")
            .query("SELECT VALUE c.name FROM c WHERE c.city = 'London' ORDER BY c.name")
            .iter::<String>(&txn)
            .unwrap()
            .map(|n| n.unwrap())
            .collect();
        txn.rollback().unwrap();
        assert_eq!(names, vec!["ada".to_string(), "alan".to_string()]);
    }

    #[test]
    fn imported_unique_index_is_enforced() {
        let src = populated();
        let dir = tempfile::tempdir().unwrap();
        src.export(dir.path(), ExportOptions::default()).unwrap();

        let dst = mem_db();
        dst.import(dir.path(), ImportOptions::default()).unwrap();

        // The unique `email` index was recreated: inserting a duplicate fails.
        let txn = dst.begin(false).unwrap();
        let err = dst
            .collection("users")
            .insert_one(doc! { "_id": "99", "email": "ada@x.io" })
            .execute(&txn);
        assert!(matches!(err, Err(DbError::UniqueViolation { .. })));
        txn.rollback().unwrap();
    }

    #[test]
    fn export_single_collection() {
        let src = populated();
        let dir = tempfile::tempdir().unwrap();
        let report = src
            .export(
                dir.path(),
                ExportOptions {
                    only: Some((DEFAULT_CF.to_string(), "events".to_string())),
                },
            )
            .unwrap();
        assert_eq!(report.collections.len(), 1);
        assert_eq!(report.total_documents(), 2);

        let dst = mem_db();
        let imported = dst.import(dir.path(), ImportOptions::default()).unwrap();
        assert_eq!(imported.collections.len(), 1);
        assert_eq!(imported.total_documents(), 2);
        assert!(
            dst.list_collections()
                .unwrap()
                .iter()
                .any(|(_, n)| n == "events")
        );
        assert!(
            !dst.list_collections()
                .unwrap()
                .iter()
                .any(|(_, n)| n == "users")
        );
    }

    #[test]
    fn import_single_collection_from_full_dump() {
        let src = populated();
        let dir = tempfile::tempdir().unwrap();
        src.export(dir.path(), ExportOptions::default()).unwrap();

        // Whole-db dump, but import only `events`.
        let dst = mem_db();
        let imported = dst
            .import(
                dir.path(),
                ImportOptions {
                    only: Some("events".to_string()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(imported.collections.len(), 1);
        assert_eq!(imported.total_documents(), 2);
        assert!(
            !dst.list_collections()
                .unwrap()
                .iter()
                .any(|(_, n)| n == "users")
        );
    }

    #[test]
    fn import_collision_error_aborts() {
        let src = populated();
        let dir = tempfile::tempdir().unwrap();
        src.export(dir.path(), ExportOptions::default()).unwrap();

        // Target already holds one of the `_id`s.
        let dst = mem_db();
        {
            let txn = dst.begin(false).unwrap();
            dst.collections().create("users").execute(&txn).unwrap();
            dst.collection("users")
                .insert_one(doc! { "_id": "1", "name": "PRE" })
                .execute(&txn)
                .unwrap();
            txn.commit().unwrap();
        }

        let err = dst.import(
            dir.path(),
            ImportOptions {
                only: Some("users".to_string()),
                on_collision: OnCollision::Error,
            },
        );
        assert!(matches!(err, Err(DbError::DuplicateKey(_))));

        // The whole import rolled back: the pre-existing doc is untouched and no
        // new docs landed.
        let txn = dst.begin(true).unwrap();
        assert_eq!(
            dst.collection("users")
                .find(doc! {})
                .iter_raw(&txn)
                .unwrap()
                .count(),
            1
        );
    }

    #[test]
    fn import_collision_overwrite_replaces() {
        let src = populated();
        let dir = tempfile::tempdir().unwrap();
        src.export(dir.path(), ExportOptions::default()).unwrap();

        let dst = mem_db();
        {
            let txn = dst.begin(false).unwrap();
            dst.collections().create("users").execute(&txn).unwrap();
            dst.collection("users")
                .insert_one(doc! { "_id": "1", "name": "PRE" })
                .execute(&txn)
                .unwrap();
            txn.commit().unwrap();
        }

        dst.import(
            dir.path(),
            ImportOptions {
                only: Some("users".to_string()),
                on_collision: OnCollision::Overwrite,
            },
        )
        .unwrap();

        // `_id` "1" now holds the dumped document (name "ada"), not "PRE".
        let txn = dst.begin(true).unwrap();
        let name: Vec<String> = dst
            .collection("users")
            .query("SELECT VALUE c.name FROM c WHERE c._id = '1'")
            .iter::<String>(&txn)
            .unwrap()
            .map(|n| n.unwrap())
            .collect();
        txn.rollback().unwrap();
        assert_eq!(name, vec!["ada".to_string()]);
    }

    #[test]
    fn import_collision_skip_keeps_existing() {
        let src = populated();
        let dir = tempfile::tempdir().unwrap();
        src.export(dir.path(), ExportOptions::default()).unwrap();

        let dst = mem_db();
        {
            let txn = dst.begin(false).unwrap();
            dst.collections().create("users").execute(&txn).unwrap();
            dst.collection("users")
                .insert_one(doc! { "_id": "1", "name": "PRE" })
                .execute(&txn)
                .unwrap();
            txn.commit().unwrap();
        }

        let report = dst
            .import(
                dir.path(),
                ImportOptions {
                    only: Some("users".to_string()),
                    on_collision: OnCollision::Skip,
                },
            )
            .unwrap();
        // Two of three dumped users were new ("2","3"); "1" was skipped.
        assert_eq!(report.total_documents(), 2);

        let txn = dst.begin(true).unwrap();
        let name: Vec<String> = dst
            .collection("users")
            .query("SELECT VALUE c.name FROM c WHERE c._id = '1'")
            .iter::<String>(&txn)
            .unwrap()
            .map(|n| n.unwrap())
            .collect();
        assert_eq!(
            dst.collection("users")
                .find(doc! {})
                .iter_raw(&txn)
                .unwrap()
                .count(),
            3
        );
        txn.rollback().unwrap();
        assert_eq!(name, vec!["PRE".to_string()]);
    }

    #[test]
    fn import_rejects_bad_manifest_version() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = Manifest {
            version: 999,
            collections: Vec::new(),
        };
        let bytes = bson::serialize_to_vec(&manifest).unwrap();
        std::fs::write(dir.path().join(MANIFEST_FILE), bytes).unwrap();

        let dst = mem_db();
        let err = dst.import(dir.path(), ImportOptions::default());
        assert!(matches!(err, Err(DbError::InvalidDocument(_))));
    }

    #[test]
    fn imports_a_version_1_manifest() {
        // A dump written before the format carried index options and bindings:
        // index identities (a compound one joined with `\x01`) plus the unique
        // subset. It must still import, with the compound identity split back
        // into its components.
        let dir = tempfile::tempdir().unwrap();
        let compound = crate::join_index_fields(&["org".to_string(), "handle".to_string()]);
        let manifest = doc! {
            "version": 1,
            "collections": [{
                "cf": DEFAULT_CF, "name": "people", "pk_path": "_id", "ttl_path": "ttl",
                "indexes": ["ttl", "city", compound.as_str()],
                "unique_indexes": [compound.as_str()],
            }],
        };
        std::fs::write(
            dir.path().join(MANIFEST_FILE),
            bson::serialize_to_vec(&manifest).unwrap(),
        )
        .unwrap();
        let mut stream = Vec::new();
        for d in [
            doc! { "_id": "1", "city": "London", "org": "o1", "handle": "ada" },
            doc! { "_id": "2", "city": "York", "org": "o2", "handle": "ada" },
        ] {
            stream.extend(bson::serialize_to_vec(&d).unwrap());
        }
        std::fs::write(
            dir.path()
                .join(legacy_stream_file_name(DEFAULT_CF, "people")),
            stream,
        )
        .unwrap();

        let dst = mem_db();
        let report = dst.import(dir.path(), ImportOptions::default()).unwrap();
        assert_eq!(report.total_documents(), 2);

        let txn = dst.begin(false).unwrap();
        let schema = dst.collection("people").schema(&txn).unwrap();
        assert_eq!(schema.indexes.len(), 3);
        assert_eq!(schema.unique_indexes, vec![compound.clone()]);
        let plan = dst
            .collection("people")
            .query("SELECT VALUE c._id FROM c WHERE c.org = 'o1' AND c.handle = 'ada'")
            .explain(&txn)
            .unwrap();
        assert!(plan.contains("CompoundIndexScan"), "{plan}");
        let err = dst
            .collection("people")
            .insert_one(doc! { "_id": "3", "org": "o1", "handle": "ada" })
            .execute(&txn);
        assert!(matches!(err, Err(DbError::UniqueViolation { .. })));
        txn.rollback().unwrap();

        // Re-exporting writes the current version (read the raw field: `read`
        // would report an upgraded v1 as current too).
        let out = tempfile::tempdir().unwrap();
        dst.export(out.path(), ExportOptions::default()).unwrap();
        let bytes = std::fs::read(out.path().join(MANIFEST_FILE)).unwrap();
        let probe: VersionProbe = bson::deserialize_from_slice(&bytes).unwrap();
        assert_eq!(probe.version, MANIFEST_VERSION);
    }

    #[test]
    fn empty_collection_round_trips() {
        let src = mem_db();
        {
            let txn = src.begin(false).unwrap();
            src.collections().create("empty").execute(&txn).unwrap();
            txn.commit().unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let report = src.export(dir.path(), ExportOptions::default()).unwrap();
        assert_eq!(report.total_documents(), 0);

        let dst = mem_db();
        dst.import(dir.path(), ImportOptions::default()).unwrap();
        assert!(
            dst.list_collections()
                .unwrap()
                .iter()
                .any(|(_, n)| n == "empty")
        );
        let txn = dst.begin(true).unwrap();
        assert_eq!(
            dst.collection("empty")
                .find(doc! {})
                .iter_raw(&txn)
                .unwrap()
                .count(),
            0
        );
    }

    /// Create `cf`/`name` and insert `docs`, in its own committed transaction.
    fn create_with<S: Store>(db: &Database<S>, cf: &str, name: &str, docs: Vec<bson::Document>) {
        let txn = db.begin(false).unwrap();
        db.cf(cf).collections().create(name).execute(&txn).unwrap();
        if !docs.is_empty() {
            db.cf(cf)
                .collection(name)
                .insert_many(docs)
                .execute(&txn)
                .unwrap();
        }
        txn.commit().unwrap();
    }

    /// A version-2 collection definition with no indexes or bindings.
    fn v2_def(cf: &str, name: &str) -> bson::Document {
        doc! {
            "cf": cf, "name": name, "pk_path": "_id", "ttl_path": "ttl",
            "indexes": [], "vector_indexes": [],
            "validators": [], "triggers": [], "functions": [],
        }
    }

    fn write_manifest_doc(dir: &Path, manifest: &bson::Document) {
        std::fs::write(
            dir.join(MANIFEST_FILE),
            bson::serialize_to_vec(manifest).unwrap(),
        )
        .unwrap();
    }

    fn write_stream(path: &Path, docs: &[bson::Document]) {
        let mut stream = Vec::new();
        for d in docs {
            stream.extend(bson::serialize_to_vec(d).unwrap());
        }
        std::fs::write(path, stream).unwrap();
    }

    /// Assert an import was refused as a dump with a bad stream file name and
    /// created nothing.
    fn assert_refused_without_writes(dst: &Database<MemoryStore>, dir: &Path) {
        assert_refused_with(dst, dir, "dump stream file");
    }

    /// Assert an import was refused as an invalid dump, with `needle` in the
    /// message, and created nothing.
    fn assert_refused_with(dst: &Database<MemoryStore>, dir: &Path, needle: &str) {
        let err = dst.import(dir, ImportOptions::default());
        assert!(
            matches!(&err, Err(DbError::InvalidDocument(m)) if m.contains(needle)),
            "{err:?}"
        );
        assert!(dst.list_collections().unwrap().is_empty());
    }

    #[test]
    fn names_whose_legacy_files_collide_round_trip_separately() {
        // cf `a.b` + collection `c` and cf `a` + collection `b.c` both derived
        // `a.b.c.bson` under the version-2 rule; each must keep its own docs.
        let src = mem_db();
        create_with(&src, "a.b", "c", vec![doc! { "_id": 1, "from": "a.b/c" }]);
        create_with(&src, "a", "b.c", vec![doc! { "_id": 1, "from": "a/b.c" }]);
        let dir = tempfile::tempdir().unwrap();
        src.export(dir.path(), ExportOptions::default()).unwrap();

        let dst = mem_db();
        dst.import(dir.path(), ImportOptions::default()).unwrap();
        for (cf, name, from) in [("a.b", "c", "a.b/c"), ("a", "b.c", "a/b.c")] {
            let txn = dst.begin(true).unwrap();
            let docs: Vec<bson::Document> = dst
                .cf(cf)
                .collection(name)
                .find(doc! {})
                .iter::<bson::Document>(&txn)
                .unwrap()
                .map(|d| d.unwrap())
                .collect();
            assert_eq!(docs, vec![doc! { "_id": 1, "from": from }], "{cf}/{name}");
        }
    }

    #[test]
    fn export_writes_only_inside_the_dump_dir() {
        // Cf `.` + collection `/../escaped` derived `<dump>/./../escaped.bson`,
        // a file beside the dump directory.
        let src = mem_db();
        create_with(&src, ".", "/../escaped", vec![doc! { "_id": 1, "v": "x" }]);
        let outer = tempfile::tempdir().unwrap();
        let dump = outer.path().join("dump");
        src.export(&dump, ExportOptions::default()).unwrap();

        let outside: Vec<_> = std::fs::read_dir(outer.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(outside, vec![std::ffi::OsString::from("dump")]);
        let mut inside: Vec<_> = std::fs::read_dir(&dump)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        inside.sort();
        assert_eq!(
            inside,
            vec!["0001.bson".to_string(), MANIFEST_FILE.to_string()]
        );

        // And the dump still round-trips.
        let dst = mem_db();
        let report = dst.import(&dump, ImportOptions::default()).unwrap();
        assert_eq!(report.total_documents(), 1);
    }

    #[test]
    fn export_names_streams_in_manifest_order() {
        let src = populated();
        let dir = tempfile::tempdir().unwrap();
        src.export(dir.path(), ExportOptions::default()).unwrap();
        let bytes = std::fs::read(dir.path().join(MANIFEST_FILE)).unwrap();
        let manifest: Manifest = bson::deserialize_from_slice(&bytes).unwrap();
        assert_eq!(manifest.version, MANIFEST_VERSION);
        let files: Vec<&str> = manifest
            .collections
            .iter()
            .map(|d| d.file.as_str())
            .collect();
        assert_eq!(files, vec!["0001.bson", "0002.bson"]);
    }

    #[test]
    fn imports_a_version_2_dump_fixture() {
        // Written by the version-2 exporter (before stream names were
        // generated): `default_cf.users.bson` and `tenant.events.bson`.
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/export_v2");
        let bytes = std::fs::read(fixture.join(MANIFEST_FILE)).unwrap();
        let probe: VersionProbe = bson::deserialize_from_slice(&bytes).unwrap();
        assert_eq!(probe.version, 2);

        let dst = mem_db();
        let report = dst.import(&fixture, ImportOptions::default()).unwrap();
        assert_eq!(report.total_documents(), 3);
        assert_eq!(
            dump_docs(&dst, DEFAULT_CF, "users", "_id"),
            vec![
                doc! { "_id": "1", "name": "ada", "city": "London", "email": "ada@x.io" },
                doc! { "_id": "2", "name": "alan", "city": "York", "email": "alan@x.io" },
            ]
        );
        assert_eq!(
            dump_docs(&dst, "tenant", "events", "key"),
            vec![doc! { "key": "e1", "kind": "click" }]
        );

        // The v2 definition came through: the unique `email` index is enforced.
        let txn = dst.begin(false).unwrap();
        let err = dst
            .collection("users")
            .insert_one(doc! { "_id": "3", "email": "ada@x.io" })
            .execute(&txn);
        assert!(
            matches!(err, Err(DbError::UniqueViolation { .. })),
            "{err:?}"
        );
    }

    #[test]
    fn refuses_a_version_2_manifest_whose_derived_names_collide() {
        let dir = tempfile::tempdir().unwrap();
        write_manifest_doc(
            dir.path(),
            &doc! { "version": 2, "collections": [v2_def("a.b", "c"), v2_def("a", "b.c")] },
        );
        write_stream(
            &dir.path().join("a.b.c.bson"),
            &[doc! { "_id": 1, "from": "a/b.c" }],
        );
        assert_refused_without_writes(&mem_db(), dir.path());
    }

    #[test]
    fn version_2_names_that_differ_only_in_case() {
        // `s.Users.bson` and `s.users.bson`: two files on a case-sensitive file
        // system (a dump made on Linux, which imports), one file on a
        // case-insensitive one (the second write overwrote the first, so the
        // dump lost a collection's documents and is refused).
        let dir = tempfile::tempdir().unwrap();
        write_manifest_doc(
            dir.path(),
            &doc! { "version": 2, "collections": [v2_def("s", "Users"), v2_def("s", "users")] },
        );
        write_stream(
            &dir.path().join("s.Users.bson"),
            &[doc! { "_id": 1, "from": "Users" }],
        );
        write_stream(
            &dir.path().join("s.users.bson"),
            &[doc! { "_id": 1, "from": "users" }],
        );
        let one_file = std::fs::read_dir(dir.path()).unwrap().count() == 2;

        let dst = mem_db();
        if one_file {
            assert_refused_without_writes(&dst, dir.path());
            return;
        }
        dst.import(dir.path(), ImportOptions::default()).unwrap();
        for name in ["Users", "users"] {
            let txn = dst.begin(true).unwrap();
            let docs: Vec<bson::Document> = dst
                .cf("s")
                .collection(name)
                .find(doc! {})
                .iter::<bson::Document>(&txn)
                .unwrap()
                .map(|d| d.unwrap())
                .collect();
            assert_eq!(docs, vec![doc! { "_id": 1, "from": name }]);
        }
    }

    #[cfg(unix)]
    #[test]
    fn refuses_a_version_2_manifest_whose_streams_are_one_file() {
        // Different names, one file: hard links, as a case-insensitive file
        // system would make of `A.bson` and `a.bson`.
        let dir = tempfile::tempdir().unwrap();
        write_manifest_doc(
            dir.path(),
            &doc! { "version": 2, "collections": [v2_def("s", "x"), v2_def("s", "y")] },
        );
        write_stream(&dir.path().join("s.x.bson"), &[doc! { "_id": 1 }]);
        std::fs::hard_link(dir.path().join("s.x.bson"), dir.path().join("s.y.bson")).unwrap();
        assert_refused_without_writes(&mem_db(), dir.path());
    }

    #[cfg(unix)]
    #[test]
    fn export_does_not_write_through_planted_links() {
        let outer = tempfile::tempdir().unwrap();
        let dump = outer.path().join("dump");
        std::fs::create_dir(&dump).unwrap();
        for (link, victim) in [("0001.bson", "victim.txt"), (MANIFEST_FILE, "victim2.txt")] {
            std::fs::write(outer.path().join(victim), "keep").unwrap();
            std::os::unix::fs::symlink(outer.path().join(victim), dump.join(link)).unwrap();
        }

        let src = populated();
        src.export(&dump, ExportOptions::default()).unwrap();

        for victim in ["victim.txt", "victim2.txt"] {
            assert_eq!(
                std::fs::read_to_string(outer.path().join(victim)).unwrap(),
                "keep"
            );
        }
        for file in ["0001.bson", MANIFEST_FILE] {
            let meta = std::fs::symlink_metadata(dump.join(file)).unwrap();
            assert!(meta.file_type().is_file(), "{file}");
        }
        let dst = mem_db();
        let report = dst.import(&dump, ImportOptions::default()).unwrap();
        assert_eq!(report.total_documents(), 5);
    }

    /// Export `populated()` to `outer/dump`, then replace `dump/<file>` with a
    /// link to the same bytes moved outside the dump directory.
    #[cfg(unix)]
    fn dump_with_linked(file: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let outer = tempfile::tempdir().unwrap();
        let dump = outer.path().join("dump");
        populated().export(&dump, ExportOptions::default()).unwrap();
        let moved = outer.path().join("outside.bson");
        std::fs::rename(dump.join(file), &moved).unwrap();
        std::os::unix::fs::symlink(&moved, dump.join(file)).unwrap();
        (outer, dump)
    }

    #[cfg(unix)]
    #[test]
    fn import_refuses_a_linked_stream_file() {
        let (_outer, dump) = dump_with_linked("0001.bson");
        assert_refused_with(&mem_db(), &dump, "not a regular file");
    }

    #[cfg(unix)]
    #[test]
    fn import_refuses_a_linked_manifest() {
        let (_outer, dump) = dump_with_linked(MANIFEST_FILE);
        assert_refused_with(&mem_db(), &dump, "not a regular file");
    }

    #[test]
    fn refuses_a_version_2_manifest_whose_derived_name_escapes() {
        let outer = tempfile::tempdir().unwrap();
        let dump = outer.path().join("dump");
        std::fs::create_dir(&dump).unwrap();
        write_manifest_doc(
            &dump,
            &doc! { "version": 2, "collections": [v2_def(".", "/../escaped")] },
        );
        // The file the old rule points at exists, outside the dump directory.
        write_stream(&outer.path().join("escaped.bson"), &[doc! { "_id": 1 }]);
        assert_refused_without_writes(&mem_db(), &dump);
    }

    #[test]
    fn refuses_a_version_1_manifest_whose_derived_names_collide() {
        let dir = tempfile::tempdir().unwrap();
        let v1 = |cf: &str, name: &str| {
            doc! { "cf": cf, "name": name, "pk_path": "_id", "ttl_path": "ttl",
            "indexes": ["ttl"], "unique_indexes": [] }
        };
        write_manifest_doc(
            dir.path(),
            &doc! { "version": 1, "collections": [v1("a.b", "c"), v1("a", "b.c")] },
        );
        write_stream(&dir.path().join("a.b.c.bson"), &[doc! { "_id": 1 }]);
        assert_refused_without_writes(&mem_db(), dir.path());
    }

    /// A version 3 manifest has no `sparse` flag; its unique indexes import as
    /// non-sparse, so two documents missing the field clash.
    #[test]
    fn imports_a_version_3_unique_index_as_non_sparse() {
        let dir = tempfile::tempdir().unwrap();
        let mut def = v2_def(DEFAULT_CF, "t");
        def.insert("file", "0001.bson");
        def.insert(
            "indexes",
            vec![doc! { "fields": ["email"], "unique": true }],
        );
        write_manifest_doc(dir.path(), &doc! { "version": 3, "collections": [def] });
        write_stream(&dir.path().join("0001.bson"), &[doc! { "_id": 1 }]);
        let db = mem_db();
        db.import(dir.path(), ImportOptions::default()).unwrap();

        let txn = db.begin(false).unwrap();
        let schema = db.collection("t").schema(&txn).unwrap();
        assert_eq!(schema.unique_indexes, vec!["email".to_string()]);
        assert!(schema.sparse_indexes.is_empty());
        let err = db
            .collection("t")
            .insert_one(doc! { "_id": 2 })
            .execute(&txn);
        assert!(
            matches!(err, Err(DbError::UniqueViolation { .. })),
            "{err:?}"
        );
    }

    #[test]
    fn refuses_a_version_3_manifest_with_unsafe_or_shared_files() {
        let def = |name: &str, file: &str| {
            let mut d = v2_def(DEFAULT_CF, name);
            d.insert("file", file);
            d
        };
        let cases = [
            vec![def("x", "../x.bson")],
            vec![def("x", "sub/x.bson")],
            vec![def("x", "..")],
            vec![def("x", "")],
            vec![def("x", MANIFEST_FILE)],
            vec![def("x", "0001.bson"), def("y", "0001.bson")],
        ];
        for collections in cases {
            let dir = tempfile::tempdir().unwrap();
            write_manifest_doc(
                dir.path(),
                &doc! { "version": 3, "collections": collections },
            );
            write_stream(&dir.path().join("0001.bson"), &[doc! { "_id": 1 }]);
            assert_refused_without_writes(&mem_db(), dir.path());
        }
    }

    #[test]
    fn plain_file_names() {
        for ok in ["0001.bson", "a.b.c.bson", "..bson", "a..b"] {
            assert!(is_plain_file_name(ok), "{ok}");
        }
        for bad in ["", ".", "..", "/abs", "a/b", "./a", "a\\b", "a\0b", "../a"] {
            assert!(!is_plain_file_name(bad), "{bad:?}");
        }
    }

    /// A dump of collection `u` (unique `email`) holding `{_id: 1, email: "a"}`
    /// and `{_id: 2, email: "b"}` — the #97 repro.
    fn unique_email_dump() -> tempfile::TempDir {
        let src = mem_db();
        let txn = src.begin(false).unwrap();
        src.collections().create("u").execute(&txn).unwrap();
        src.collection("u")
            .indexes()
            .create("email", IndexOptions::unique())
            .execute(&txn)
            .unwrap();
        src.collection("u")
            .insert_many(vec![
                doc! { "_id": 1, "email": "a", "city": "Oslo" },
                doc! { "_id": 2, "email": "b", "city": "Rome" },
            ])
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
        let dir = tempfile::tempdir().unwrap();
        src.export(dir.path(), ExportOptions::default()).unwrap();
        dir
    }

    /// A target whose `u` (unique `email`, unique `handle`, plain `city`
    /// index) already holds `{_id: 99, email: "a", handle: "h"}`.
    fn unique_email_target() -> Database<MemoryStore> {
        let dst = mem_db();
        let txn = dst.begin(false).unwrap();
        dst.collections().create("u").execute(&txn).unwrap();
        let u = dst.collection("u");
        let indexes = u.indexes();
        indexes
            .create("email", IndexOptions::unique())
            .execute(&txn)
            .unwrap();
        indexes
            .create("handle", IndexOptions::unique())
            .execute(&txn)
            .unwrap();
        indexes
            .create("city", IndexOptions::default())
            .execute(&txn)
            .unwrap();
        dst.collection("u")
            .insert_one(doc! { "_id": 99, "email": "a", "handle": "h" })
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
        dst
    }

    fn ids<S: Store>(db: &Database<S>, collection: &str) -> Vec<i32> {
        let txn = db.begin(true).unwrap();
        let mut ids: Vec<i32> = db
            .collection(collection)
            .find(doc! {})
            .iter::<bson::Document>(&txn)
            .unwrap()
            .map(|d| d.unwrap().get_i32("_id").unwrap())
            .collect();
        ids.sort_unstable();
        ids
    }

    fn import_u(
        dst: &Database<MemoryStore>,
        dir: &Path,
        on_collision: OnCollision,
    ) -> Result<ImportReport, DbError> {
        dst.import(
            dir,
            ImportOptions {
                only: Some("u".to_string()),
                on_collision,
            },
        )
    }

    #[test]
    fn import_skip_skips_a_unique_index_collision() {
        let dump = unique_email_dump();
        let dst = unique_email_target();
        let report = import_u(&dst, dump.path(), OnCollision::Skip).unwrap();
        // Document 2 is new; document 1's `email` belongs to 99.
        assert_eq!(report.total_documents(), 1);
        assert_eq!(ids(&dst, "u"), vec![2, 99]);
        let report = dst.verify(DEFAULT_CF, "u").unwrap();
        assert!(report.issues.is_empty(), "{:?}", report.issues);
    }

    #[test]
    fn import_skip_leaves_nothing_of_a_skipped_document() {
        // Dumped `{_id: 1, email: "fresh", handle: "h", city: "Paris"}`: its
        // `email` is free but its `handle` belongs to 99. Skipping it must not
        // leave its `email` slot or `city` entry behind.
        let src = mem_db();
        create_with(
            &src,
            DEFAULT_CF,
            "u",
            vec![doc! { "_id": 1, "email": "fresh", "handle": "h", "city": "Paris" }],
        );
        let dump = tempfile::tempdir().unwrap();
        src.export(dump.path(), ExportOptions::default()).unwrap();

        let dst = unique_email_target();
        let report = import_u(&dst, dump.path(), OnCollision::Skip).unwrap();
        assert_eq!(report.total_documents(), 0);
        assert_eq!(ids(&dst, "u"), vec![99]);
        let integrity = dst.verify(DEFAULT_CF, "u").unwrap();
        assert!(integrity.issues.is_empty(), "{:?}", integrity.issues);

        let txn = dst.begin(false).unwrap();
        let paris: Vec<bson::Document> = dst
            .collection("u")
            .find(doc! { "city": "Paris" })
            .iter::<bson::Document>(&txn)
            .unwrap()
            .map(|d| d.unwrap())
            .collect();
        assert!(paris.is_empty());
        dst.collection("u")
            .insert_one(doc! { "_id": 5, "email": "fresh" })
            .execute(&txn)
            .unwrap();
        txn.rollback().unwrap();
    }

    #[test]
    fn import_skip_fires_no_trigger_for_a_skipped_document() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let fired = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&fired);
        let dst = DatabaseBuilder::new()
            .with_trigger("count", move |_: &crate::TriggerCtx<'_>| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .open(MemoryStore::new())
            .unwrap();
        {
            let txn = dst.begin(false).unwrap();
            dst.collections().create("u").execute(&txn).unwrap();
            dst.collection("u")
                .indexes()
                .create("email", IndexOptions::unique())
                .execute(&txn)
                .unwrap();
            dst.collection("u")
                .insert_many(vec![
                    doc! { "_id": 1, "email": "x" },
                    doc! { "_id": 50, "email": "a" },
                ])
                .execute(&txn)
                .unwrap();
            dst.collection("u")
                .triggers()
                .create("audit", crate::v2::TriggerFunction::from_name("count"))
                .execute(&txn)
                .unwrap();
            txn.commit().unwrap();
        }

        // What one inserted document fires, as a baseline.
        {
            let txn = dst.begin(false).unwrap();
            dst.collection("u")
                .insert_one(doc! { "_id": 100, "email": "q" })
                .execute(&txn)
                .unwrap();
            txn.rollback().unwrap();
        }
        let per_insert = fired.swap(0, Ordering::SeqCst);
        assert!(per_insert > 0);

        // Dumped 1 clashes by `_id`, 2 by `email`: both skipped. 3 is new.
        let src = mem_db();
        create_with(
            &src,
            DEFAULT_CF,
            "u",
            vec![
                doc! { "_id": 1, "email": "z" },
                doc! { "_id": 2, "email": "a" },
                doc! { "_id": 3, "email": "new" },
            ],
        );
        let dump = tempfile::tempdir().unwrap();
        src.export(dump.path(), ExportOptions::default()).unwrap();

        let report = import_u(&dst, dump.path(), OnCollision::Skip).unwrap();
        assert_eq!(report.total_documents(), 1);
        assert_eq!(fired.load(Ordering::SeqCst), per_insert);
    }

    #[test]
    fn import_skip_skips_a_repeat_within_the_dump() {
        // The source had no unique index on `email`; the target does. The
        // first document with a value lands, the repeat is skipped.
        let src = mem_db();
        create_with(
            &src,
            DEFAULT_CF,
            "u",
            vec![
                doc! { "_id": 1, "email": "same" },
                doc! { "_id": 2, "email": "same" },
            ],
        );
        let dump = tempfile::tempdir().unwrap();
        src.export(dump.path(), ExportOptions::default()).unwrap();

        let dst = unique_email_target();
        let report = import_u(&dst, dump.path(), OnCollision::Skip).unwrap();
        assert_eq!(report.total_documents(), 1);
        assert_eq!(ids(&dst, "u"), vec![1, 99]);
    }

    #[test]
    fn import_overwrite_and_error_abort_on_a_unique_index_collision() {
        // Overwrite replaces by `_id` only: document 1's `email` belongs to a
        // different document (99), which it does not replace.
        for on_collision in [OnCollision::Overwrite, OnCollision::Error] {
            let dump = unique_email_dump();
            let dst = unique_email_target();
            let err = import_u(&dst, dump.path(), on_collision);
            assert!(
                matches!(&err, Err(DbError::UniqueViolation { existing_id, .. }) if existing_id == "99"),
                "{on_collision:?}: {err:?}"
            );
            // The whole import rolled back.
            assert_eq!(ids(&dst, "u"), vec![99], "{on_collision:?}");
        }
    }
}
