//! Index-encoding migration.
//!
//! The on-disk index entry layout is versioned. When the engine opens a store
//! written by an older version, it re-encodes the affected index entries before
//! serving any transaction, so reads never observe the old (ambiguous) layout.
//!
//! The migration **rebuilds `i` index entries from the records**, which are the
//! unambiguous source of truth — so it cannot inherit the value/doc_id boundary
//! bug it exists to repair (decoding the old string entries directly could
//! mis-split them). The boundary fix leaves unique (`u`) entries alone: their
//! value runs to the end of the key with no doc_id suffix.
//!
//! Version 2 adds the array markers (`a` keys) the planner consults before
//! answering a Mongo-style equality from a scalar index alone. They are purely
//! additive — a v1 store's `i` entries are already correct — so the v1 → v2 step
//! only derives the markers from the records; a v0 store gets the full reindex,
//! which builds them too.
//!
//! Version 3 gives every document an entry in every compound index (null as
//! null, missing / array / sub-document as an undefined marker), where v2 wrote
//! none for a document missing a component. A v1 or v2 store rebuilds just its
//! compound entries from the records; single-field entries are unchanged.
//!
//! Version 4 changes the unique (`u`) keys: numbers collapse onto their f64
//! projection under one tag, and a missing field shares the null slot. Every
//! store before v4 (v0 included) drops and rebuilds its unique entries from the
//! records. Data that held distinct slots before can clash now (`1` and `1.0`,
//! or two documents missing the field); the migration then fails with a
//! [`EngineError::UniqueViolation`] naming the index, the value and the
//! document that holds it, and — since it runs in one transaction that never
//! commits — leaves the store as it was.
//!
//! Version 5 adds a `u32` length after each unique-key component's type byte,
//! so a string holding a type byte can't make two compound keys collide
//! (#115). Every store before v5 rebuilds its unique entries, as for v4. The
//! v5 slots are a refinement of v4's — two documents that clash under v5
//! clashed under v4 too — so a v4 store can't fail this step on a clash.

use std::borrow::Cow;
use std::collections::HashMap;

use slate_store::{Store, Transaction};

use crate::encoding::index_record::{array_markers_from_document, unique_entries_from_document};
use crate::encoding::key::FIELD_SEP;
use crate::encoding::{IndexRecord, Key, KeyPrefix, Record};
use crate::error::EngineError;
use crate::traits::{Engine, EngineTransaction};

use super::KvEngine;
use super::formats::{Format, INDEX_ENCODING_VERSION, refuse_if_too_new};
use super::transaction::{KvTransaction, unique_violation};

impl<S: Store> KvEngine<S> {
    /// Bring the store's index entries up to [`INDEX_ENCODING_VERSION`].
    ///
    /// A no-op when the store is already current (a single read-only peek). When
    /// behind, it reindexes every collection in one write transaction and bumps
    /// the stored version, committing atomically — a failure rolls back and is
    /// retried on the next open, so the store is never left half-migrated. When
    /// the stored version is *newer* than this binary supports, it refuses
    /// cleanly via [`refuse_if_too_new`] rather than proceeding over an encoding
    /// it cannot read.
    ///
    /// Run on open (via [`KvEngine::check_and_migrate_formats`]), before serving
    /// transactions, since an un-migrated string index would silently undercount.
    pub fn migrate_index_encoding(&self) -> Result<(), EngineError> {
        // Fast path: avoid opening a write transaction when already current.
        {
            let txn = self.begin(true)?;
            let current = txn.index_encoding_version()?;
            txn.rollback()?;
            refuse_if_too_new(Format::IndexEncoding, current)?;
            if current == INDEX_ENCODING_VERSION {
                return Ok(());
            }
        }

        let txn = self.begin(false)?;
        txn.run_index_encoding_migration()?;
        txn.commit()?;
        Ok(())
    }
}

impl<'a, S: Store + 'a> KvTransaction<'a, S> {
    /// Read the stored index-encoding version (`0` when the marker is absent,
    /// i.e. a store written before versioning existed). A thin alias over
    /// [`format_version`](Self::format_version) for [`Format::IndexEncoding`],
    /// kept for call-site clarity in the migration and its tests.
    fn index_encoding_version(&self) -> Result<u8, EngineError> {
        self.format_version(Format::IndexEncoding)
    }

    /// Bring every collection (across all CFs) up to the current index
    /// encoding and stamp the version. Assumes the caller has already checked the
    /// version is behind: a v0 store is fully reindexed (string-boundary fix plus
    /// array markers); a v1 store gains its array markers; a v1 or v2 store has
    /// its compound index entries rebuilt; and every store before v5 has its
    /// unique entries rebuilt (v4 changed which values share a slot, v5 the
    /// key layout), failing on a clash under the current rules.
    pub(crate) fn run_index_encoding_migration(&self) -> Result<(), EngineError> {
        let from = self.index_encoding_version()?;
        let sys = self.sys_cf()?;

        // Enumerate collections first so the sys-CF scan's borrow is released
        // before we start writing.
        let prefix = KeyPrefix::Collection.encode();
        let mut collections: Vec<(String, String)> = Vec::new();
        for result in self.txn.scan_prefix(&sys, &prefix)? {
            let (key_bytes, _) = result?;
            if let Some(Key::Collection(cf, name)) = Key::decode(&key_bytes) {
                collections.push((cf.into_owned(), name.into_owned()));
            }
        }

        for (cf, name) in &collections {
            if from == 0 {
                self.reindex_collection_indexes(cf, name)?;
            } else {
                if from < 2 {
                    self.rebuild_array_markers(cf, name)?;
                }
                if from < 3 {
                    self.rebuild_compound_index_entries(cf, name)?;
                }
            }
            if from < 5 {
                self.rebuild_unique_entries(cf, name)?;
            }
        }

        self.stamp_format_version(Format::IndexEncoding)?;
        Ok(())
    }

    /// Drop and rebuild a collection's `i` index entries from its records.
    pub(crate) fn reindex_collection_indexes(
        &self,
        cf: &str,
        name: &str,
    ) -> Result<(), EngineError> {
        let cf_handle = self.txn.cf(cf)?;
        let meta = self.load_collection_meta(cf, name)?;
        let specs = self.load_indexes(cf, name)?;

        // Every path that produces `i` entries: the user index paths plus the
        // TTL path (whose `i` entries drive expiry sweeps).
        let mut paths: Vec<String> = specs.iter().map(|s| s.path.clone()).collect();
        if !paths.iter().any(|p| p == &meta.ttl) {
            paths.push(meta.ttl.clone());
        }

        // Drop all existing `i` entries (in any encoding) for those paths.
        for path in &paths {
            let pre = KeyPrefix::IndexField(Cow::Borrowed(name), Cow::Borrowed(path)).encode();
            self.delete_prefix(&cf_handle, &pre)?;
        }

        // Rebuild from the records (unambiguous), so the rebuild cannot inherit
        // the boundary bug it repairs.
        let rec_prefix = KeyPrefix::Record(Cow::Borrowed(name)).encode();
        let records: Vec<(Vec<u8>, Vec<u8>)> = self
            .txn
            .scan_prefix(&cf_handle, &rec_prefix)?
            .collect::<Result<_, _>>()?;

        // The array markers are derived from the same paths, so drop them too
        // and rebuild them in the same pass.
        let marker_prefix = KeyPrefix::ArrayMarkerCollection(Cow::Borrowed(name)).encode();
        self.delete_prefix(&cf_handle, &marker_prefix)?;

        for (key_bytes, value_bytes) in &records {
            let Some(Key::Record(_, doc_id)) = Key::decode(key_bytes) else {
                continue;
            };
            let record = Record::from_bytes(value_bytes.clone())?;
            let ttl = record.ttl_millis();
            let doc = record.doc()?;
            let entries = IndexRecord::from_document(name, &paths, doc, &doc_id, ttl)?;
            if !entries.is_empty() {
                let refs: Vec<(&[u8], &[u8])> = entries
                    .iter()
                    .map(|e| (e.key_bytes(), e.metadata()))
                    .collect();
                self.txn.put_batch(&cf_handle, &refs)?;
            }
            for marker in array_markers_from_document(name, &paths, doc, &doc_id)? {
                self.txn.put(&cf_handle, &marker, &[])?;
            }
        }

        Ok(())
    }

    /// Drop and rebuild a collection's array markers (`a` keys) from its
    /// records, leaving its `i` and `u` entries alone. The v1 → v2 migration
    /// step: the markers are new in v2 and the index entries are already current.
    pub(crate) fn rebuild_array_markers(&self, cf: &str, name: &str) -> Result<(), EngineError> {
        let cf_handle = self.txn.cf(cf)?;
        let meta = self.load_collection_meta(cf, name)?;
        let specs = self.load_indexes(cf, name)?;
        let mut paths: Vec<String> = specs.into_iter().map(|s| s.path).collect();
        if !paths.iter().any(|p| p == &meta.ttl) {
            paths.push(meta.ttl);
        }

        let marker_prefix = KeyPrefix::ArrayMarkerCollection(Cow::Borrowed(name)).encode();
        self.delete_prefix(&cf_handle, &marker_prefix)?;

        let rec_prefix = KeyPrefix::Record(Cow::Borrowed(name)).encode();
        let records: Vec<(Vec<u8>, Vec<u8>)> = self
            .txn
            .scan_prefix(&cf_handle, &rec_prefix)?
            .collect::<Result<_, _>>()?;
        for (key_bytes, value_bytes) in records {
            let Some(Key::Record(_, doc_id)) = Key::decode(&key_bytes) else {
                continue;
            };
            let record = Record::from_bytes(value_bytes)?;
            let doc = record.doc()?;
            for marker in array_markers_from_document(name, &paths, doc, &doc_id)? {
                self.txn.put(&cf_handle, &marker, &[])?;
            }
        }
        Ok(())
    }

    /// Drop and rebuild a collection's compound index entries from its records,
    /// leaving single-field `i` entries, array markers and `u` entries alone. The
    /// v2 → v3 migration step: v2 wrote no compound entry for a document missing
    /// a component, v3 writes one for every document.
    pub(crate) fn rebuild_compound_index_entries(
        &self,
        cf: &str,
        name: &str,
    ) -> Result<(), EngineError> {
        let compound: Vec<String> = self
            .load_indexes(cf, name)?
            .into_iter()
            .map(|spec| spec.path)
            .filter(|path| path.as_bytes().contains(&FIELD_SEP))
            .collect();
        if compound.is_empty() {
            return Ok(());
        }
        let cf_handle = self.txn.cf(cf)?;
        for path in &compound {
            let pre = KeyPrefix::IndexField(Cow::Borrowed(name), Cow::Borrowed(path)).encode();
            self.delete_prefix(&cf_handle, &pre)?;
        }

        let rec_prefix = KeyPrefix::Record(Cow::Borrowed(name)).encode();
        let records: Vec<(Vec<u8>, Vec<u8>)> = self
            .txn
            .scan_prefix(&cf_handle, &rec_prefix)?
            .collect::<Result<_, _>>()?;
        for (key_bytes, value_bytes) in records {
            let Some(Key::Record(_, doc_id)) = Key::decode(&key_bytes) else {
                continue;
            };
            let record = Record::from_bytes(value_bytes)?;
            let ttl = record.ttl_millis();
            let doc = record.doc()?;
            let entries = IndexRecord::from_document(name, &compound, doc, &doc_id, ttl)?;
            let refs: Vec<(&[u8], &[u8])> = entries
                .iter()
                .map(|e| (e.key_bytes(), e.metadata()))
                .collect();
            self.txn.put_batch(&cf_handle, &refs)?;
        }
        Ok(())
    }

    /// Drop and rebuild a collection's unique (`u`) entries from its records,
    /// leaving its `i` entries and array markers alone. The v3 → v4 step (numbers
    /// collapse, missing counts as null) and the v4 → v5 step (length-prefixed
    /// components): both change the unique key encoding.
    ///
    /// Fails with [`EngineError::UniqueViolation`] if two records claim one slot
    /// under the new rules. The caller's transaction then never commits, so the
    /// store is left as it was.
    pub(crate) fn rebuild_unique_entries(&self, cf: &str, name: &str) -> Result<(), EngineError> {
        let paths = Self::split_index_specs(self.load_indexes(cf, name)?);
        let (unique_paths, sparse_paths) = (paths.unique, paths.sparse);
        if unique_paths.is_empty() {
            return Ok(());
        }
        let cf_handle = self.txn.cf(cf)?;
        for path in &unique_paths {
            let pre =
                KeyPrefix::UniqueIndexField(Cow::Borrowed(name), Cow::Borrowed(path)).encode();
            self.delete_prefix(&cf_handle, &pre)?;
        }

        let rec_prefix = KeyPrefix::Record(Cow::Borrowed(name)).encode();
        let records: Vec<(Vec<u8>, Vec<u8>)> = self
            .txn
            .scan_prefix(&cf_handle, &rec_prefix)?
            .collect::<Result<_, _>>()?;
        // Slots claimed so far (u_key → owning doc_id). The old slots are gone,
        // so this map alone decides a clash.
        let mut claimed: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
        for (key_bytes, value_bytes) in records {
            let Some(Key::Record(_, doc_id)) = Key::decode(&key_bytes) else {
                continue;
            };
            let record = Record::from_bytes(value_bytes)?;
            let doc = record.doc()?;
            for (u_key, u_val) in
                unique_entries_from_document(name, &unique_paths, &sparse_paths, doc, &doc_id)?
            {
                if let Some(existing) = claimed.get(&u_key) {
                    return Err(unique_violation(name, &u_key, existing));
                }
                self.txn.put(&cf_handle, &u_key, &u_val)?;
                claimed.insert(u_key, u_val);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DEFAULT_CF;
    use crate::traits::{
        Catalog, CreateCollectionOptions, EngineTransaction, IndexOptions, IndexRange,
    };
    use bson::spec::ElementType;
    use slate_store::{MemoryStore, Transaction};

    fn doc(id: &str, status: &str) -> bson::RawDocumentBuf {
        bson::rawdoc! { "_id": id, "status": status }
    }

    /// An index written in the old (no-suffix) string encoding migrates to the
    /// new encoding on upgrade and then decodes without undercounting — the
    /// invariant the boundary bug broke.
    #[test]
    fn migrates_legacy_string_index_entries() {
        let engine = KvEngine::new(MemoryStore::new());

        // status value -> doc id. Includes a value whose bytes embed a valid
        // length-prefixed doc-id header (the collision the old scan mis-split)
        // and an empty-string value.
        let rows = [
            ("active", "u1"),
            ("active", "u2"),
            ("active", "u3"),
            ("inactive", "u4"),
            ("act\x02\x00\x00ive", "u5"),
            ("", "u6"),
        ];

        // 1. Build the collection + string index and insert docs (new encoding).
        {
            let tx = engine.begin(false).unwrap();
            tx.create_collection(DEFAULT_CF, "c", &CreateCollectionOptions::default())
                .unwrap();
            tx.create_index_with_options(DEFAULT_CF, "c", "status", &IndexOptions::default())
                .unwrap();
            let handle = tx.collection(DEFAULT_CF, "c").unwrap();
            for (status, id) in rows {
                tx.put(&handle, &doc(id, status)).unwrap();
            }
            tx.commit().unwrap();
        }

        // 2. Downgrade every string `i` entry to the legacy layout by stripping
        //    the trailing u32 value-length suffix.
        let mut downgraded = 0usize;
        {
            let tx = engine.begin(false).unwrap();
            let cf = tx.txn.cf(DEFAULT_CF).unwrap();
            let prefix =
                KeyPrefix::IndexField(Cow::Borrowed("c"), Cow::Borrowed("status")).encode();
            let entries: Vec<(Vec<u8>, Vec<u8>)> = tx
                .txn
                .scan_prefix(&cf, &prefix)
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            for (key, meta) in entries {
                assert_eq!(meta[0], ElementType::String as u8);
                let legacy = key[..key.len() - 4].to_vec();
                assert_ne!(legacy, key);
                tx.txn.delete(&cf, &key).unwrap();
                tx.txn.put(&cf, &legacy, &meta).unwrap();
                downgraded += 1;
            }
            tx.commit().unwrap();
        }
        assert_eq!(downgraded, rows.len());

        // Version marker is absent → reads as 0 (pre-versioning / old).
        {
            let tx = engine.begin(true).unwrap();
            assert_eq!(tx.index_encoding_version().unwrap(), 0);
            tx.rollback().unwrap();
        }

        // 3. Upgrade.
        engine.migrate_index_encoding().unwrap();

        // 4a. Version stamped current.
        {
            let tx = engine.begin(true).unwrap();
            assert_eq!(tx.index_encoding_version().unwrap(), INDEX_ENCODING_VERSION);
            tx.rollback().unwrap();
        }

        // 4b. Every value scans back with the right count (no undercount), and
        //     the total entry count equals the document count.
        let tx = engine.begin(true).unwrap();
        let handle = tx.collection(DEFAULT_CF, "c").unwrap();
        for status in ["active", "inactive", "act\x02\x00\x00ive", ""] {
            let expected = rows.iter().filter(|(s, _)| *s == status).count();
            let val = bson::Bson::String(status.to_string());
            let got = tx
                .scan_index(&handle, "status", IndexRange::Eq(&val), false)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .len();
            assert_eq!(got, expected, "status {status:?}");
        }
        let total = tx
            .scan_index(&handle, "status", IndexRange::Full, false)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len();
        assert_eq!(total, rows.len());
        tx.rollback().unwrap();
    }

    /// Migrating a fresh store is a no-op that just stamps the version.
    #[test]
    fn migrate_empty_store_stamps_version() {
        let engine = KvEngine::new(MemoryStore::new());
        engine.migrate_index_encoding().unwrap();
        let tx = engine.begin(true).unwrap();
        assert_eq!(tx.index_encoding_version().unwrap(), INDEX_ENCODING_VERSION);
        tx.rollback().unwrap();
    }

    /// Migration crash test (RFC Thread B3): a migration killed mid-rebuild must
    /// leave the version un-advanced, so the *next* open re-runs it cleanly. The
    /// migration runs in one transaction and commits the reindex + the version
    /// bump atomically, so "killed mid-rebuild" is modelled by running the
    /// reindex body and then rolling back instead of committing — the same effect
    /// a crash before `commit()` would have. The version must still read 0, and a
    /// real migration afterward must succeed and decode without undercount.
    #[test]
    fn migration_interrupted_before_commit_never_half_advances() {
        let engine = KvEngine::new(MemoryStore::new());

        // Seed a string index and downgrade its entries to the legacy (no-suffix)
        // layout, so a migration has real work to do.
        let rows = [("active", "u1"), ("active", "u2"), ("inactive", "u3")];
        {
            let tx = engine.begin(false).unwrap();
            tx.create_collection(DEFAULT_CF, "c", &CreateCollectionOptions::default())
                .unwrap();
            tx.create_index_with_options(DEFAULT_CF, "c", "status", &IndexOptions::default())
                .unwrap();
            let handle = tx.collection(DEFAULT_CF, "c").unwrap();
            for (status, id) in rows {
                tx.put(&handle, &doc(id, status)).unwrap();
            }
            tx.commit().unwrap();
        }
        {
            let tx = engine.begin(false).unwrap();
            let cf = tx.txn.cf(DEFAULT_CF).unwrap();
            let prefix =
                KeyPrefix::IndexField(Cow::Borrowed("c"), Cow::Borrowed("status")).encode();
            let entries: Vec<(Vec<u8>, Vec<u8>)> = tx
                .txn
                .scan_prefix(&cf, &prefix)
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            for (key, meta) in entries {
                let legacy = key[..key.len() - 4].to_vec();
                tx.txn.delete(&cf, &key).unwrap();
                tx.txn.put(&cf, &legacy, &meta).unwrap();
            }
            tx.commit().unwrap();
        }

        // "Crash" mid-migration: run the reindex body, then roll back.
        {
            let tx = engine.begin(false).unwrap();
            tx.run_index_encoding_migration().unwrap();
            tx.rollback().unwrap();
        }

        // The version must NOT have advanced (the bump was in the rolled-back txn).
        {
            let tx = engine.begin(true).unwrap();
            assert_eq!(
                tx.index_encoding_version().unwrap(),
                0,
                "version half-advanced after an interrupted migration"
            );
            tx.rollback().unwrap();
        }

        // A real migration on the next open succeeds and stamps the version.
        engine.migrate_index_encoding().unwrap();
        {
            let tx = engine.begin(true).unwrap();
            assert_eq!(tx.index_encoding_version().unwrap(), INDEX_ENCODING_VERSION);
            // And the index decodes with the right count (no undercount).
            let handle = tx.collection(DEFAULT_CF, "c").unwrap();
            let active = bson::Bson::String("active".to_string());
            let got = tx
                .scan_index(&handle, "status", IndexRange::Eq(&active), false)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .len();
            assert_eq!(got, 2);
            tx.rollback().unwrap();
        }
    }

    /// A store before v3 wrote no compound entry for a document missing a
    /// component (or holding null, an array or a sub-document there). Opening a
    /// `from`-version store must leave every document with one compound entry,
    /// and the store must then verify clean. For `from == 0` the marker is
    /// absent (a pre-versioning store), which takes the full-reindex path.
    fn check_sparse_compound_store_migrates(from: u8) {
        use crate::traits::{CompoundRange, CompoundTail};

        let engine = KvEngine::new(MemoryStore::new());
        engine.migrate_index_encoding().unwrap();
        let fields = ["v".to_string(), "g".to_string()];
        let identity = crate::encoding::key::join_index_fields(&fields);
        let docs = [
            bson::rawdoc! { "_id": "full", "v": 1, "g": 5 },
            bson::rawdoc! { "_id": "no_g", "v": 1 },
            bson::rawdoc! { "_id": "null_g", "v": 1, "g": bson::RawBson::Null },
            bson::rawdoc! { "_id": "array_g", "v": 1, "g": [5] },
            bson::rawdoc! { "_id": "doc_g", "v": 1, "g": { "x": 1 } },
            bson::rawdoc! { "_id": "no_v", "g": 5 },
        ];
        {
            let tx = engine.begin(false).unwrap();
            tx.create_collection(DEFAULT_CF, "c", &CreateCollectionOptions::default())
                .unwrap();
            tx.create_compound_index(DEFAULT_CF, "c", &fields).unwrap();
            tx.create_index(DEFAULT_CF, "c", "g").unwrap();
            let handle = tx.collection(DEFAULT_CF, "c").unwrap();
            for doc in &docs {
                tx.put(&handle, doc).unwrap();
            }
            tx.commit().unwrap();
        }
        // Simulate the old store: drop every compound entry with a null or
        // undefined component, and stamp `from` (or remove the marker for v0).
        // A v1 store also predates array markers, so drop those too.
        {
            let tx = engine.begin(false).unwrap();
            let cf = tx.txn.cf(DEFAULT_CF).unwrap();
            let prefix =
                KeyPrefix::IndexField(Cow::Borrowed("c"), Cow::Borrowed(&identity)).encode();
            let entries: Vec<(Vec<u8>, Vec<u8>)> = tx
                .txn
                .scan_prefix(&cf, &prefix)
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert_eq!(entries.len(), docs.len());
            for (key, meta) in entries {
                let marker = meta[..2]
                    .iter()
                    .any(|&t| t == ElementType::Null as u8 || t == ElementType::Undefined as u8);
                if marker {
                    tx.txn.delete(&cf, &key).unwrap();
                }
            }
            if from < 2 {
                let markers = KeyPrefix::ArrayMarkerCollection(Cow::Borrowed("c")).encode();
                tx.delete_prefix(&cf, &markers).unwrap();
            }
            let sys = tx.sys_cf().unwrap();
            if from == 0 {
                tx.txn
                    .delete(&sys, Format::IndexEncoding.sys_key())
                    .unwrap();
            } else {
                tx.txn
                    .put(&sys, Format::IndexEncoding.sys_key(), &[from])
                    .unwrap();
            }
            tx.commit().unwrap();
        }
        {
            let tx = engine.begin(true).unwrap();
            assert_eq!(tx.index_encoding_version().unwrap(), from);
            tx.rollback().unwrap();
        }
        let v_is_one = |engine: &KvEngine<MemoryStore>| {
            let tx = engine.begin(true).unwrap();
            let handle = tx.collection(DEFAULT_CF, "c").unwrap();
            let one = [bson::Bson::Int32(1)];
            let range = CompoundRange {
                eq_prefix: &one,
                tail: CompoundTail::Unbounded,
            };
            let n = tx
                .scan_compound_index(&handle, &identity, range, false)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .len();
            tx.rollback().unwrap();
            n
        };
        assert_eq!(
            v_is_one(&engine),
            1,
            "v{from}: only the full document before"
        );
        assert!(!engine.verify(DEFAULT_CF, "c").unwrap().ok());

        engine.migrate_index_encoding().unwrap();

        let tx = engine.begin(true).unwrap();
        assert_eq!(tx.index_encoding_version().unwrap(), INDEX_ENCODING_VERSION);
        let cf = tx.txn.cf(DEFAULT_CF).unwrap();
        let prefix = KeyPrefix::IndexField(Cow::Borrowed("c"), Cow::Borrowed(&identity)).encode();
        let dense = tx.txn.scan_prefix(&cf, &prefix).unwrap().count();
        assert_eq!(
            dense,
            docs.len(),
            "v{from}: one compound entry per document"
        );
        tx.rollback().unwrap();
        assert_eq!(
            v_is_one(&engine),
            5,
            "v{from}: every document with v = 1 after"
        );
        let report = engine.verify(DEFAULT_CF, "c").unwrap();
        assert!(report.ok(), "v{from}: {report:?}");
    }

    #[test]
    fn migrate_v2_rebuilds_sparse_compound_entries() {
        check_sparse_compound_store_migrates(2);
    }

    #[test]
    fn migrate_v1_rebuilds_sparse_compound_entries() {
        check_sparse_compound_store_migrates(1);
    }

    #[test]
    fn migrate_v0_rebuilds_sparse_compound_entries() {
        check_sparse_compound_store_migrates(0);
    }

    /// Every key/value in the default CF and the sys CF, in key order.
    fn dump<S: Store>(engine: &KvEngine<S>) -> Vec<(Vec<u8>, Vec<u8>)> {
        let tx = engine.begin(true).unwrap();
        let mut all = Vec::new();
        for cf in [tx.txn.cf(DEFAULT_CF).unwrap(), tx.sys_cf().unwrap()] {
            all.extend(
                tx.txn
                    .scan_prefix(&cf, b"")
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
            );
        }
        tx.rollback().unwrap();
        all
    }

    /// Stamp the index-encoding marker as `version`.
    fn stamp<S: Store>(engine: &KvEngine<S>, version: u8) {
        stamp_format(engine, Format::IndexEncoding, version);
    }

    /// Stamp `format`'s marker as `version`.
    fn stamp_format<S: Store>(engine: &KvEngine<S>, format: Format, version: u8) {
        let tx = engine.begin(false).unwrap();
        let sys = tx.sys_cf().unwrap();
        tx.txn.put(&sys, format.sys_key(), &[version]).unwrap();
        tx.commit().unwrap();
    }

    /// The stored `u` keys of index `path` on collection `c`.
    fn unique_keys<S: Store>(engine: &KvEngine<S>, path: &str) -> Vec<Vec<u8>> {
        let tx = engine.begin(true).unwrap();
        let cf = tx.txn.cf(DEFAULT_CF).unwrap();
        let prefix = KeyPrefix::UniqueIndexField(Cow::Borrowed("c"), Cow::Borrowed(path)).encode();
        let keys = tx
            .txn
            .scan_prefix(&cf, &prefix)
            .unwrap()
            .map(|r| r.unwrap().0)
            .collect();
        tx.rollback().unwrap();
        keys
    }

    /// A v3 store's unique entries (per-type keys, missing fields unkeyed) are
    /// rebuilt under the v4 rules on open: the store then verifies clean and
    /// enforces numeric collapse and the null slot. Runs from every older
    /// version, so v0 (the full-reindex path) rebuilds them too.
    #[test]
    fn migrate_rebuilds_unique_entries() {
        for from in [0, 1, 2, 3] {
            let engine = KvEngine::new(MemoryStore::new());
            engine.migrate_index_encoding().unwrap();
            let compound = crate::encoding::key::join_index_fields(&["a".into(), "b".into()]);
            let docs = [
                bson::rawdoc! { "_id": "int", "v": 1, "a": 1, "b": "x" },
                bson::rawdoc! { "_id": "str", "v": "1", "a": 1.5 },
                bson::rawdoc! { "_id": "arr", "v": [1], "a": [1], "b": "x" },
                bson::rawdoc! { "_id": "none" },
            ];
            {
                let tx = engine.begin(false).unwrap();
                tx.create_collection(DEFAULT_CF, "c", &CreateCollectionOptions::default())
                    .unwrap();
                let unique = IndexOptions {
                    unique: true,
                    sparse: false,
                };
                tx.create_index_with_options(DEFAULT_CF, "c", "v", &unique)
                    .unwrap();
                tx.create_compound_index_with_options(
                    DEFAULT_CF,
                    "c",
                    &["a".to_string(), "b".to_string()],
                    &unique,
                )
                .unwrap();
                let handle = tx.collection(DEFAULT_CF, "c").unwrap();
                for doc in &docs {
                    tx.put(&handle, doc).unwrap();
                }
                tx.commit().unwrap();
            }
            let expected_v = unique_keys(&engine, "v");
            let expected_ab = unique_keys(&engine, &compound);
            // v: 1, "1" and the missing pair; (a, b): (1, "x"), (1.5, null)
            // and (null, null).
            assert_eq!((expected_v.len(), expected_ab.len()), (3, 3));

            // Simulate the old store: replace every `u` entry with a v3-style
            // per-type key (an Int32 tag and raw sortable bytes), and drop the
            // null slots v3 never wrote.
            {
                let tx = engine.begin(false).unwrap();
                let cf = tx.txn.cf(DEFAULT_CF).unwrap();
                for path in ["v", compound.as_str()] {
                    let prefix =
                        KeyPrefix::UniqueIndexField(Cow::Borrowed("c"), Cow::Borrowed(path))
                            .encode();
                    tx.delete_prefix(&cf, &prefix).unwrap();
                }
                let old = Key::encode_unique_index("c", "v", &[0x10, 0x80, 0, 0, 1]);
                let mut owner = Vec::new();
                crate::encoding::bson_value::BsonValue::from_raw_bson_ref(
                    bson::RawBsonRef::String("int"),
                )
                .unwrap()
                .write_length_prefixed(&mut owner)
                .unwrap();
                tx.txn.put(&cf, &old, &owner).unwrap();
                tx.commit().unwrap();
            }
            stamp(&engine, from);
            assert!(!engine.verify(DEFAULT_CF, "c").unwrap().ok());

            engine.migrate_index_encoding().unwrap();

            assert_eq!(unique_keys(&engine, "v"), expected_v, "v{from}");
            assert_eq!(unique_keys(&engine, &compound), expected_ab, "v{from}");
            let report = engine.verify(DEFAULT_CF, "c").unwrap();
            assert!(report.ok(), "v{from}: {report:?}");
            let tx = engine.begin(false).unwrap();
            assert_eq!(tx.index_encoding_version().unwrap(), INDEX_ENCODING_VERSION);
            let handle = tx.collection(DEFAULT_CF, "c").unwrap();
            for dup in [
                bson::rawdoc! { "_id": "double", "v": 1.0 },
                bson::rawdoc! { "_id": "missing" },
                bson::rawdoc! { "_id": "ab", "v": 7, "a": 1_i64, "b": "x" },
            ] {
                let err = tx.put(&handle, &dup).unwrap_err();
                assert!(
                    matches!(err, EngineError::UniqueViolation { .. }),
                    "v{from} {dup:?}: {err:?}"
                );
            }
            tx.rollback().unwrap();
        }
    }

    /// A v4 store's unique entries (components joined as `[type][value]`, with
    /// no length) are rebuilt as length-prefixed v5 keys on open. Afterwards
    /// the store verifies clean, a combination that shared a v4 key with an
    /// existing one inserts (#115), and a real duplicate still clashes.
    fn check_v4_unique_entries_rebuilt<S: Store, G>(make: impl Fn() -> (S, G)) {
        let (store, _guard) = make();
        let engine = KvEngine::new(store);
        engine.check_and_migrate_formats().unwrap();
        let compound = crate::encoding::key::join_index_fields(&["a".into(), "b".into()]);
        {
            let tx = engine.begin(false).unwrap();
            tx.create_collection(DEFAULT_CF, "c", &CreateCollectionOptions::default())
                .unwrap();
            let unique = IndexOptions {
                unique: true,
                sparse: false,
            };
            tx.create_index_with_options(DEFAULT_CF, "c", "v", &unique)
                .unwrap();
            tx.create_compound_index_with_options(
                DEFAULT_CF,
                "c",
                &["a".to_string(), "b".to_string()],
                &unique,
            )
            .unwrap();
            let handle = tx.collection(DEFAULT_CF, "c").unwrap();
            for doc in [
                bson::rawdoc! { "_id": "one", "v": "a\u{2}b", "a": "a", "b": "b\u{2}c" },
                bson::rawdoc! { "_id": "two", "v": 5, "a": 1 },
            ] {
                tx.put(&handle, &doc).unwrap();
            }
            tx.commit().unwrap();
        }
        let expected_v = unique_keys(&engine, "v");
        let expected_ab = unique_keys(&engine, &compound);
        assert_eq!((expected_v.len(), expected_ab.len()), (2, 2));

        // Rewrite every `u` key in the v4 layout: the same components, joined
        // without their lengths.
        {
            let tx = engine.begin(false).unwrap();
            let cf = tx.txn.cf(DEFAULT_CF).unwrap();
            for key in expected_v.iter().chain(&expected_ab) {
                let owner = tx.txn.get(&cf, key).unwrap().unwrap();
                let (_, field, keyed) = Key::decode_unique_index(key).unwrap();
                let mut v4 = Vec::new();
                for part in crate::encoding::index_record::decode_unique_components(keyed).unwrap()
                {
                    v4.push(part.tag as u8);
                    v4.extend_from_slice(&part.bytes);
                }
                let old = Key::encode_unique_index("c", field, &v4);
                assert_ne!(&old, key);
                tx.txn.delete(&cf, key).unwrap();
                tx.txn.put(&cf, &old, &owner).unwrap();
            }
            tx.commit().unwrap();
        }
        stamp(&engine, 4);
        assert!(!engine.verify(DEFAULT_CF, "c").unwrap().ok());

        engine.check_and_migrate_formats().unwrap();

        assert_eq!(unique_keys(&engine, "v"), expected_v);
        assert_eq!(unique_keys(&engine, &compound), expected_ab);
        let report = engine.verify(DEFAULT_CF, "c").unwrap();
        assert!(report.ok(), "{report:?}");
        let tx = engine.begin(false).unwrap();
        assert_eq!(tx.index_encoding_version().unwrap(), INDEX_ENCODING_VERSION);
        let handle = tx.collection(DEFAULT_CF, "c").unwrap();
        // ("a\x02b", "c") had the v4 key of ("a", "b\x02c"); "a" had none.
        tx.put(
            &handle,
            &bson::rawdoc! { "_id": "three", "v": "a", "a": "a\u{2}b", "b": "c" },
        )
        .unwrap();
        let err = tx
            .put(
                &handle,
                &bson::rawdoc! { "_id": "four", "a": "a", "b": "b\u{2}c" },
            )
            .unwrap_err();
        assert!(
            matches!(
                &err,
                EngineError::UniqueViolation { value, existing_id, .. }
                    if value == "(a, b\u{2}c)" && existing_id == "one"
            ),
            "{err:?}"
        );
        tx.rollback().unwrap();
    }

    #[test]
    fn migrate_v4_rebuilds_unique_entries_memory() {
        check_v4_unique_entries_rebuilt(|| (MemoryStore::new(), ()));
    }

    #[test]
    fn migrate_v4_rebuilds_unique_entries_redb() {
        check_v4_unique_entries_rebuilt(|| {
            let dir = tempfile::tempdir().unwrap();
            let store = slate_store::RedbStore::open(&dir.path().join("db.redb")).unwrap();
            (store, dir)
        });
    }

    /// Data that held distinct unique slots before v4 but clashes under the v4
    /// rules refuses the upgrade with a unique violation naming the index and
    /// the document holding the slot, and leaves the store byte-for-byte as it
    /// was (still at v3, so the next open tries again).
    ///
    /// The store is a v3-era one (index encoding v3, catalog v2) opened through
    /// [`KvEngine::check_and_migrate_formats`]; `make` gives a fresh store, kept
    /// alive by its guard.
    fn check_unique_clash_refused<S: Store, G>(make: impl Fn() -> (S, G)) {
        // (index identity, fields, documents, the clashing value as reported).
        type Case<'a> = (
            &'a str,
            &'a [&'a str],
            [bson::RawDocumentBuf; 2],
            Option<&'a str>,
        );
        let cases: [Case; 4] = [
            (
                "v",
                &["v"],
                [
                    bson::rawdoc! { "_id": "a", "v": 1 },
                    bson::rawdoc! { "_id": "b", "v": 1.0 },
                ],
                Some("1"),
            ),
            (
                "v",
                &["v"],
                [
                    bson::rawdoc! { "_id": "a", "v": -0.0 },
                    bson::rawdoc! { "_id": "b", "v": 0_i64 },
                ],
                Some("0"),
            ),
            (
                "v",
                &["v"],
                [bson::rawdoc! { "_id": "a" }, bson::rawdoc! { "_id": "b" }],
                Some("null"),
            ),
            (
                "v\u{1}g",
                &["v", "g"],
                [
                    bson::rawdoc! { "_id": "a", "v": 1 },
                    bson::rawdoc! { "_id": "b", "v": 1, "g": bson::RawBson::Null },
                ],
                Some("(1, null)"),
            ),
        ];
        for (identity, fields, docs, value) in cases {
            let (store, _guard) = make();
            let engine = KvEngine::new(store);
            engine.check_and_migrate_formats().unwrap();
            {
                // v3 accepted this data; v4 can't create the index over it, so
                // write the documents first and the unique config key by hand.
                let tx = engine.begin(false).unwrap();
                tx.create_collection(DEFAULT_CF, "c", &CreateCollectionOptions::default())
                    .unwrap();
                let fields: Vec<String> = fields.iter().map(|f| f.to_string()).collect();
                tx.create_compound_index(DEFAULT_CF, "c", &fields).unwrap();
                let handle = tx.collection(DEFAULT_CF, "c").unwrap();
                for doc in &docs {
                    tx.put(&handle, doc).unwrap();
                }
                let sys = tx.sys_cf().unwrap();
                let config = Key::IndexConfig(
                    Cow::Borrowed(DEFAULT_CF),
                    Cow::Borrowed("c"),
                    Cow::Borrowed(identity),
                )
                .encode()
                .unwrap();
                tx.txn.put(&sys, &config, &[1]).unwrap();
                tx.commit().unwrap();
            }
            stamp(&engine, 3);
            stamp_format(&engine, Format::Catalog, 2);
            let before = dump(&engine);

            let err = engine.check_and_migrate_formats().unwrap_err();
            match &err {
                EngineError::UniqueViolation {
                    index,
                    value: found,
                    existing_id,
                } => {
                    assert_eq!(index, &format!("c.{identity}"));
                    if let Some(value) = value {
                        assert_eq!(found, value, "{identity}");
                    }
                    assert_eq!(existing_id, "a");
                }
                other => panic!("{identity}: expected UniqueViolation, got {other:?}"),
            }
            assert_eq!(dump(&engine), before, "{identity}: store changed");
            let tx = engine.begin(true).unwrap();
            assert_eq!(tx.index_encoding_version().unwrap(), 3);
            assert_eq!(tx.format_version(Format::Catalog).unwrap(), 2);
            tx.rollback().unwrap();
        }
    }

    #[test]
    fn migrate_refuses_unique_clash_and_leaves_store_unchanged_memory() {
        check_unique_clash_refused(|| (MemoryStore::new(), ()));
    }

    #[test]
    fn migrate_refuses_unique_clash_and_leaves_store_unchanged_redb() {
        check_unique_clash_refused(|| {
            let dir = tempfile::tempdir().unwrap();
            let store = slate_store::RedbStore::open(&dir.path().join("db.redb")).unwrap();
            (store, dir)
        });
    }

    /// A v1 store (written before array markers existed) gains its markers on
    /// open, leaving its index entries alone, and then verifies clean.
    #[test]
    fn migrate_v1_builds_array_markers() {
        let engine = KvEngine::new(MemoryStore::new());
        engine.migrate_index_encoding().unwrap();
        {
            let tx = engine.begin(false).unwrap();
            tx.create_collection(DEFAULT_CF, "c", &CreateCollectionOptions::default())
                .unwrap();
            tx.create_index(DEFAULT_CF, "c", "tags").unwrap();
            let handle = tx.collection(DEFAULT_CF, "c").unwrap();
            tx.put(&handle, &bson::rawdoc! { "_id": "arr", "tags": ["a"] })
                .unwrap();
            tx.put(&handle, &bson::rawdoc! { "_id": "one", "tags": "a" })
                .unwrap();
            tx.commit().unwrap();
        }
        // Simulate a v1 store: no markers, version 1.
        {
            let tx = engine.begin(false).unwrap();
            let cf = tx.txn.cf(DEFAULT_CF).unwrap();
            let prefix = KeyPrefix::ArrayMarkerCollection(Cow::Borrowed("c")).encode();
            tx.delete_prefix(&cf, &prefix).unwrap();
            let sys = tx.sys_cf().unwrap();
            tx.txn
                .put(&sys, Format::IndexEncoding.sys_key(), &[1])
                .unwrap();
            tx.commit().unwrap();
        }
        {
            let tx = engine.begin(true).unwrap();
            let handle = tx.collection(DEFAULT_CF, "c").unwrap();
            assert!(!tx.has_array_values(&handle, "tags").unwrap());
            tx.rollback().unwrap();
        }

        engine.migrate_index_encoding().unwrap();

        let tx = engine.begin(true).unwrap();
        assert_eq!(tx.index_encoding_version().unwrap(), INDEX_ENCODING_VERSION);
        let handle = tx.collection(DEFAULT_CF, "c").unwrap();
        assert!(tx.has_array_values(&handle, "tags").unwrap());
        tx.rollback().unwrap();
        assert!(engine.verify(DEFAULT_CF, "c").unwrap().ok());
    }
}
