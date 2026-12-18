//! A document id is length-prefixed with a `u16` inside every key that holds
//! it, so its encoded form is limited to 65,535 bytes (#91). An id at the limit
//! is stored and indexed normally; one past it is rejected with
//! `InvalidDocument` on every write path, before the document or its index
//! entries are written, instead of wrapping the length and corrupting the
//! collection's index entries. (As with a duplicate key, `inserting` triggers
//! have already fired by then; see #54.)
//!
//! Every test runs on the memory and the redb store.

use bson::{doc, rawdoc};
use slate_db::v2::{IndexOptions, TriggerFunction};
use slate_db::{
    DEFAULT_CF, Database, DatabaseBuilder, DbError, ExportOptions, ImportOptions, Manifest,
    OnCollision, TriggerCtx,
};
use slate_store::{MemoryStore, RedbStore, Store};

const COLL: &str = "c";
/// The largest id the key encoding can hold: a string's encoded bytes are its
/// UTF-8 bytes.
const MAX: usize = u16::MAX as usize;

fn id_of(len: usize) -> String {
    "x".repeat(len)
}

/// Run `test` against a fresh memory database and a fresh redb database, each
/// with collection [`COLL`] indexed on `name` (plain) and `email` (unique).
fn on_each_store(test: impl Fn(&dyn Db)) {
    test(&setup(MemoryStore::new()));
    let dir = tempfile::tempdir().unwrap();
    test(&setup(
        RedbStore::open(&dir.path().join("db.redb")).unwrap(),
    ));
}

fn setup<S: Store + Send + Sync + 'static>(store: S) -> Database<S> {
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create(COLL).execute(&txn).unwrap();
    let coll = db.collection(COLL);
    coll.indexes()
        .create("name", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    coll.indexes()
        .create("email", IndexOptions::unique())
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

/// The handful of operations the tests need, object-safe over the store type.
trait Db {
    /// Run one write in its own transaction, committing only if it succeeds.
    fn write(&self, op: &dyn Fn(&dyn Writer) -> Result<(), DbError>) -> Result<(), DbError>;
    fn count(&self) -> usize;
    fn get(&self, id: &str) -> Option<bson::Document>;
    fn find_by_name(&self, name: &str) -> Vec<String>;
    fn verify_ok(&self);
    fn database_import(
        &self,
        dir: &std::path::Path,
        on_collision: OnCollision,
    ) -> Result<(), DbError>;
}

trait Writer {
    fn insert(&self, doc: bson::Document) -> Result<(), DbError>;
    fn insert_many(&self, docs: Vec<bson::Document>) -> Result<(), DbError>;
    fn upsert_many(&self, docs: Vec<bson::Document>) -> Result<(), DbError>;
    fn merge_many(&self, docs: Vec<bson::Document>) -> Result<(), DbError>;
    fn replace(&self, id: &str, doc: bson::Document) -> Result<(), DbError>;
    fn delete(&self, id: &str) -> Result<u64, DbError>;
}

struct TxnWriter<'a, 'db, S: Store> {
    db: &'db Database<S>,
    txn: &'a slate_db::DatabaseTransaction<'db, S>,
}

impl<S: Store + Send + Sync + 'static> Writer for TxnWriter<'_, '_, S> {
    fn insert(&self, doc: bson::Document) -> Result<(), DbError> {
        self.db
            .collection(COLL)
            .insert_one(doc)
            .execute(self.txn)
            .map(|_| ())
    }
    fn insert_many(&self, docs: Vec<bson::Document>) -> Result<(), DbError> {
        self.db
            .collection(COLL)
            .insert_many(docs)
            .execute(self.txn)
            .map(|_| ())
    }
    fn upsert_many(&self, docs: Vec<bson::Document>) -> Result<(), DbError> {
        self.db
            .collection(COLL)
            .upsert_many(docs)
            .execute(self.txn)
            .map(|_| ())
    }
    fn merge_many(&self, docs: Vec<bson::Document>) -> Result<(), DbError> {
        self.db
            .collection(COLL)
            .merge_many(docs)
            .execute(self.txn)
            .map(|_| ())
    }
    fn replace(&self, id: &str, doc: bson::Document) -> Result<(), DbError> {
        self.db
            .collection(COLL)
            .find(doc! { "_id": id })
            .replace(doc)
            .execute(self.txn)
            .map(|_| ())
    }
    fn delete(&self, id: &str) -> Result<u64, DbError> {
        self.db
            .collection(COLL)
            .find(doc! { "_id": id })
            .delete()
            .execute(self.txn)
            .map(|r| r.affected)
    }
}

impl<S: Store + Send + Sync + 'static> Db for Database<S> {
    fn write(&self, op: &dyn Fn(&dyn Writer) -> Result<(), DbError>) -> Result<(), DbError> {
        let txn = self.begin(false).unwrap();
        op(&TxnWriter {
            db: self,
            txn: &txn,
        })?;
        txn.commit()
    }

    fn count(&self) -> usize {
        let txn = self.begin(true).unwrap();
        self.collection(COLL)
            .find(rawdoc! {})
            .iter_raw(&txn)
            .unwrap()
            .count()
    }

    fn get(&self, id: &str) -> Option<bson::Document> {
        let txn = self.begin(true).unwrap();
        self.collection(COLL)
            .find(doc! { "_id": id })
            .iter::<bson::Document>(&txn)
            .unwrap()
            .next()
            .transpose()
            .unwrap()
    }

    fn find_by_name(&self, name: &str) -> Vec<String> {
        let txn = self.begin(true).unwrap();
        self.collection(COLL)
            .find(doc! { "name": name })
            .iter::<bson::Document>(&txn)
            .unwrap()
            .map(|d| d.unwrap().get_str("_id").unwrap().to_string())
            .collect()
    }

    fn verify_ok(&self) {
        let report = self.verify(DEFAULT_CF, COLL).unwrap();
        assert!(report.ok(), "verify found issues: {:?}", report.issues);
    }

    fn database_import(
        &self,
        dir: &std::path::Path,
        on_collision: OnCollision,
    ) -> Result<(), DbError> {
        self.import(
            dir,
            ImportOptions {
                on_collision,
                ..ImportOptions::default()
            },
        )
        .map(|_| ())
    }
}

fn assert_too_long(result: Result<(), DbError>, path: &str) {
    match result {
        Err(DbError::InvalidDocument(msg)) => {
            assert!(
                msg.contains(&(MAX + 1).to_string()) && msg.contains(&MAX.to_string()),
                "{path}: message should give the length and the limit: {msg}"
            );
        }
        other => panic!("{path}: expected InvalidDocument, got {other:?}"),
    }
}

/// Nothing from a rejected write reached the collection, and its indexes agree
/// with its records.
fn assert_untouched(db: &dyn Db, expected_count: usize) {
    assert_eq!(db.count(), expected_count);
    assert!(db.get(&id_of(MAX + 1)).is_none());
    assert!(db.find_by_name("long").is_empty());
    db.verify_ok();
}

#[test]
fn an_id_at_the_limit_is_stored_and_indexed() {
    on_each_store(|db| {
        let id = id_of(MAX);
        db.write(&|w| w.insert(doc! { "_id": &id, "name": "long", "email": "a@x" }))
            .unwrap();

        assert_eq!(db.get(&id).unwrap().get_str("name").unwrap(), "long");
        assert_eq!(db.find_by_name("long"), vec![id.clone()]);
        db.verify_ok();

        // Update it in place through each path, then delete it.
        db.write(&|w| w.upsert_many(vec![doc! { "_id": &id, "name": "up", "email": "b@x" }]))
            .unwrap();
        db.write(&|w| w.merge_many(vec![doc! { "_id": &id, "name": "merged" }]))
            .unwrap();
        db.write(&|w| w.replace(&id, doc! { "name": "replaced", "email": "c@x" }))
            .unwrap();
        assert_eq!(db.find_by_name("replaced"), vec![id.clone()]);
        db.verify_ok();

        let deleted = std::cell::Cell::new(0);
        db.write(&|w| {
            deleted.set(w.delete(&id)?);
            Ok(())
        })
        .unwrap();
        assert_eq!(deleted.get(), 1);
        assert_eq!(db.count(), 0);
        db.verify_ok();
    });
}

#[test]
fn an_id_past_the_limit_is_rejected_on_insert() {
    on_each_store(|db| {
        let long = id_of(MAX + 1);
        assert_too_long(
            db.write(&|w| w.insert(doc! { "_id": &long, "name": "long", "email": "a@x" })),
            "insert_one",
        );
        assert_untouched(db, 0);
    });
}

#[test]
fn an_id_past_the_limit_is_rejected_on_insert_many() {
    on_each_store(|db| {
        let long = id_of(MAX + 1);
        assert_too_long(
            db.write(&|w| {
                w.insert_many(vec![
                    doc! { "_id": "ok", "name": "short" },
                    doc! { "_id": &long, "name": "long", "email": "a@x" },
                ])
            }),
            "insert_many",
        );
        // The batch's transaction was not committed, so the valid document
        // before the long one is gone too.
        assert_untouched(db, 0);
    });
}

#[test]
fn an_id_past_the_limit_is_rejected_on_upsert_and_merge() {
    on_each_store(|db| {
        let long = id_of(MAX + 1);
        assert_too_long(
            db.write(&|w| w.upsert_many(vec![doc! { "_id": &long, "name": "long" }])),
            "upsert_many",
        );
        assert_too_long(
            db.write(&|w| w.merge_many(vec![doc! { "_id": &long, "name": "long" }])),
            "merge_many",
        );
        assert_untouched(db, 0);
    });
}

#[test]
fn replace_cannot_introduce_an_id_past_the_limit() {
    // Replace keeps the matched document's own `_id` and drops any `_id` in the
    // replacement, so it can only ever write an id that is already stored.
    on_each_store(|db| {
        db.write(&|w| w.insert(doc! { "_id": "a", "name": "short" }))
            .unwrap();
        let long = id_of(MAX + 1);
        db.write(&|w| w.replace("a", doc! { "_id": &long, "name": "replaced" }))
            .unwrap();
        assert_eq!(db.get("a").unwrap().get_str("name").unwrap(), "replaced");
        assert_untouched(db, 1);
    });
}

#[test]
fn an_id_past_the_limit_is_rejected_on_import() {
    on_each_store(|db| {
        // Build a dump of one valid document, then append a document with a
        // too-long id to its stream (export could never produce one).
        let src = setup(MemoryStore::new());
        let txn = src.begin(false).unwrap();
        src.collection(COLL)
            .insert_one(doc! { "_id": "ok", "name": "short" })
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
        let dump = tempfile::tempdir().unwrap();
        src.export(dump.path(), ExportOptions::default()).unwrap();

        let manifest: Manifest = bson::deserialize_from_slice(
            &std::fs::read(dump.path().join("manifest.bson")).unwrap(),
        )
        .unwrap();
        let def = manifest
            .collections
            .iter()
            .find(|c| c.cf == DEFAULT_CF && c.name == COLL)
            .unwrap();
        let stream = dump.path().join(&def.file);
        let long = bson::RawDocumentBuf::try_from(
            &doc! { "_id": id_of(MAX + 1), "name": "long", "email": "a@x" },
        )
        .unwrap();
        let mut bytes = std::fs::read(&stream).unwrap();
        bytes.extend_from_slice(long.as_bytes());
        std::fs::write(&stream, bytes).unwrap();

        for on_collision in [
            OnCollision::Error,
            OnCollision::Overwrite,
            OnCollision::Skip,
        ] {
            assert_too_long(
                db.database_import(dump.path(), on_collision),
                &format!("import {on_collision:?}"),
            );
            // The import is one transaction: the valid document is not kept.
            assert_untouched(db, 0);
        }
    });
}

#[test]
fn an_id_past_the_limit_is_rejected_on_a_trigger_write() {
    // The trigger is registered on a concrete `Database<S>`, so this test
    // builds its two stores itself instead of using `on_each_store`.
    trigger_write_rejected(setup(MemoryStore::new()));
    let dir = tempfile::tempdir().unwrap();
    trigger_write_rejected(setup(RedbStore::open(&dir.path().join("db.redb")).unwrap()));
}

fn trigger_write_rejected<S: Store + Send + Sync + 'static>(db: Database<S>) {
    const SOURCE: &str = "events";
    let txn = db.begin(false).unwrap();
    db.collections().create(SOURCE).execute(&txn).unwrap();
    txn.commit().unwrap();

    let source = db.collection(SOURCE);
    source
        .triggers()
        .register("copy_long", |ctx: &TriggerCtx<'_>| {
            let long = bson::RawDocumentBuf::try_from(
                &doc! { "_id": "x".repeat(u16::MAX as usize + 1), "name": "long" },
            )
            .unwrap();
            ctx.put(COLL, &long)?;
            Ok(())
        });
    let txn = db.begin(false).unwrap();
    source
        .triggers()
        .create("copy_long", TriggerFunction::from_name("copy_long"))
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    let txn = db.begin(false).unwrap();
    let result = source
        .insert_one(doc! { "_id": "e1" })
        .execute(&txn)
        .map(|_| ());
    drop(txn);
    match result {
        Err(DbError::InvalidDocument(msg)) => {
            assert!(msg.contains("65536"), "trigger error lost detail: {msg}");
        }
        other => panic!("expected InvalidDocument, got {other:?}"),
    }
    assert_untouched(&db, 0);
}

#[test]
fn a_lookup_or_delete_by_an_overlong_id_finds_nothing() {
    on_each_store(|db| {
        db.write(&|w| w.insert(doc! { "_id": "a", "name": "short" }))
            .unwrap();
        let long = id_of(MAX + 1);
        assert!(db.get(&long).is_none());
        let deleted = std::cell::Cell::new(u64::MAX);
        db.write(&|w| {
            deleted.set(w.delete(&long)?);
            Ok(())
        })
        .unwrap();
        assert_eq!(deleted.get(), 0);
        assert_eq!(db.count(), 1);
        db.verify_ok();
    });
}
