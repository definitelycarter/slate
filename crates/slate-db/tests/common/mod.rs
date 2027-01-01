// Shared across integration-test binaries; each uses a different subset, so
// items unused by one binary are not dead.
#![allow(dead_code)]

use bson::raw::RawDocument;
use bson::{Bson, Document, doc};
use slate_db::{DEFAULT_CF, Database, DatabaseBuilder};
use slate_engine::{Catalog, Engine, EngineTransaction, KvEngine};
use slate_store::{MemoryStore, RedbStore};

pub trait HasKey {
    fn get_check(&self, key: &str) -> bool;
}

impl HasKey for RawDocument {
    fn get_check(&self, key: &str) -> bool {
        self.get(key).ok().flatten().is_some()
    }
}

impl HasKey for bson::RawDocumentBuf {
    fn get_check(&self, key: &str) -> bool {
        self.get(key).ok().flatten().is_some()
    }
}

pub const COLLECTION: &str = "accounts";

pub fn temp_db() -> (Database<MemoryStore>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = MemoryStore::new();
    let db = DatabaseBuilder::new().open(store).unwrap();
    (db, dir)
}

pub fn eq_filter(field: &str, value: Bson) -> bson::RawDocumentBuf {
    let mut doc = bson::Document::new();
    doc.insert(field.to_string(), value);
    bson::RawDocumentBuf::try_from(&doc).unwrap()
}

pub fn create_collection(db: &Database<MemoryStore>, name: &str) {
    let txn = db.begin(false).unwrap();
    db.collections().create(name).execute(&txn).unwrap();
    txn.commit().unwrap();
}

/// Insert 5 seed records.
pub fn seed_records(db: &Database<MemoryStore>) {
    create_collection(db, COLLECTION);
    let txn = db.begin(false).unwrap();
    db.collection(COLLECTION)
        .insert_many(vec![
            doc! { "_id": "acct-1", "name": "Acme Corp", "revenue": 50000.0, "status": "active", "active": true },
            doc! { "_id": "acct-2", "name": "Globex", "revenue": 80000.0, "status": "snoozed", "active": true },
            doc! { "_id": "acct-3", "name": "Initech", "revenue": 12000.0, "status": "rejected", "active": false },
            doc! { "_id": "acct-4", "name": "Umbrella", "revenue": 95000.0, "status": "active", "active": true },
            doc! { "_id": "acct-5", "name": "Stark Industries", "revenue": 200000.0, "status": "active", "active": false },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
}

/// A store whose collection `t` holds exactly `docs`. Their ids may be equal
/// numbers of different types, which an insert refuses (#144) but older stores
/// can hold, so they are written through the engine, whose `put` takes any key.
/// redb, because the file can be reopened as a database.
pub fn db_with_docs(
    docs: impl IntoIterator<Item = Document>,
) -> (Database<RedbStore>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.redb");
    {
        let engine = KvEngine::new(RedbStore::open(&path).unwrap());
        engine.check_and_migrate_formats().unwrap();
        let txn = engine.begin(false).unwrap();
        txn.create_collection(DEFAULT_CF, "t", &Default::default())
            .unwrap();
        let handle = txn.collection(DEFAULT_CF, "t").unwrap();
        for doc in docs {
            let doc = bson::RawDocumentBuf::try_from(&doc).unwrap();
            txn.put(&handle, &doc).unwrap();
        }
        txn.commit().unwrap();
    }
    let store = RedbStore::open(&path).unwrap();
    (DatabaseBuilder::new().open(store).unwrap(), dir)
}

/// [`db_with_docs`] with one document per id, in order: `n` is its position.
pub fn db_with_ids(ids: &[Bson]) -> (Database<RedbStore>, tempfile::TempDir) {
    db_with_docs(
        ids.iter()
            .zip(0_i32..)
            .map(|(id, n)| doc! { "_id": id.clone(), "n": n }),
    )
}
