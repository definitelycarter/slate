//! Validators gate every write verb, on the document exactly as it is stored.
//!
//! `valid_age` rejects a present, negative `age`. A "bad" document is one that
//! was already stored before the validator was bound.

mod common;
use common::*;

use std::sync::{Arc, Mutex};

use bson::{RawDocumentBuf, doc, rawdoc};
use slate_db::v2::{TriggerFunction, ValidatorFunction};
use slate_db::{Database, DbError, TriggerCtx, ValidatorCtx, Verdict};
use slate_store::MemoryStore;

/// A collection holding `good` (age 30) and `bad` (age -5, stored before the
/// validator existed), now guarded by `valid_age`.
fn guarded_db() -> (Database<MemoryStore>, tempfile::TempDir) {
    let (db, dir) = temp_db();
    create_collection(&db, COLLECTION);
    let txn = db.begin(false).unwrap();
    db.collection(COLLECTION)
        .insert_many(vec![
            doc! { "_id": "good", "name": "Ada", "age": 30 },
            doc! { "_id": "bad", "name": "Bob", "age": -5 },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    bind_validator(&db, "valid_age", |ctx| match ctx.doc().get_i32("age") {
        Ok(age) if age < 0 => Verdict::reject("age must not be negative"),
        _ => Verdict::Accept,
    });
    (db, dir)
}

fn bind_validator(
    db: &Database<MemoryStore>,
    name: &str,
    check: impl Fn(&ValidatorCtx<'_>) -> Verdict + Send + Sync + 'static,
) {
    let users = db.collection(COLLECTION);
    users
        .validators()
        .register(name, move |ctx: &ValidatorCtx<'_>| Ok(check(ctx)));
    let txn = db.begin(false).unwrap();
    users
        .validators()
        .create(name, ValidatorFunction::from_name(name))
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
}

/// Bind a trigger that records every action it fires for.
fn bind_recorder(db: &Database<MemoryStore>) -> Arc<Mutex<Vec<String>>> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&log);
    let users = db.collection(COLLECTION);
    users
        .triggers()
        .register("record", move |ctx: &TriggerCtx<'_>| {
            sink.lock().unwrap().push(ctx.action().to_string());
            Ok(())
        });
    let txn = db.begin(false).unwrap();
    users
        .triggers()
        .create("record", TriggerFunction::from_name("record"))
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    log
}

type Txn<'db> = slate_db::DatabaseTransaction<'db, MemoryStore>;

fn stored(db: &Database<MemoryStore>, txn: &Txn<'_>, id: &str) -> Option<RawDocumentBuf> {
    db.collection(COLLECTION)
        .find(rawdoc! { "_id": id })
        .iter_raw(txn)
        .unwrap()
        .next()
        .transpose()
        .unwrap()
}

/// Run `write`, which must be rejected by `valid_age`, and check that `id` is
/// unchanged inside the same transaction.
fn assert_rejected(
    db: &Database<MemoryStore>,
    id: &str,
    write: impl FnOnce(&Txn<'_>) -> Result<u64, DbError>,
) {
    let txn = db.begin(false).unwrap();
    let before = stored(db, &txn, id);
    let err = write(&txn).expect_err("the validator should reject this write");
    assert!(
        err.to_string().contains("age must not be negative"),
        "unexpected error: {err}"
    );
    assert_eq!(
        stored(db, &txn, id),
        before,
        "a rejected write must not land"
    );
}

/// Run `write`, which must be accepted, and return the age `id` ends up with.
fn accepted_age(
    db: &Database<MemoryStore>,
    id: &str,
    write: impl FnOnce(&Txn<'_>) -> Result<u64, DbError>,
) -> i32 {
    let txn = db.begin(false).unwrap();
    assert_eq!(write(&txn).unwrap(), 1);
    let age = stored(db, &txn, id).unwrap().get_i32("age").unwrap();
    txn.commit().unwrap();
    age
}

// ── Existing documents: the new state is what counts ────────────

#[test]
fn update_to_an_invalid_document_is_rejected() {
    let (db, _dir) = guarded_db();
    assert_rejected(&db, "good", |txn| {
        db.collection(COLLECTION)
            .find(rawdoc! { "_id": "good" })
            .update(rawdoc! { "$set": { "age": -1 } })
            .execute(txn)
            .map(|r| r.affected)
    });
}

#[test]
fn replace_with_an_invalid_document_is_rejected() {
    let (db, _dir) = guarded_db();
    assert_rejected(&db, "good", |txn| {
        db.collection(COLLECTION)
            .find(rawdoc! { "_id": "good" })
            .replace(doc! { "name": "Ada", "age": -1 })
            .execute(txn)
            .map(|r| r.affected)
    });
}

#[test]
fn upsert_of_an_existing_document_is_validated() {
    let (db, _dir) = guarded_db();
    assert_rejected(&db, "good", |txn| {
        db.collection(COLLECTION)
            .upsert_many(vec![doc! { "_id": "good", "age": -1 }])
            .execute(txn)
            .map(|r| r.affected)
    });
}

#[test]
fn merge_into_an_existing_document_is_validated() {
    let (db, _dir) = guarded_db();
    assert_rejected(&db, "good", |txn| {
        db.collection(COLLECTION)
            .merge_many(vec![doc! { "_id": "good", "age": -1 }])
            .execute(txn)
            .map(|r| r.affected)
    });
}

// ── New documents ───────────────────────────────────────────────

#[test]
fn upsert_of_a_new_document_is_validated() {
    let (db, _dir) = guarded_db();
    assert_rejected(&db, "new", |txn| {
        db.collection(COLLECTION)
            .upsert_many(vec![doc! { "_id": "new", "age": -1 }])
            .execute(txn)
            .map(|r| r.affected)
    });
}

#[test]
fn merge_of_a_new_document_is_validated() {
    let (db, _dir) = guarded_db();
    assert_rejected(&db, "new", |txn| {
        db.collection(COLLECTION)
            .merge_many(vec![doc! { "_id": "new", "age": -1 }])
            .execute(txn)
            .map(|r| r.affected)
    });
}

#[test]
fn valid_upsert_and_merge_still_insert() {
    let (db, _dir) = guarded_db();
    let upserted = accepted_age(&db, "new", |txn| {
        db.collection(COLLECTION)
            .upsert_many(vec![doc! { "_id": "new", "age": 1 }])
            .execute(txn)
            .map(|r| r.affected)
    });
    let merged = accepted_age(&db, "newer", |txn| {
        db.collection(COLLECTION)
            .merge_many(vec![doc! { "_id": "newer", "age": 2 }])
            .execute(txn)
            .map(|r| r.affected)
    });
    assert_eq!((upserted, merged), (1, 2));
}

// ── Repairing a document that is already invalid ────────────────

#[test]
fn update_can_repair_a_bad_document() {
    let (db, _dir) = guarded_db();
    let age = accepted_age(&db, "bad", |txn| {
        db.collection(COLLECTION)
            .find(rawdoc! { "_id": "bad" })
            .update(rawdoc! { "$set": { "age": 5 } })
            .execute(txn)
            .map(|r| r.affected)
    });
    assert_eq!(age, 5);
}

#[test]
fn replace_can_repair_a_bad_document() {
    let (db, _dir) = guarded_db();
    let age = accepted_age(&db, "bad", |txn| {
        db.collection(COLLECTION)
            .find(rawdoc! { "_id": "bad" })
            .replace(doc! { "name": "Bob", "age": 5 })
            .execute(txn)
            .map(|r| r.affected)
    });
    assert_eq!(age, 5);
}

#[test]
fn upsert_and_merge_can_repair_a_bad_document() {
    let (db, _dir) = guarded_db();
    let age = accepted_age(&db, "bad", |txn| {
        db.collection(COLLECTION)
            .merge_many(vec![doc! { "_id": "bad", "age": 5 }])
            .execute(txn)
            .map(|r| r.affected)
    });
    assert_eq!(age, 5);

    let (db, _dir) = guarded_db();
    let age = accepted_age(&db, "bad", |txn| {
        db.collection(COLLECTION)
            .upsert_many(vec![doc! { "_id": "bad", "age": 6 }])
            .execute(txn)
            .map(|r| r.affected)
    });
    assert_eq!(age, 6);
}

#[test]
fn a_write_that_leaves_a_document_invalid_is_rejected() {
    // The whole final document is checked, not just the fields being changed.
    let (db, _dir) = guarded_db();
    assert_rejected(&db, "bad", |txn| {
        db.collection(COLLECTION)
            .find(rawdoc! { "_id": "bad" })
            .update(rawdoc! { "$set": { "name": "Robert" } })
            .execute(txn)
            .map(|r| r.affected)
    });
    assert_rejected(&db, "bad", |txn| {
        db.collection(COLLECTION)
            .merge_many(vec![doc! { "_id": "bad", "name": "Robert" }])
            .execute(txn)
            .map(|r| r.affected)
    });
}

#[test]
fn writes_that_store_nothing_are_not_validated() {
    // An unchanged document is not written, and a delete writes nothing.
    let (db, _dir) = guarded_db();
    let txn = db.begin(false).unwrap();
    let accounts = db.collection(COLLECTION);
    accounts
        .find(rawdoc! { "_id": "bad" })
        .update(rawdoc! { "$set": { "age": -5 } })
        .execute(&txn)
        .unwrap();
    accounts
        .merge_many(vec![doc! { "_id": "bad", "age": -5 }])
        .execute(&txn)
        .unwrap();
    accounts
        .find(rawdoc! { "_id": "bad" })
        .delete()
        .execute(&txn)
        .unwrap();
    assert!(stored(&db, &txn, "bad").is_none());
}

// ── The validator sees exactly what is stored ───────────────────

#[test]
fn validators_see_the_document_as_stored() {
    let (db, _dir) = temp_db();
    create_collection(&db, COLLECTION);
    let seen: Arc<Mutex<Vec<RawDocumentBuf>>> = Arc::default();
    let sink = Arc::clone(&seen);
    bind_validator(&db, "spy", move |ctx| {
        sink.lock().unwrap().push(ctx.doc().to_owned());
        Verdict::Accept
    });

    let txn = db.begin(false).unwrap();
    let accounts = db.collection(COLLECTION);
    let mut written: Vec<RawDocumentBuf> = Vec::new();
    let mut run = |docs: slate_db::RawCursorIter<'_>| {
        written.extend(docs.map(|doc| doc.unwrap()));
    };
    // Generated primary keys are included, on insert and on upsert.
    run(accounts
        .insert_one(doc! { "name": "no id" })
        .iter_raw(&txn)
        .unwrap());
    run(accounts
        .upsert_many(vec![doc! { "name": "no id either" }])
        .iter_raw(&txn)
        .unwrap());
    run(accounts
        .insert_one(doc! { "_id": "a", "x": 1, "y": 1 })
        .iter_raw(&txn)
        .unwrap());
    run(accounts
        .find(rawdoc! { "_id": "a" })
        .update(rawdoc! { "$set": { "x": 2 } })
        .iter_raw(&txn)
        .unwrap());
    // The original primary key wins over the replacement's, and comes first.
    run(accounts
        .find(rawdoc! { "_id": "a" })
        .replace(doc! { "x": 3, "_id": "ignored" })
        .iter_raw(&txn)
        .unwrap());
    run(accounts
        .merge_many(vec![doc! { "_id": "a", "y": 4 }])
        .iter_raw(&txn)
        .unwrap());
    run(accounts
        .upsert_many(vec![doc! { "y": 5, "_id": "a" }])
        .iter_raw(&txn)
        .unwrap());

    assert_eq!(written.len(), 7);
    assert_eq!(*seen.lock().unwrap(), written);
    assert_eq!(stored(&db, &txn, "a").as_ref(), written.last());
}

// ── Interaction with triggers ───────────────────────────────────

#[test]
fn a_rejected_write_fires_no_triggers() {
    let (db, _dir) = guarded_db();
    let log = bind_recorder(&db);
    let accounts = db.collection(COLLECTION);
    let txn = db.begin(false).unwrap();

    accounts
        .insert_one(doc! { "_id": "new", "age": -1 })
        .execute(&txn)
        .unwrap_err();
    accounts
        .find(rawdoc! { "_id": "good" })
        .update(rawdoc! { "$set": { "age": -1 } })
        .execute(&txn)
        .unwrap_err();
    accounts
        .find(rawdoc! { "_id": "good" })
        .replace(doc! { "age": -1 })
        .execute(&txn)
        .unwrap_err();
    accounts
        .upsert_many(vec![doc! { "_id": "good", "age": -1 }])
        .execute(&txn)
        .unwrap_err();
    accounts
        .upsert_many(vec![doc! { "_id": "new", "age": -1 }])
        .execute(&txn)
        .unwrap_err();

    assert!(log.lock().unwrap().is_empty(), "fired: {log:?}");
}

#[test]
fn accepted_writes_fire_before_and_after_triggers() {
    let (db, _dir) = guarded_db();
    let log = bind_recorder(&db);
    let accounts = db.collection(COLLECTION);
    let txn = db.begin(false).unwrap();

    accounts
        .insert_one(doc! { "_id": "new", "age": 1 })
        .execute(&txn)
        .unwrap();
    accounts
        .find(rawdoc! { "_id": "new" })
        .update(rawdoc! { "$set": { "age": 2 } })
        .execute(&txn)
        .unwrap();
    accounts
        .find(rawdoc! { "_id": "new" })
        .replace(doc! { "age": 3 })
        .execute(&txn)
        .unwrap();
    accounts
        .find(rawdoc! { "_id": "new" })
        .delete()
        .execute(&txn)
        .unwrap();

    assert_eq!(
        *log.lock().unwrap(),
        [
            "inserting",
            "inserted",
            "updating",
            "updated",
            "updating",
            "updated",
            "deleting",
            "deleted"
        ]
    );
}

// ── Dangling bindings ───────────────────────────────────────────

#[test]
fn a_dangling_validator_blocks_every_write_verb() {
    let (db, _dir) = guarded_db();
    let accounts = db.collection(COLLECTION);
    assert!(accounts.validators().unregister("valid_age"));
    let txn = db.begin(false).unwrap();

    accounts
        .insert_one(doc! { "_id": "new" })
        .execute(&txn)
        .unwrap_err();
    accounts
        .find(rawdoc! { "_id": "good" })
        .update(rawdoc! { "$set": { "age": 1 } })
        .execute(&txn)
        .unwrap_err();
    accounts
        .find(rawdoc! { "_id": "good" })
        .replace(doc! { "age": 1 })
        .execute(&txn)
        .unwrap_err();
    accounts
        .upsert_many(vec![doc! { "_id": "good", "age": 1 }])
        .execute(&txn)
        .unwrap_err();
    accounts
        .merge_many(vec![doc! { "_id": "good", "age": 1 }])
        .execute(&txn)
        .unwrap_err();
}

// ── Statements are not atomic (documented in scripting.md) ──────

#[test]
fn a_rejected_insert_many_keeps_its_earlier_documents() {
    // Documents are validated and written one at a time, so the ones before the
    // rejected document stay in the transaction until it is rolled back.
    let (db, _dir) = guarded_db();
    let txn = db.begin(false).unwrap();
    db.collection(COLLECTION)
        .insert_many(vec![
            doc! { "_id": "first", "age": 1 },
            doc! { "_id": "second", "age": -1 },
            doc! { "_id": "third", "age": 3 },
        ])
        .execute(&txn)
        .unwrap_err();

    assert!(stored(&db, &txn, "first").is_some());
    assert!(stored(&db, &txn, "second").is_none());
    assert!(stored(&db, &txn, "third").is_none());

    txn.rollback().unwrap();
    let txn = db.begin(true).unwrap();
    assert!(stored(&db, &txn, "first").is_none());
}
