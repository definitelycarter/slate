//! Writes a trigger makes through its context are validated like user writes.
//!
//! `ctx.put` and `ctx.merge` run the *target* collection's validators on the
//! document as it will be stored. A rejection fails the trigger, and so the
//! user write that fired it. A trigger's writes do not fire the target
//! collection's triggers (see `scripting.md`).
//!
//! Every test runs on the memory and the redb store.

use std::sync::{Arc, Mutex};

use bson::{Document, RawDocumentBuf, doc, rawdoc};
use slate_db::v2::{TriggerFunction, ValidatorFunction};
use slate_db::{
    Database, DatabaseBuilder, DbError, TriggerCtx, TriggerError, ValidatorCtx, Verdict,
};
use slate_store::{MemoryStore, RedbStore, Store};

/// Where user writes go. Its trigger writes into [`AUDIT`] or into itself.
const USERS: &str = "users";
/// A second collection a trigger writes into.
const AUDIT: &str = "audit";

type Txn<'db, S> = slate_db::DatabaseTransaction<'db, S>;

/// Run `test` once against a fresh memory database and once against a fresh
/// redb database.
fn on_each_store(test: impl Fn(&dyn Fn() -> Fixture)) {
    test(&|| Fixture::Memory(open(MemoryStore::new())));
    test(&|| {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(&dir.path().join("db.redb")).unwrap();
        Fixture::Redb {
            db: open(store),
            _dir: dir,
        }
    });
}

fn open<S: Store + Send + Sync + 'static>(store: S) -> Database<S> {
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create(USERS).execute(&txn).unwrap();
    db.collections().create(AUDIT).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

/// A database on one of the two stores. The temp dir keeps redb's file alive.
enum Fixture {
    Memory(Database<MemoryStore>),
    Redb {
        db: Database<RedbStore>,
        _dir: tempfile::TempDir,
    },
}

/// Dispatch `$body` with `$db` bound to the fixture's database, whatever its
/// store type.
macro_rules! with_db {
    ($fixture:expr, |$db:ident| $body:expr) => {
        match &$fixture {
            Fixture::Memory($db) => $body,
            Fixture::Redb { db: $db, .. } => $body,
        }
    };
}

/// Bind `valid_age` (rejects a negative `age`) to `collection`.
fn guard<S: Store + Send + Sync + 'static>(db: &Database<S>, collection: &str) {
    db.collection(collection)
        .validators()
        .register("valid_age", |ctx: &ValidatorCtx<'_>| {
            Ok(match ctx.doc().get_i32("age") {
                Ok(age) if age < 0 => Verdict::reject("age must not be negative"),
                _ => Verdict::Accept,
            })
        });
    bind_validator(db, collection, "valid_age");
}

fn bind_validator<S: Store + Send + Sync + 'static>(
    db: &Database<S>,
    collection: &str,
    name: &str,
) {
    let txn = db.begin(false).unwrap();
    db.collection(collection)
        .validators()
        .create(name, ValidatorFunction::from_name(name))
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
}

/// Register `body` as trigger `name` and bind it to `collection`.
fn bind_trigger<S: Store + Send + Sync + 'static>(
    db: &Database<S>,
    collection: &str,
    name: &str,
    body: impl Fn(&TriggerCtx<'_>) -> Result<(), TriggerError> + Send + Sync + 'static,
) {
    let handle = db.collection(collection);
    handle.triggers().register(name, body);
    let txn = db.begin(false).unwrap();
    handle
        .triggers()
        .create(name, TriggerFunction::from_name(name))
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
}

/// A trigger that, on `action`, puts `doc` into `target`.
fn putter(
    action: &'static str,
    target: &'static str,
    doc: Document,
) -> impl Fn(&TriggerCtx<'_>) -> Result<(), TriggerError> + Send + Sync + 'static {
    let raw = RawDocumentBuf::try_from(&doc).unwrap();
    move |ctx: &TriggerCtx<'_>| {
        if ctx.action() == action {
            ctx.put(target, &raw)?;
        }
        Ok(())
    }
}

fn stored<S: Store>(
    db: &Database<S>,
    txn: &Txn<'_, S>,
    collection: &str,
    id: &str,
) -> Option<RawDocumentBuf> {
    db.collection(collection)
        .find(rawdoc! { "_id": id })
        .iter_raw(txn)
        .unwrap()
        .next()
        .transpose()
        .unwrap()
}

fn insert_user<S: Store>(db: &Database<S>, txn: &Txn<'_, S>, id: &str) -> Result<u64, DbError> {
    db.collection(USERS)
        .insert_one(doc! { "_id": id, "age": 1 })
        .execute(txn)
        .map(|r| r.affected)
}

/// Insert user `u1`, which must fail with an error mentioning `expected`; then
/// roll back and check that neither `u1` nor the trigger's `target/id` landed.
fn assert_insert_fails_and_rolls_back<S: Store>(
    db: &Database<S>,
    expected: &str,
    target: &str,
    id: &str,
) {
    let txn = db.begin(false).unwrap();
    let err = insert_user(db, &txn, "u1").expect_err("the trigger's write must fail the insert");
    assert!(
        err.to_string().contains(expected),
        "unexpected error: {err}"
    );
    assert!(
        stored(db, &txn, target, id).is_none(),
        "the rejected trigger write must not land"
    );
    txn.rollback().unwrap();

    let txn = db.begin(true).unwrap();
    assert!(stored(db, &txn, USERS, "u1").is_none());
    assert!(stored(db, &txn, target, id).is_none());
}

// ── An invalid trigger write fails the user write ───────────────

#[test]
fn a_trigger_put_into_another_collection_is_validated() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            guard(db, AUDIT);
            bind_trigger(
                db,
                USERS,
                "audit",
                putter("inserted", AUDIT, doc! { "_id": "a1", "age": -9 }),
            );
            assert_insert_fails_and_rolls_back(db, "age must not be negative", AUDIT, "a1");
        })
    });
}

#[test]
fn a_trigger_put_into_its_own_collection_is_validated() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            guard(db, USERS);
            bind_trigger(
                db,
                USERS,
                "shadow",
                putter("inserted", USERS, doc! { "_id": "shadow", "age": -9 }),
            );
            assert_insert_fails_and_rolls_back(db, "age must not be negative", USERS, "shadow");
        })
    });
}

#[test]
fn a_before_trigger_put_is_validated_too() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            guard(db, AUDIT);
            bind_trigger(
                db,
                USERS,
                "audit",
                putter("inserting", AUDIT, doc! { "_id": "a1", "age": -9 }),
            );
            assert_insert_fails_and_rolls_back(db, "age must not be negative", AUDIT, "a1");
        })
    });
}

#[test]
fn a_trigger_merge_is_validated_on_the_merged_document() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            // `a1` is valid; the merge only sets `age`, so the validator must see
            // the merged result to reject it.
            let txn = db.begin(false).unwrap();
            db.collection(AUDIT)
                .insert_one(doc! { "_id": "a1", "name": "Ada", "age": 30 })
                .execute(&txn)
                .unwrap();
            txn.commit().unwrap();
            guard(db, AUDIT);
            let patch = rawdoc! { "_id": "a1", "age": -9 };
            bind_trigger(db, USERS, "audit", move |ctx: &TriggerCtx<'_>| {
                if ctx.action() == "inserted" {
                    ctx.merge(AUDIT, &patch)?;
                }
                Ok(())
            });

            let txn = db.begin(false).unwrap();
            let err = insert_user(db, &txn, "u1").unwrap_err();
            assert!(
                err.to_string().contains("age must not be negative"),
                "{err}"
            );
            let a1 = stored(db, &txn, AUDIT, "a1").unwrap();
            assert_eq!(a1.get_i32("age").unwrap(), 30, "the merge must not land");
        })
    });
}

#[test]
fn a_trigger_cannot_swallow_a_rejection() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            guard(db, AUDIT);
            let bad = rawdoc! { "_id": "a1", "age": -9 };
            bind_trigger(db, USERS, "audit", move |ctx: &TriggerCtx<'_>| {
                if ctx.action() == "inserted" {
                    // Ignore the rejection: the user write must still fail.
                    let _ = ctx.put(AUDIT, &bad);
                }
                Ok(())
            });
            assert_insert_fails_and_rolls_back(db, "age must not be negative", AUDIT, "a1");
        })
    });
}

#[test]
fn the_trigger_sees_a_rejection_as_invalid() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            guard(db, AUDIT);
            let seen = Arc::new(Mutex::new(None));
            let sink = Arc::clone(&seen);
            let bad = rawdoc! { "_id": "a1", "age": -9 };
            bind_trigger(db, USERS, "audit", move |ctx: &TriggerCtx<'_>| {
                if ctx.action() == "inserted" {
                    let result = ctx.put(AUDIT, &bad);
                    *sink.lock().unwrap() = Some(matches!(result, Err(TriggerError::Invalid(_))));
                    result?;
                }
                Ok(())
            });
            let txn = db.begin(false).unwrap();
            insert_user(db, &txn, "u1").unwrap_err();
            assert_eq!(*seen.lock().unwrap(), Some(true));
        })
    });
}

// ── Valid trigger writes still land ─────────────────────────────

#[test]
fn a_valid_trigger_write_lands() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            guard(db, USERS);
            guard(db, AUDIT);
            bind_trigger(
                db,
                USERS,
                "audit",
                putter("inserted", AUDIT, doc! { "_id": "a1", "age": 7 }),
            );
            let txn = db.begin(false).unwrap();
            assert_eq!(insert_user(db, &txn, "u1").unwrap(), 1);
            txn.commit().unwrap();

            let txn = db.begin(true).unwrap();
            assert!(stored(db, &txn, USERS, "u1").is_some());
            assert_eq!(
                stored(db, &txn, AUDIT, "a1")
                    .unwrap()
                    .get_i32("age")
                    .unwrap(),
                7
            );
        })
    });
}

#[test]
fn a_trigger_delete_is_not_validated() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            // A delete stores nothing, so even a dangling validator on the
            // target does not block it (as for a user delete).
            let txn = db.begin(false).unwrap();
            db.collection(AUDIT)
                .insert_one(doc! { "_id": "a1", "age": 1 })
                .execute(&txn)
                .unwrap();
            txn.commit().unwrap();
            bind_validator(db, AUDIT, "never_registered");
            bind_trigger(db, USERS, "cleanup", |ctx: &TriggerCtx<'_>| {
                if ctx.action() == "inserted" {
                    ctx.delete(AUDIT, bson::raw::RawBsonRef::String("a1"))?;
                }
                Ok(())
            });
            let txn = db.begin(false).unwrap();
            insert_user(db, &txn, "u1").unwrap();
            assert!(stored(db, &txn, AUDIT, "a1").is_none());
        })
    });
}

// ── Dangling validators ─────────────────────────────────────────

#[test]
fn a_dangling_validator_on_the_target_aborts_the_trigger_write() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            bind_validator(db, AUDIT, "never_registered");
            bind_trigger(
                db,
                USERS,
                "audit",
                putter("inserted", AUDIT, doc! { "_id": "a1", "age": 7 }),
            );
            assert_insert_fails_and_rolls_back(db, "not registered", AUDIT, "a1");
        })
    });
}

// ── Trigger writes do not cascade ───────────────────────────────

#[test]
fn a_trigger_write_does_not_fire_the_targets_triggers() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            let log = Arc::new(Mutex::new(Vec::<String>::new()));
            let sink = Arc::clone(&log);
            bind_trigger(db, AUDIT, "record", move |ctx: &TriggerCtx<'_>| {
                sink.lock().unwrap().push(ctx.action().to_string());
                Ok(())
            });
            bind_trigger(
                db,
                USERS,
                "audit",
                putter("inserted", AUDIT, doc! { "_id": "a1", "age": 7 }),
            );
            let txn = db.begin(false).unwrap();
            insert_user(db, &txn, "u1").unwrap();
            assert!(stored(db, &txn, AUDIT, "a1").is_some());
            assert!(log.lock().unwrap().is_empty(), "fired: {log:?}");
        })
    });
}

#[test]
fn a_self_writing_trigger_does_not_recurse() {
    on_each_store(|fixture| {
        let fixture = fixture();
        with_db!(fixture, |db| {
            // Writing into its own collection would loop forever if trigger
            // writes fired triggers.
            let fired = Arc::new(Mutex::new(0_u32));
            let count = Arc::clone(&fired);
            bind_trigger(db, USERS, "echo", move |ctx: &TriggerCtx<'_>| {
                if ctx.action() == "inserted" {
                    *count.lock().unwrap() += 1;
                    ctx.put(USERS, &rawdoc! { "_id": "echo", "age": 1 })?;
                }
                Ok(())
            });
            let txn = db.begin(false).unwrap();
            insert_user(db, &txn, "u1").unwrap();
            assert_eq!(*fired.lock().unwrap(), 1);
            assert!(stored(db, &txn, USERS, "echo").is_some());
        })
    });
}
