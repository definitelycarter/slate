//! Numeric `_id`s that are equal but of different types (#144). `1_i32`, `1_i64`
//! and `1.0` have different keys, but every write treats them as one `_id`: an
//! insert is refused, and an upsert, merge, import or trigger write reaches the
//! document already stored, whose `_id` keeps its type.
//!
//! Stores written before this rule can hold such duplicates. [`db_with_ids`]
//! builds one through the engine, whose `put` still writes the exact key it is given.

mod common;

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use bson::{Bson, Document, RawDocumentBuf, doc, rawdoc};
use common::db_with_ids;
use slate_db::v2::{IndexOptions, TriggerFunction};
use slate_db::{
    DEFAULT_CF, Database, DatabaseBuilder, DbError, ExportOptions, ImportOptions, OnCollision,
    TriggerCtx, TriggerError,
};
use slate_store::{MemoryStore, RedbStore, Store};
use tempfile::TempDir;

const TWO_53: i64 = 1 << 53;
/// 2^63, which `i64::MAX` rounds to as an `f64`.
const TWO_63: f64 = 9_223_372_036_854_775_808.0;

/// Each inner list is one value, in every form an `_id` can store it.
fn equal_ids() -> Vec<Vec<Bson>> {
    let mut values: Vec<Vec<Bson>> = [1, -7, i32::MAX, i32::MIN]
        .into_iter()
        .map(|n| {
            vec![
                Bson::Int32(n),
                Bson::Int64(n.into()),
                Bson::Double(n.into()),
            ]
        })
        .collect();
    values.push(vec![
        Bson::Int32(0),
        Bson::Int64(0),
        Bson::Double(0.0),
        Bson::Double(-0.0),
    ]);
    for n in [
        i64::from(i32::MAX) + 1,
        TWO_53 - 1,
        TWO_53,
        TWO_53 + 2,
        -TWO_53,
        i64::MIN,
    ] {
        values.push(vec![Bson::Int64(n), Bson::Double(n as f64)]);
    }
    values
}

/// Every ordered pair of different forms of one value.
fn equal_pairs() -> Vec<(Bson, Bson)> {
    let mut pairs = Vec::new();
    for forms in equal_ids() {
        for (i, a) in forms.iter().enumerate() {
            for (j, b) in forms.iter().enumerate() {
                if i != j {
                    pairs.push((a.clone(), b.clone()));
                }
            }
        }
    }
    pairs
}

/// A database with collection `t`: `n` indexed, `u` in a sparse unique index.
fn setup<S: Store + Send + Sync + 'static>(db: Database<S>) -> Database<S> {
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let t = db.collection("t");
    t.indexes()
        .create("n", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    t.indexes()
        .create("u", IndexOptions::unique().sparse())
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn memory() -> Database<MemoryStore> {
    setup(DatabaseBuilder::new().open(MemoryStore::new()).unwrap())
}

fn redb() -> (Database<RedbStore>, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = RedbStore::open(&dir.path().join("db.redb")).unwrap();
    (setup(DatabaseBuilder::new().open(store).unwrap()), dir)
}

fn raw(doc: &Document) -> RawDocumentBuf {
    RawDocumentBuf::try_from(doc).unwrap()
}

/// `doc!`s as text, which tells `-0.0` from `0.0` and an `Int32` from an `Int64`.
fn shown(docs: &[Document]) -> Vec<String> {
    docs.iter().map(|d| format!("{d:?}")).collect()
}

/// Every stored document, by a scan in key order, after checking that the indexes
/// match the records.
fn stored<S: Store + Send + Sync + 'static>(db: &Database<S>) -> Vec<Document> {
    let report = db.verify(DEFAULT_CF, "t").unwrap();
    assert!(report.issues.is_empty(), "{:?}", report.issues);
    let txn = db.begin(true).unwrap();
    let t = db.collection("t");
    let find = t.find(doc! {});
    let rows = find.iter::<Document>(&txn).unwrap();
    rows.map(|d| d.unwrap()).collect()
}

#[track_caller]
fn assert_stored<S: Store + Send + Sync + 'static>(
    db: &Database<S>,
    expected: &[Document],
    what: &str,
) {
    assert_eq!(shown(&stored(db)), shown(expected), "{what}");
}

fn insert<S: Store>(db: &Database<S>, docs: Vec<Document>) -> Result<u64, DbError> {
    let txn = db.begin(false)?;
    let affected = db.collection("t").insert_many(docs).execute(&txn)?.affected;
    txn.commit()?;
    Ok(affected)
}

fn clear<S: Store>(db: &Database<S>) {
    let txn = db.begin(false).unwrap();
    let t = db.collection("t");
    t.find(doc! {}).delete().execute(&txn).unwrap();
    txn.commit().unwrap();
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Upsert,
    Merge,
}

fn upsert<S: Store>(db: &Database<S>, kind: Kind, docs: Vec<Document>) -> u64 {
    let txn = db.begin(false).unwrap();
    let t = db.collection("t");
    let write = match kind {
        Kind::Upsert => t.upsert_many(docs),
        Kind::Merge => t.merge_many(docs),
    };
    let affected = write.execute(&txn).unwrap().affected;
    txn.commit().unwrap();
    affected
}

/// The bare name of an id's type, as the error gives it.
fn type_name(id: &Bson) -> String {
    format!("{:?}", id.element_type())
}

fn check_inserts<S: Store + Send + Sync + 'static>(db: &Database<S>) {
    for (a, b) in equal_pairs() {
        let what = format!("stored {a:?}, inserted {b:?}");
        let first = doc! { "_id": a.clone(), "n": 1, "u": "first" };
        insert(db, vec![first.clone()]).unwrap();

        // The transaction is committed after the failure, so anything the failed
        // insert had written would show, index entries included.
        let txn = db.begin(false).unwrap();
        let second = doc! { "_id": b.clone(), "n": 2, "u": "second" };
        let err = db
            .collection("t")
            .insert_one(second)
            .execute(&txn)
            .unwrap_err();
        txn.commit().unwrap();
        let DbError::DuplicateKey(message) = err else {
            panic!("{what}: {err:?}");
        };
        // Names the clashing id, and both types.
        assert!(message.contains(&type_name(&a)), "{what}: {message}");
        assert!(message.contains(&type_name(&b)), "{what}: {message}");
        assert_stored(db, &[first], &what);

        clear(db);
    }
}

#[test]
fn an_insert_is_refused_when_an_equal_id_is_stored() {
    check_inserts(&memory());
    check_inserts(&redb().0);
}

#[test]
fn a_batch_cannot_insert_two_equal_ids() {
    for (a, b) in equal_pairs() {
        let db = memory();
        let batch = vec![doc! { "_id": a.clone() }, doc! { "_id": b.clone() }];
        let result = insert(&db, batch);
        assert!(
            matches!(result, Err(DbError::DuplicateKey(_))),
            "{a:?}, {b:?}: {result:?}"
        );
        assert_stored(&db, &[], "rolled back");
    }
}

fn check_upserts<S: Store + Send + Sync + 'static>(db: &Database<S>) {
    for kind in [Kind::Upsert, Kind::Merge] {
        for (a, b) in equal_pairs() {
            let what = format!("{kind:?}: stored {a:?}, given {b:?}");
            insert(db, vec![doc! { "_id": a.clone(), "n": 1, "u": "x" }]).unwrap();
            let update = doc! { "_id": b.clone(), "n": 2 };
            assert_eq!(upsert(db, kind, vec![update]), 1, "{what}");
            let expected = match kind {
                Kind::Upsert => doc! { "_id": a.clone(), "n": 2 },
                Kind::Merge => doc! { "_id": a.clone(), "n": 2, "u": "x" },
            };
            assert_stored(db, &[expected], &what);

            clear(db);

            // Two in one batch: the second updates what the first inserted.
            let batch = vec![
                doc! { "_id": a.clone(), "n": 1 },
                doc! { "_id": b.clone(), "n": 2 },
            ];
            assert_eq!(upsert(db, kind, batch), 2, "{what}");
            assert_stored(db, &[doc! { "_id": a.clone(), "n": 2 }], &what);

            clear(db);
        }
    }
}

#[test]
fn upsert_and_merge_update_the_document_with_an_equal_id() {
    check_upserts(&memory());
    check_upserts(&redb().0);
}

/// Equal means exactly the same value: ids that `=` on any other field would
/// confuse are still separate ids.
#[test]
fn ids_of_different_values_stay_separate() {
    let ids = [
        Bson::Int64(TWO_53),
        Bson::Int64(TWO_53 + 1),
        Bson::Double((TWO_53 + 2) as f64),
        Bson::Int64(i64::MAX - 1),
        Bson::Int64(i64::MAX),
        Bson::Double(TWO_63),
        Bson::Int64(i64::MIN + 1),
        Bson::Double(-TWO_63),
        Bson::Int32(1),
        Bson::Double(1.5),
        Bson::Double(f64::NAN),
        Bson::Double(f64::INFINITY),
        Bson::Boolean(true),
        Bson::DateTime(bson::DateTime::from_millis(1)),
        "1".into(),
    ];
    let docs = || ids.iter().map(|id| doc! { "_id": id.clone() }).collect();
    let db = memory();
    assert_eq!(insert(&db, docs()).unwrap(), ids.len() as u64);
    assert_eq!(stored(&db).len(), ids.len());
    for kind in [Kind::Upsert, Kind::Merge] {
        let db = memory();
        upsert(&db, kind, docs());
        assert_eq!(stored(&db).len(), ids.len(), "{kind:?}");
    }
}

/// Duplicates already in a store are left alone: a write takes the one with the
/// type as given, and another insert is refused.
#[test]
fn stored_duplicates_are_left_alone() {
    let ids = [Bson::Double(1.0), Bson::Int32(1), Bson::Int64(1)];
    for kind in [Kind::Upsert, Kind::Merge] {
        let (db, _dir) = db_with_ids(&ids);
        for (n, id) in ids.iter().enumerate() {
            let what = format!("{kind:?} {id:?}");
            upsert(&db, kind, vec![doc! { "_id": id.clone(), "n": 10 }]);
            let mut expected: Vec<Document> = stored(&db);
            assert_eq!(expected.len(), 3, "{what}");
            let changed = expected.remove(n);
            assert_eq!(changed, doc! { "_id": id.clone(), "n": 10 }, "{what}");
            upsert(&db, kind, vec![doc! { "_id": id.clone(), "n": n as i32 }]);
        }
        let result = insert(&db, vec![doc! { "_id": 1_i64 }]);
        assert!(matches!(result, Err(DbError::DuplicateKey(_))));
        assert_eq!(stored(&db).len(), 3);
    }

    // The documented way to remove one.
    let (db, _dir) = db_with_ids(&ids);
    let txn = db.begin(false).unwrap();
    db.collection("t")
        .find(doc! { "_id": 1_i64 })
        .delete()
        .one()
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    assert_stored(
        &db,
        &[doc! { "_id": 1.0, "n": 0 }, doc! { "_id": 1, "n": 1 }],
        "after the delete",
    );
}

/// An expired document blocks neither an insert nor an upsert of an equal id, and
/// is removed by it, so the unique value it held is free again and nothing of it
/// is left to purge.
#[test]
fn an_expired_equal_id_is_replaced() {
    for (a, b) in equal_pairs() {
        for kind in [None, Some(Kind::Upsert), Some(Kind::Merge)] {
            let what = format!("{kind:?}: expired {a:?}, given {b:?}");
            let now = Arc::new(AtomicI64::new(1_000));
            let clock = Arc::clone(&now);
            let db = setup(
                DatabaseBuilder::new()
                    .with_clock(move || clock.load(Ordering::Relaxed))
                    .open(MemoryStore::new())
                    .unwrap(),
            );
            let ttl = bson::DateTime::from_millis(2_000);
            let old = doc! { "_id": a.clone(), "n": 1, "u": "x", "old": true, "ttl": ttl };
            insert(&db, vec![old]).unwrap();
            now.store(3_000, Ordering::Relaxed);

            let new = doc! { "_id": b.clone(), "n": 2, "u": "x" };
            match kind {
                None => insert(&db, vec![new.clone()]).unwrap(),
                Some(kind) => upsert(&db, kind, vec![new.clone()]),
            };
            assert_stored(&db, &[new], &what);
            assert_eq!(db.purge_expired(DEFAULT_CF, "t").unwrap(), 0, "{what}");
        }
    }
}

/// Memory and redb run write transactions one at a time, so the second of two
/// concurrent inserts sees the first. (For RocksDB, see `isolation.rs`.)
fn check_concurrent_inserts<S: Store + Send + Sync + 'static>(db: &Database<S>) {
    let (beginning, begun) = mpsc::channel();
    let first = db.begin(false).unwrap();
    std::thread::scope(|scope| {
        let second = scope.spawn(move || {
            beginning.send(()).unwrap();
            let txn = db.begin(false).unwrap();
            let t = db.collection("t");
            let insert = t.insert_one(doc! { "_id": 1_i64 });
            let result = insert.execute(&txn).map(|r| r.affected);
            txn.commit().unwrap();
            result
        });
        begun.recv().unwrap();
        // Time for the other thread to reach `begin`, which blocks it there.
        std::thread::sleep(Duration::from_millis(50));
        db.collection("t")
            .insert_one(doc! { "_id": 1_i32 })
            .execute(&first)
            .unwrap();
        first.commit().unwrap();
        let result = second.join().unwrap();
        assert!(
            matches!(result, Err(DbError::DuplicateKey(_))),
            "{result:?}"
        );
    });
    assert_stored(db, &[doc! { "_id": 1_i32 }], "after both");
}

#[test]
fn concurrent_inserts_of_equal_ids_cannot_both_commit() {
    check_concurrent_inserts(&memory());
    check_concurrent_inserts(&redb().0);
}

// ── Triggers ────────────────────────────────────────────────────

/// Run `body` as a trigger, from an insert into another collection.
fn in_trigger<S: Store + Send + Sync + 'static>(
    db: &Database<S>,
    body: impl Fn(&TriggerCtx<'_>) -> Result<(), TriggerError> + Send + Sync + 'static,
) {
    let txn = db.begin(false).unwrap();
    db.collections().create("source").execute(&txn).unwrap();
    let source = db.collection("source");
    source
        .triggers()
        .register("act", move |ctx: &TriggerCtx<'_>| match ctx.action() {
            "inserted" => body(ctx),
            _ => Ok(()),
        });
    source
        .triggers()
        .create("act", TriggerFunction::from_name("act"))
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    let txn = db.begin(false).unwrap();
    source.insert_one(doc! {}).execute(&txn).unwrap();
    txn.commit().unwrap();
}

#[test]
fn a_trigger_reaches_the_document_with_an_equal_id() {
    for (a, b) in equal_pairs() {
        let what = format!("stored {a:?}, given {b:?}");
        let seed = doc! { "_id": a.clone(), "n": 1, "u": "x" };
        // `_id` isn't first: `put` keeps the fields in the order given.
        let given = raw(&doc! { "n": 2, "_id": b.clone() });

        let db = memory();
        insert(&db, vec![seed.clone()]).unwrap();
        let doc = given.clone();
        in_trigger(&db, move |ctx| ctx.put("t", &doc));
        assert_stored(&db, &[doc! { "n": 2, "_id": a.clone() }], &what);

        let db = memory();
        insert(&db, vec![seed.clone()]).unwrap();
        let doc = given.clone();
        in_trigger(&db, move |ctx| ctx.merge("t", &doc));
        assert_stored(&db, &[doc! { "_id": a.clone(), "n": 2, "u": "x" }], &what);

        // `get` sees what `put` would replace, and `delete` removes it.
        let db = memory();
        insert(&db, vec![seed.clone()]).unwrap();
        let expected = raw(&seed);
        in_trigger(&db, move |ctx| {
            let id = given.get("_id").unwrap().unwrap();
            assert_eq!(ctx.get("t", id)?.as_ref(), Some(&expected));
            ctx.delete("t", id)?;
            assert_eq!(ctx.get("t", id)?, None);
            Ok(())
        });
        assert_stored(&db, &[], &what);
    }
}

#[test]
fn a_trigger_takes_the_stored_duplicate_of_the_type_given() {
    let ids = [Bson::Double(1.0), Bson::Int32(1), Bson::Int64(1)];
    let (db, _dir) = db_with_ids(&ids);
    in_trigger(&db, |ctx| {
        ctx.put("t", &rawdoc! { "_id": 1_i32, "n": 10 })?;
        ctx.merge("t", &rawdoc! { "_id": 1_i64, "n": 20 })?;
        ctx.delete("t", bson::raw::RawBsonRef::Double(1.0))
    });
    assert_stored(
        &db,
        &[
            doc! { "_id": 1_i32, "n": 10 },
            doc! { "_id": 1_i64, "n": 20 },
        ],
        "each its own",
    );
}

/// A trigger's `put` or `merge` of a new document replaces an expired equal id,
/// as an insert does.
#[test]
fn a_trigger_replaces_an_expired_equal_id() {
    for merge in [false, true] {
        let db = memory();
        let past = bson::DateTime::from_millis(1);
        insert(
            &db,
            vec![doc! { "_id": 1_i32, "u": "x", "old": true, "ttl": past }],
        )
        .unwrap();
        let new = rawdoc! { "_id": 1_i64, "u": "x" };
        in_trigger(&db, move |ctx| match merge {
            true => ctx.merge("t", &new),
            false => ctx.put("t", &new),
        });
        assert_stored(&db, &[doc! { "_id": 1_i64, "u": "x" }], "replaced");
        assert_eq!(db.purge_expired(DEFAULT_CF, "t").unwrap(), 0);
    }
}

// ── Import ──────────────────────────────────────────────────────

fn import<S: Store + Send + Sync + 'static>(
    db: &Database<S>,
    dump: &TempDir,
    on_collision: OnCollision,
) -> Result<u64, DbError> {
    let options = ImportOptions {
        on_collision,
        ..Default::default()
    };
    db.import(dump.path(), options).map(|r| r.total_documents())
}

/// Import into a database that holds `target`.
fn check_import(
    dump: &TempDir,
    target: &[Document],
    clash: &str,
    skipped: (u64, &[Document]),
    overwritten: &[Document],
) {
    let db = memory();
    insert(&db, target.to_vec()).unwrap();
    let err = import(&db, dump, OnCollision::Error).unwrap_err();
    assert!(
        matches!(&err, DbError::DuplicateKey(m) if m.contains(clash)),
        "{err:?}"
    );
    assert_stored(&db, target, "Error rolls back");

    let db = memory();
    insert(&db, target.to_vec()).unwrap();
    assert_eq!(import(&db, dump, OnCollision::Skip).unwrap(), skipped.0);
    assert_stored(&db, skipped.1, "Skip keeps the first");

    let db = memory();
    insert(&db, target.to_vec()).unwrap();
    import(&db, dump, OnCollision::Overwrite).unwrap();
    assert_stored(&db, overwritten, "Overwrite keeps the last");
}

#[test]
fn an_import_treats_a_stored_equal_id_as_a_collision() {
    let source = memory();
    insert(
        &source,
        vec![doc! { "_id": 7_i64, "n": 2 }, doc! { "_id": 8_i64, "n": 3 }],
    )
    .unwrap();
    let dump = tempfile::tempdir().unwrap();
    source
        .export(dump.path(), ExportOptions::default())
        .unwrap();
    check_import(
        &dump,
        &[doc! { "_id": 7_i32, "n": 1 }],
        "7",
        (
            1,
            &[doc! { "_id": 7_i32, "n": 1 }, doc! { "_id": 8_i64, "n": 3 }],
        ),
        &[doc! { "_id": 7_i32, "n": 2 }, doc! { "_id": 8_i64, "n": 3 }],
    );
}

/// A store that holds duplicates still exports. Its dump is read in key order:
/// the double, then the `Int32`, then the `Int64`.
#[test]
fn an_import_treats_equal_ids_in_one_dump_as_a_collision() {
    let (source, _dir) = db_with_ids(&[Bson::Double(7.0), Bson::Int32(7), Bson::Int64(7)]);
    let dump = tempfile::tempdir().unwrap();
    source
        .export(dump.path(), ExportOptions::default())
        .unwrap();
    check_import(
        &dump,
        &[],
        "7",
        (1, &[doc! { "_id": 7.0, "n": 0 }]),
        &[doc! { "_id": 7.0, "n": 2 }],
    );
}

/// The same across batches, which hold 1000 documents each.
#[test]
fn an_import_treats_equal_ids_in_different_batches_as_a_collision() {
    let mut ids: Vec<Bson> = (0..1500).map(Bson::Int32).collect();
    ids.push(Bson::Int64(3));
    let (source, _dir) = db_with_ids(&ids);
    let dump = tempfile::tempdir().unwrap();
    source
        .export(dump.path(), ExportOptions::default())
        .unwrap();

    let first: Vec<Document> = (0..1500).map(|n| doc! { "_id": n, "n": n }).collect();
    let mut last = first.clone();
    last[3] = doc! { "_id": 3, "n": 1500 };
    check_import(&dump, &[], "3", (1500, &first), &last);
}
