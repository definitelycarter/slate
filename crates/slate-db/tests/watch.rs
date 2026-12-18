//! Watch / stream (change-detection) integration tests across the 2×2 surface:
//! {BSON filter (`watch`/`stream`), SQL filter (`watch_query`/`stream_query`)}
//! × {callback push, cursor pull}. Register a filter, write, commit, and assert
//! the delivered batch — exercising the whole stack (front-end → mutation-node
//! capture → commit-time emit → callback or subscription buffer).

mod common;
use common::*;

use std::sync::{Arc, Mutex};

use bson::{Bson, doc};
use slate_db::v2::UdfFunction;
use slate_db::{ChangeEvent, Database, DatabaseBuilder, DbError, UdfError, Value, WatchStream};
use slate_store::MemoryStore;

const SENSORS: &str = "sensors";

/// A `Send + Sync` sink that records each delivered batch (one per commit).
type Batches = Arc<Mutex<Vec<Vec<ChangeEvent>>>>;

fn collector() -> (Batches, impl Fn(&[ChangeEvent]) + Send + Sync + 'static) {
    let batches: Batches = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&batches);
    let callback = move |events: &[ChangeEvent]| {
        sink.lock().unwrap().push(events.to_vec());
    };
    (batches, callback)
}

/// Number of batches delivered so far.
fn batch_count(b: &Batches) -> usize {
    b.lock().unwrap().len()
}

/// The single event in the single delivered batch (panics otherwise).
fn only_event(b: &Batches) -> ChangeEvent {
    let guard = b.lock().unwrap();
    assert_eq!(guard.len(), 1, "expected exactly one batch");
    assert_eq!(guard[0].len(), 1, "expected exactly one event in the batch");
    guard[0][0].clone()
}

fn insert(db: &Database<MemoryStore>, doc: bson::Document) {
    let txn = db.begin(false).unwrap();
    db.collection(SENSORS)
        .insert_one(doc)
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
}

fn update_temp(db: &Database<MemoryStore>, id: &str, temp: i32) {
    let txn = db.begin(false).unwrap();
    let filter = eq_filter("_id", Bson::String(id.into()));
    db.collection(SENSORS)
        .find(&filter)
        .update(doc! { "temp": temp })
        .one()
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
}

// ── Per-op match / no-match ──────────────────────────────────

#[test]
fn insert_matching_fires_insert_event() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    insert(&db, doc! { "_id": "a", "temp": 90 });

    match only_event(&batches) {
        ChangeEvent::Insert { doc } => assert_eq!(doc.get_i32("temp").unwrap(), 90),
        other => panic!("expected Insert, got {other:?}"),
    }
}

#[test]
fn insert_below_threshold_fires_nothing() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    insert(&db, doc! { "_id": "a", "temp": 50 });

    assert_eq!(
        batch_count(&batches),
        0,
        "no match → no batch (no empty batches)"
    );
}

#[test]
fn delete_in_set_fires_delete_event() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    insert(&db, doc! { "_id": "a", "temp": 90 });

    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    let txn = db.begin(false).unwrap();
    let filter = eq_filter("_id", Bson::String("a".into()));
    db.collection(SENSORS)
        .find(&filter)
        .delete()
        .one()
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    match only_event(&batches) {
        ChangeEvent::Delete { doc } => assert_eq!(doc.get_i32("temp").unwrap(), 90),
        other => panic!("expected Delete, got {other:?}"),
    }
}

#[test]
fn match_all_with_no_where_fires_on_every_write() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s")
        .watch(cb)
        .unwrap();

    insert(&db, doc! { "_id": "a", "temp": 1 });
    insert(&db, doc! { "_id": "b", "temp": 999 });

    assert_eq!(batch_count(&batches), 2);
}

// ── Set-transition recasting (update) ────────────────────────

#[test]
fn update_staying_in_set_carries_old_and_new() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    insert(&db, doc! { "_id": "a", "temp": 85 });

    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    update_temp(&db, "a", 95);

    match only_event(&batches) {
        ChangeEvent::Update { old, new } => {
            assert_eq!(old.get_i32("temp").unwrap(), 85);
            assert_eq!(new.get_i32("temp").unwrap(), 95);
        }
        other => panic!("expected Update, got {other:?}"),
    }
}

#[test]
fn update_entering_set_recasts_to_insert() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    insert(&db, doc! { "_id": "a", "temp": 50 }); // below threshold, not in set

    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    update_temp(&db, "a", 90); // crosses into the set

    match only_event(&batches) {
        ChangeEvent::Insert { doc } => assert_eq!(doc.get_i32("temp").unwrap(), 90),
        other => panic!("expected Insert (entered set), got {other:?}"),
    }
}

#[test]
fn update_leaving_set_recasts_to_delete() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    insert(&db, doc! { "_id": "a", "temp": 90 }); // in set

    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    update_temp(&db, "a", 50); // drops out of the set

    match only_event(&batches) {
        ChangeEvent::Delete { doc } => assert_eq!(doc.get_i32("temp").unwrap(), 90),
        other => panic!("expected Delete (left set), got {other:?}"),
    }
}

#[test]
fn update_outside_set_on_both_sides_fires_nothing() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    insert(&db, doc! { "_id": "a", "temp": 10 });

    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    update_temp(&db, "a", 20); // still below threshold

    assert_eq!(batch_count(&batches), 0);
}

// ── Coalesce by pk within a commit ───────────────────────────

#[test]
fn two_updates_to_same_doc_in_one_commit_coalesce() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    insert(&db, doc! { "_id": "a", "temp": 85 });

    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    // Two mutations to the same document inside ONE transaction.
    let txn = db.begin(false).unwrap();
    let filter = eq_filter("_id", Bson::String("a".into()));
    db.collection(SENSORS)
        .find(&filter)
        .update(doc! { "temp": 90 })
        .one()
        .execute(&txn)
        .unwrap();
    db.collection(SENSORS)
        .find(&filter)
        .update(doc! { "temp": 95 })
        .one()
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    // One net change: old from the first capture (85), new from the last (95).
    match only_event(&batches) {
        ChangeEvent::Update { old, new } => {
            assert_eq!(old.get_i32("temp").unwrap(), 85);
            assert_eq!(new.get_i32("temp").unwrap(), 95);
        }
        other => panic!("expected one coalesced Update, got {other:?}"),
    }
}

// ── Rollback drops events ────────────────────────────────────

#[test]
fn rollback_delivers_no_events() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    let txn = db.begin(false).unwrap();
    db.collection(SENSORS)
        .insert_one(doc! { "_id": "a", "temp": 90 })
        .execute(&txn)
        .unwrap();
    txn.rollback().unwrap();

    assert_eq!(
        batch_count(&batches),
        0,
        "rolled-back writes deliver nothing"
    );
}

// ── unwatch / Drop ───────────────────────────────────────────

#[test]
fn dropping_the_handle_stops_delivery() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    let handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    insert(&db, doc! { "_id": "a", "temp": 90 });
    assert_eq!(batch_count(&batches), 1);

    handle.unwatch(); // explicit unregister (same as drop)

    insert(&db, doc! { "_id": "b", "temp": 91 });
    assert_eq!(batch_count(&batches), 1, "no delivery after unwatch");
}

#[test]
fn watch_dropped_by_scope_unregisters() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    {
        let _handle = db
            .collection(SENSORS)
            .query("SELECT * FROM s WHERE s.temp > 80")
            .watch(cb)
            .unwrap();
        insert(&db, doc! { "_id": "a", "temp": 90 });
    } // _handle dropped here → unregistered

    insert(&db, doc! { "_id": "b", "temp": 90 });
    assert_eq!(batch_count(&batches), 1);
}

// ── Collection-drop independence ─────────────────────────────

#[test]
fn dropping_another_collection_does_not_disturb_a_watch() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    create_collection(&db, "other");

    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    // Dropping an unrelated collection proceeds (a watch holds no lock).
    let txn = db.begin(false).unwrap();
    db.collections().remove("other").execute(&txn).unwrap();
    txn.commit().unwrap();

    insert(&db, doc! { "_id": "a", "temp": 90 });
    assert_eq!(batch_count(&batches), 1);
}

#[test]
fn dropping_the_watched_collection_proceeds_and_goes_cold() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .watch(cb)
        .unwrap();

    // The watch must not block dropping its own collection.
    let txn = db.begin(false).unwrap();
    db.collections().remove(SENSORS).execute(&txn).unwrap();
    txn.commit().unwrap();

    assert_eq!(batch_count(&batches), 0);
}

// ── SQL filter parse / rejection ─────────────────────────────

#[test]
fn rejected_clauses_are_errors_at_registration() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let noop = |_: &[ChangeEvent]| {};

    assert!(
        db.collection(SENSORS)
            .query("SELECT * FROM s ORDER BY s.temp")
            .watch(noop)
            .is_err()
    );
    assert!(
        db.collection(SENSORS)
            .query("SELECT * FROM s GROUP BY s.temp")
            .watch(noop)
            .is_err()
    );
    assert!(
        db.collection(SENSORS)
            .query("SELECT VALUE c FROM c LIMIT 5")
            .watch(noop)
            .is_err()
    );
    assert!(
        db.collection(SENSORS)
            .query("SELECT s.temp FROM s")
            .watch(noop)
            .is_err()
    );
    assert!(
        db.collection(SENSORS)
            .query("SELECT * FROM s WHERE s.temp > @t")
            .watch(noop)
            .is_err()
    );
    // A bare WHERE filter is accepted.
    assert!(
        db.collection(SENSORS)
            .query("SELECT * FROM s WHERE s.temp > 80")
            .watch(noop)
            .is_ok()
    );
}

// ── UDFs in a watch filter ───────────────────────────────────
//
// A watch compiles its filter without the UDF bag or the collection's
// bindings, so a `udf.*` call could never resolve and the watch would silently
// never fire. Registration rejects it instead, even when the UDF is registered
// and bound on the collection.

/// `ident(x)` = `x`, unchanged.
fn ident(args: &[Value]) -> Result<Value, UdfError> {
    Ok(args.first().cloned().unwrap_or(Value::Undefined))
}

/// A database with `ident` registered and bound on `SENSORS`.
fn db_with_bound_udf() -> Database<MemoryStore> {
    let db = DatabaseBuilder::new()
        .with_udf("ident", ident)
        .open(MemoryStore::new())
        .unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create(SENSORS).execute(&txn).unwrap();
    db.collection(SENSORS)
        .functions()
        .create("ident", UdfFunction::from_name("ident"))
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn assert_udf_rejected<T>(result: Result<T, DbError>, name: &str) {
    match result {
        Err(DbError::InvalidQuery(msg)) => assert!(
            msg.contains(&format!("udf.{name}")) && msg.contains("watch filter"),
            "unexpected message: {msg}"
        ),
        Err(other) => panic!("expected an InvalidQuery error, got {other:?}"),
        Ok(_) => panic!("expected registration to fail for udf.{name}"),
    }
}

#[test]
fn watch_with_udf_in_where_is_rejected_at_registration() {
    let db = db_with_bound_udf();
    // The same query runs fine as a normal query, so the UDF is usable here.
    let txn = db.begin(false).unwrap();
    db.collection(SENSORS)
        .insert_one(doc! { "_id": "a", "g": 5 })
        .execute(&txn)
        .unwrap();
    let rows: Vec<bson::Document> = db
        .collection(SENSORS)
        .query("SELECT * FROM c WHERE udf.ident(c.g) = 5")
        .iter(&txn)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows.len(), 1);
    txn.commit().unwrap();

    let noop = |_: &[ChangeEvent]| {};
    assert_udf_rejected(
        db.collection(SENSORS)
            .query("SELECT * FROM c WHERE udf.ident(c.g) = 5")
            .watch(noop),
        "ident",
    );
}

#[test]
fn watch_with_nested_udf_is_rejected_at_registration() {
    let db = db_with_bound_udf();
    let noop = |_: &[ChangeEvent]| {};
    // Inside a built-in function's arguments.
    assert_udf_rejected(
        db.collection(SENSORS)
            .query("SELECT * FROM c WHERE ABS(udf.ident(c.g)) = 5")
            .watch(noop),
        "ident",
    );
    // Deeper in a boolean tree.
    assert_udf_rejected(
        db.collection(SENSORS)
            .query("SELECT * FROM c WHERE c.g > 0 AND NOT (udf.ident(c.g) < 3)")
            .watch(noop),
        "ident",
    );
    // Inside a subquery.
    assert_udf_rejected(
        db.collection(SENSORS)
            .query("SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags WHERE udf.ident(t) = 1)")
            .watch(noop),
        "ident",
    );
    // An unbound name is rejected the same way.
    assert_udf_rejected(
        db.collection(SENSORS)
            .query("SELECT * FROM c WHERE udf.missing(c.g) = 5")
            .watch(noop),
        "missing",
    );
}

#[test]
fn stream_with_udf_is_rejected_at_registration() {
    let db = db_with_bound_udf();
    assert_udf_rejected(
        db.collection(SENSORS)
            .query("SELECT * FROM c WHERE ABS(udf.ident(c.g)) = 5")
            .stream(),
        "ident",
    );
}

#[test]
fn watch_without_udf_still_fires_on_a_udf_database() {
    let db = db_with_bound_udf();
    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM c WHERE ABS(c.g) = 5")
        .watch(cb)
        .unwrap();
    insert(&db, doc! { "_id": "a", "g": -5 });
    match only_event(&batches) {
        ChangeEvent::Insert { doc } => assert_eq!(doc.get_i32("g").unwrap(), -5),
        other => panic!("expected Insert, got {other:?}"),
    }
}

// ── Unknown functions in a watch filter ──────────────────────
//
// A watch never plans its filter, and the evaluator reports an unknown function
// only per row, which a watch treats as a non-match. Registration rejects it
// instead, the same rule a query applies at plan time (#21).

fn assert_unknown_function_rejected<T>(result: Result<T, DbError>, name: &str) {
    match result {
        Err(DbError::InvalidQuery(msg)) => assert_eq!(msg, format!("unknown function: {name}")),
        Err(other) => panic!("expected an InvalidQuery error, got {other:?}"),
        Ok(_) => panic!("expected registration to fail for {name}"),
    }
}

#[test]
fn watch_with_unknown_function_is_rejected_at_registration() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let noop = |_: &[ChangeEvent]| {};
    assert_unknown_function_rejected(
        db.collection(SENSORS)
            .query("SELECT * FROM c WHERE NOSUCHFN(c.n)")
            .watch(noop),
        "NOSUCHFN",
    );
    // Nested in a builtin's arguments, lower-case, and inside a subquery.
    assert_unknown_function_rejected(
        db.collection(SENSORS)
            .query("SELECT * FROM c WHERE ABS(nosuchfn(c.n)) = 5")
            .watch(noop),
        "NOSUCHFN",
    );
    assert_unknown_function_rejected(
        db.collection(SENSORS)
            .query("SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags WHERE BAD(t))")
            .watch(noop),
        "BAD",
    );
    assert_unknown_function_rejected(
        db.collection(SENSORS)
            .query("SELECT * FROM c WHERE NOSUCHFN(c.n)")
            .stream(),
        "NOSUCHFN",
    );
}

#[test]
fn watch_with_known_functions_still_fires() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .query("SELECT * FROM c WHERE upper(c.s) = 'HOT' AND IS_NUMBER(c.temp)")
        .watch(cb)
        .unwrap();
    insert(&db, doc! { "_id": "a", "s": "hot", "temp": 90 });
    match only_event(&batches) {
        ChangeEvent::Insert { doc } => assert_eq!(doc.get_str("s").unwrap(), "hot"),
        other => panic!("expected Insert, got {other:?}"),
    }
}

// ── BSON-filter watch (`db.watch`) ───────────────────────────
//
// Same detection core as `watch_query`, just a `find`-style filter document
// instead of a SQL string. These assert the BSON front-end wires through and
// recasts at the set boundary identically.

#[test]
fn bson_watch_insert_matching_fires_insert() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    // `{ temp: { $gt: 80 } }` — the same filter `find` would take.
    let _handle = db
        .collection(SENSORS)
        .find(doc! { "temp": { "$gt": 80 } })
        .watch(cb)
        .unwrap();

    insert(&db, doc! { "_id": "a", "temp": 90 });

    match only_event(&batches) {
        ChangeEvent::Insert { doc } => assert_eq!(doc.get_i32("temp").unwrap(), 90),
        other => panic!("expected Insert, got {other:?}"),
    }
}

#[test]
fn bson_watch_below_threshold_fires_nothing() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .find(doc! { "temp": { "$gt": 80 } })
        .watch(cb)
        .unwrap();

    insert(&db, doc! { "_id": "a", "temp": 50 });

    assert_eq!(batch_count(&batches), 0, "no match → no batch");
}

#[test]
fn bson_watch_update_entering_set_recasts_to_insert() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    insert(&db, doc! { "_id": "a", "temp": 50 }); // not in set

    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .find(doc! { "temp": { "$gt": 80 } })
        .watch(cb)
        .unwrap();

    update_temp(&db, "a", 90); // crosses into the set

    match only_event(&batches) {
        ChangeEvent::Insert { doc } => assert_eq!(doc.get_i32("temp").unwrap(), 90),
        other => panic!("expected Insert (entered set), got {other:?}"),
    }
}

#[test]
fn bson_watch_update_leaving_set_recasts_to_delete() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    insert(&db, doc! { "_id": "a", "temp": 90 }); // in set

    let (batches, cb) = collector();
    let _handle = db
        .collection(SENSORS)
        .find(doc! { "temp": { "$gt": 80 } })
        .watch(cb)
        .unwrap();

    update_temp(&db, "a", 50); // drops out of the set

    match only_event(&batches) {
        ChangeEvent::Delete { doc } => assert_eq!(doc.get_i32("temp").unwrap(), 90),
        other => panic!("expected Delete (left set), got {other:?}"),
    }
}

#[test]
fn bson_watch_empty_filter_is_match_all() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let (batches, cb) = collector();
    // `{}` — match every document, the BSON match-all.
    let _handle = db.collection(SENSORS).find(doc! {}).watch(cb).unwrap();

    insert(&db, doc! { "_id": "a", "temp": 1 });
    insert(&db, doc! { "_id": "b", "temp": 999 });

    assert_eq!(batch_count(&batches), 2);
}

// ── Cursor (pull) delivery: `db.stream` / `db.stream_query` ───
//
// A stream is a long-lived subscription cursor the consumer drains; the same
// detection core, only the delivery differs (push to a bounded buffer instead
// of invoking a closure).

/// Drain every batch currently buffered on a stream (non-blocking).
fn drain(stream: &WatchStream) -> Vec<Vec<ChangeEvent>> {
    let mut out = Vec::new();
    while let Some(batch) = stream.try_next() {
        out.push(batch);
    }
    out
}

#[test]
fn stream_bson_drains_batches_across_commits() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let stream = db
        .collection(SENSORS)
        .find(doc! { "temp": { "$gt": 80 } })
        .stream()
        .unwrap();

    // Two separate commits → two buffered batches, in order.
    insert(&db, doc! { "_id": "a", "temp": 90 });
    insert(&db, doc! { "_id": "b", "temp": 95 });
    // A non-matching write contributes no batch.
    insert(&db, doc! { "_id": "c", "temp": 10 });

    let batches = drain(&stream);
    assert_eq!(batches.len(), 2, "two matching commits, one empty dropped");
    match (&batches[0][0], &batches[1][0]) {
        (ChangeEvent::Insert { doc: d0 }, ChangeEvent::Insert { doc: d1 }) => {
            assert_eq!(d0.get_str("_id").unwrap(), "a");
            assert_eq!(d1.get_str("_id").unwrap(), "b");
        }
        other => panic!("expected two inserts in commit order, got {other:?}"),
    }
    assert!(!stream.lagged(), "a drained consumer never lags");
}

#[test]
fn stream_query_drains_batches_across_commits() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let stream = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .stream()
        .unwrap();

    insert(&db, doc! { "_id": "a", "temp": 90 });
    insert(&db, doc! { "_id": "b", "temp": 95 });

    let batches = drain(&stream);
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].len(), 1);
    assert_eq!(batches[1].len(), 1);
}

#[test]
fn stream_query_rejects_set_operations() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    // Same SQL-clause restrictions as `watch_query`.
    assert!(
        db.collection(SENSORS)
            .query("SELECT * FROM s ORDER BY s.temp")
            .stream()
            .is_err()
    );
    assert!(
        db.collection(SENSORS)
            .query("SELECT * FROM s WHERE s.temp > 80")
            .stream()
            .is_ok()
    );
}

#[test]
fn stream_blocking_consumer_receives_next_batch() {
    use std::sync::mpsc;
    use std::thread;

    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let stream = Arc::new(
        db.collection(SENSORS)
            .find(doc! { "temp": { "$gt": 80 } })
            .stream()
            .unwrap(),
    );

    // A consumer thread blocks until the first matching commit lands.
    let consumer_stream = Arc::clone(&stream);
    let (tx, rx) = mpsc::channel();
    let consumer = thread::spawn(move || {
        if let Some(batch) = consumer_stream.next_blocking() {
            tx.send(batch.len()).unwrap();
        }
    });

    insert(&db, doc! { "_id": "a", "temp": 90 });

    // The blocked consumer wakes with the batch.
    let received = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
    assert_eq!(received, 1);
    consumer.join().unwrap();
}

#[test]
fn stream_slow_consumer_lags_and_drops_without_blocking_writer() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    // A tiny capacity is the default in this test only via many commits; the
    // public default is large, so saturate it by never draining and writing
    // well past it. Use a custom-capacity stream via the public surface by
    // committing more than the default buffer holds.
    let stream = db
        .collection(SENSORS)
        .find(doc! { "temp": { "$gt": 80 } })
        .stream()
        .unwrap();

    // Write more matching commits than the default buffer (1024) can hold,
    // never draining. The writer must NOT block; excess batches are dropped and
    // the stream marked lagged.
    for i in 0..1100 {
        insert(&db, doc! { "_id": format!("k{i}"), "temp": 90 });
    }

    // The writer completed (no deadlock) and the consumer is flagged lagged.
    assert!(
        stream.lagged(),
        "a never-draining consumer past capacity must be marked lagged"
    );
    // Reading the flag clears it; a subsequent read (after the burst) is false.
    assert!(!stream.lagged(), "lagged() clears on read");
    // The buffer still holds up-to-capacity batches the consumer can drain.
    assert!(
        !drain(&stream).is_empty(),
        "buffered batches remain drainable"
    );
}

#[test]
fn dropping_the_stream_stops_capture() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let stream = db
        .collection(SENSORS)
        .find(doc! { "temp": { "$gt": 80 } })
        .stream()
        .unwrap();

    insert(&db, doc! { "_id": "a", "temp": 90 });
    assert_eq!(drain(&stream).len(), 1);

    drop(stream); // unregisters the watch

    // A fresh stream sees only writes after it subscribes — the dropped one is
    // gone, so this write is captured by the new stream alone.
    let stream2 = db
        .collection(SENSORS)
        .find(doc! { "temp": { "$gt": 80 } })
        .stream()
        .unwrap();
    insert(&db, doc! { "_id": "b", "temp": 90 });
    assert_eq!(drain(&stream2).len(), 1);
}

#[test]
fn try_next_on_empty_stream_is_none() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    let stream = db
        .collection(SENSORS)
        .find(doc! { "temp": { "$gt": 80 } })
        .stream()
        .unwrap();

    // Nothing written yet, and a non-matching write contributes no batch.
    assert!(stream.try_next().is_none());
    insert(&db, doc! { "_id": "a", "temp": 10 });
    assert!(stream.try_next().is_none(), "non-match buffers nothing");
}

#[test]
fn two_streams_on_one_collection_each_get_their_own_batches() {
    let (db, _dir) = temp_db();
    create_collection(&db, SENSORS);
    // One BSON stream, one SQL stream, both over the same set — both must see
    // the write (independent subscriptions, shared detection core).
    let s_bson = db
        .collection(SENSORS)
        .find(doc! { "temp": { "$gt": 80 } })
        .stream()
        .unwrap();
    let s_sql = db
        .collection(SENSORS)
        .query("SELECT * FROM s WHERE s.temp > 80")
        .stream()
        .unwrap();

    insert(&db, doc! { "_id": "a", "temp": 90 });

    assert_eq!(drain(&s_bson).len(), 1);
    assert_eq!(drain(&s_sql).len(), 1);
}
