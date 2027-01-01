//! Error paths through the public API: malformed SQL, unknown and malformed
//! Mongo operators, wrong argument types, missing collections and unique-key
//! violations. Each must come back as a typed `DbError` (asserted by variant),
//! never a panic, and never as a silently wrong result. Every case runs on the
//! memory and the redb store.

use bson::{Bson, Document, doc};
use slate_db::v2::IndexOptions;
use std::ops::RangeBounds;
use std::sync::Arc;

use slate_db::{DEFAULT_CF, Database, DatabaseBuilder, DatabaseTransaction, DbError};
use slate_store::{Durability, MemoryStore, RedbStore, Store, StoreError, Transaction};
use tempfile::TempDir;

fn memory() -> (MemoryStore, Option<TempDir>) {
    (MemoryStore::new(), None)
}

fn redb() -> (RedbStore, Option<TempDir>) {
    let dir = tempfile::tempdir().unwrap();
    let store = RedbStore::open(&dir.path().join("db.redb")).unwrap();
    (store, Some(dir))
}

/// `t` with a unique index on `email` and a unique compound index on `[a, b]`.
fn seeded<S: Store + Send + Sync + 'static>(store: S) -> Database<S> {
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let c = db.collection("t");
    c.indexes()
        .create("email", IndexOptions::unique())
        .execute(&txn)
        .unwrap();
    c.indexes()
        .create(["a", "b"], IndexOptions::unique())
        .execute(&txn)
        .unwrap();
    c.insert_many(vec![
        doc! { "_id": 1, "email": "x@y", "a": "a", "b": "bc", "n": 5, "s": "str", "arr": [1, 2, 3] },
        doc! { "_id": 2, "email": "z@y", "a": "q", "b": "r", "n": 6, "s": "str2", "arr": [] },
    ])
    .execute(&txn)
    .unwrap();
    txn.commit().unwrap();
    db
}

/// Every document in `coll`, sorted by `_id`, read in a fresh transaction.
fn snapshot<S: Store>(db: &Database<S>, coll: &str) -> Vec<Document> {
    let txn = db.begin(true).unwrap();
    let mut docs: Vec<Document> = db
        .collection(coll)
        .find(doc! {})
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    txn.rollback().unwrap();
    docs.sort_by_key(|d| format!("{:?}", d.get("_id")));
    docs
}

fn find_count<S: Store>(
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
    coll: &str,
    filter: Document,
) -> Result<usize, DbError> {
    db.collection(coll)
        .find(filter)
        .iter_raw(txn)?
        .collect::<Result<Vec<_>, _>>()
        .map(|rows| rows.len())
}

fn sql_count<S: Store>(
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
    coll: &str,
    sql: &str,
) -> Result<usize, DbError> {
    db.collection(coll)
        .query(sql)
        .iter_raw(txn)?
        .collect::<Result<Vec<_>, _>>()
        .map(|rows| rows.len())
}

fn update_one<S: Store>(
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
    update: Document,
) -> Result<u64, DbError> {
    db.collection("t")
        .find(doc! { "_id": 1 })
        .update(update)
        .execute(txn)
        .map(|r| r.affected)
}

fn insert<S: Store>(
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
    docs: Vec<Document>,
) -> Result<u64, DbError> {
    db.collection("t")
        .insert_many(docs)
        .execute(txn)
        .map(|r| r.affected)
}

fn is_invalid_query<T: std::fmt::Debug>(r: &Result<T, DbError>) -> bool {
    matches!(r, Err(DbError::InvalidQuery(_)))
}

// ── Malformed SQL ───────────────────────────────────────────────

const MALFORMED_SQL: &[&str] = &[
    "",
    "SELEC * FROM c",
    "SELECT * FROM",
    "SELECT * FROM c WHERE",
    "SELECT * FROM c WHERE c.a = 'unterminated",
    "SELECT * FROM c WHERE (c.a = 1",
    "SELECT * FROM c WHERE c.a = 1 GARBAGE",
    "SELECT * FROM c ORDER BY",
    "SELECT * FROM c GROUP BY",
    "SELECT COUNT(1) FROM c GROUP BY c.a HAVING",
    "SELECT * FROM c WHERE c.a IN ()",
    "SELECT * FROM c WHERE c.a LIKE 5",
    "SELECT * FROM c LIMIT -1",
    "SELECT * FROM c OFFSET 'x' LIMIT 1",
    // Semantically malformed: unknown function, unbound alias, missing param.
    "SELECT NOSUCHFN(c.a) FROM c",
    "SELECT * FROM c c2 WHERE c.a = 1",
    "SELECT * FROM c WHERE c.a = @missing",
];

fn check_malformed_sql<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = seeded(store);
    let txn = db.begin(true).unwrap();
    for sql in MALFORMED_SQL {
        let r = sql_count(&db, &txn, "t", sql);
        assert!(is_invalid_query(&r), "{sql:?}: {r:?}");
        let r = db.collection("t").query(sql).explain(&txn);
        assert!(is_invalid_query(&r), "explain {sql:?}: {r:?}");
    }
}

#[test]
fn malformed_sql_is_invalid_query_memory() {
    check_malformed_sql(memory);
}

#[test]
fn malformed_sql_is_invalid_query_redb() {
    check_malformed_sql(redb);
}

/// An unknown function is rejected when the query is planned, so it errors even
/// when no row reaches the call: on an empty collection, or behind a filter that
/// matches nothing (#21).
#[test]
fn unknown_function_errors_on_an_empty_collection() {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("empty").execute(&txn).unwrap();
    let r = sql_count(&db, &txn, "empty", "SELECT NOSUCHFN(c.a) FROM c");
    assert!(is_invalid_query(&r), "{r:?}");
    let r = sql_count(&db, &txn, "empty", "SELECT * FROM c ORDER BY nosuchfn(c.a)");
    assert!(is_invalid_query(&r), "{r:?}");
}

/// The same holds on a non-empty collection whose filter matches no row, so the
/// call in the projection is never evaluated.
#[test]
fn unknown_function_errors_when_no_row_reaches_the_call() {
    let db = seeded(MemoryStore::new());
    let txn = db.begin(true).unwrap();
    let r = sql_count(
        &db,
        &txn,
        "t",
        "SELECT VALUE NOSUCHFN(c.a) FROM c WHERE c.n > 100",
    );
    assert!(is_invalid_query(&r), "{r:?}");
    // A known function in the same shape still succeeds with no rows.
    let r = sql_count(
        &db,
        &txn,
        "t",
        "SELECT VALUE UPPER(c.a) FROM c WHERE c.n > 100",
    );
    assert!(matches!(r, Ok(0)), "{r:?}");
}

// ── Unknown, unsupported and malformed Mongo filters ────────────

fn bad_filters() -> Vec<Document> {
    vec![
        // Unknown or unsupported operators.
        doc! { "a": { "$foo": 1 } },
        doc! { "$foo": [{ "a": 1 }] },
        doc! { "a": { "$gt": 1, "$foo": 2 } },
        doc! { "a": { "$eq": 1, "b": 2 } },
        doc! { "$nor": [{ "a": 1 }] },
        doc! { "$where": "1" },
        doc! { "$expr": 1 },
        doc! { "$text": { "$search": "x" } },
        doc! { "a": { "$not": { "$eq": 1 } } },
        doc! { "arr": { "$size": 1 } },
        doc! { "arr": { "$elemMatch": { "$gt": 1 } } },
        doc! { "arr": { "$all": [1] } },
        doc! { "n": { "$mod": [2, 1] } },
        doc! { "a": { "$type": "string" } },
        // Wrong argument types.
        doc! { "a": { "$in": 5 } },
        doc! { "a": { "$nin": "x" } },
        doc! { "a": { "$exists": "yes" } },
        doc! { "a": { "$regex": 5 } },
        doc! { "a": { "$regex": "a", "$options": 1 } },
        doc! { "a": { "$regex": "a", "$gt": "b" } },
        doc! { "n": { "$gt": [1] } },
        doc! { "n": { "$lt": { "x": 1 } } },
        doc! { "$and": 5 },
        doc! { "$or": { "a": 1 } },
        doc! { "$or": [1, 2] },
        // An invalid pattern would match nothing; it must be an error instead.
        doc! { "s": { "$regex": "(" } },
        doc! { "s": { "$regex": "[" } },
        // Empty logical lists: Mongo rejects them, and an empty `$or` matched
        // every document (so a delete with it emptied the collection).
        doc! { "$or": [] },
        doc! { "$and": [] },
    ]
}

fn check_bad_filters<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = seeded(store);
    let before = snapshot(&db, "t");
    for filter in bad_filters() {
        let txn = db.begin(false).unwrap();
        let r = find_count(&db, &txn, "t", filter.clone());
        assert!(is_invalid_query(&r), "find {filter:?}: {r:?}");
        let r = db.collection("t").find(filter.clone()).explain(&txn);
        assert!(is_invalid_query(&r), "explain {filter:?}: {r:?}");
        let r = db
            .collection("t")
            .find(filter.clone())
            .distinct("a")
            .iter_raw(&txn)
            .map(|i| i.count());
        assert!(is_invalid_query(&r), "distinct {filter:?}: {r:?}");
        let r = db
            .collection("t")
            .find(filter.clone())
            .delete()
            .execute(&txn);
        assert!(is_invalid_query(&r), "delete {filter:?}: {r:?}");
        let r = db
            .collection("t")
            .find(filter.clone())
            .update(doc! { "$set": { "touched": true } })
            .execute(&txn);
        assert!(is_invalid_query(&r), "update {filter:?}: {r:?}");
        let r = db
            .collection("t")
            .find(filter.clone())
            .replace(doc! { "replaced": true })
            .execute(&txn);
        assert!(is_invalid_query(&r), "replace {filter:?}: {r:?}");
        txn.commit().unwrap();
    }
    assert_eq!(snapshot(&db, "t"), before, "a rejected write changed data");
}

#[test]
fn bad_filters_are_invalid_query_memory() {
    check_bad_filters(memory);
}

#[test]
fn bad_filters_are_invalid_query_redb() {
    check_bad_filters(redb);
}

/// `$options: ""` (which drivers often send by default) means no options: it
/// must match like a bare `$regex`, not fail as an empty `(?)` flag group.
fn check_empty_regex_options<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = seeded(store);
    let txn = db.begin(true).unwrap();
    for pat in ["^str", "2$", "^nope"] {
        let bare = find_count(&db, &txn, "t", doc! { "s": { "$regex": pat } }).unwrap();
        let empty = find_count(
            &db,
            &txn,
            "t",
            doc! { "s": { "$regex": pat, "$options": "" } },
        );
        assert_eq!(empty.unwrap(), bare, "{pat:?}");
    }
    assert_eq!(
        find_count(
            &db,
            &txn,
            "t",
            doc! { "s": { "$regex": "^str", "$options": "" } }
        )
        .unwrap(),
        2
    );
}

#[test]
fn empty_regex_options_match_like_none_memory() {
    check_empty_regex_options(memory);
}

#[test]
fn empty_regex_options_match_like_none_redb() {
    check_empty_regex_options(redb);
}

/// `{}` matches everything, so an `$or` with a `{}` branch does too. The
/// translator used to drop the empty branch, leaving only the others.
#[test]
fn or_with_a_match_all_branch_matches_all() {
    let db = seeded(MemoryStore::new());
    let txn = db.begin(true).unwrap();
    for filter in [
        doc! { "$or": [{}, { "a": "q" }] },
        doc! { "$or": [{ "a": "q" }, {}] },
        doc! { "$or": [{}] },
        doc! { "$and": [{}, { "$or": [{}, { "a": "nope" }] }] },
    ] {
        assert_eq!(
            find_count(&db, &txn, "t", filter.clone()).unwrap(),
            2,
            "{filter:?}"
        );
    }
    // An `$and` branch of `{}` still contributes nothing.
    assert_eq!(
        find_count(&db, &txn, "t", doc! { "$and": [{}, { "a": "q" }] }).unwrap(),
        1
    );
}

// ── Malformed updates ───────────────────────────────────────────

fn bad_updates() -> Vec<Document> {
    vec![
        doc! { "$foo": { "a": 1 } },
        doc! { "$mul": { "n": 2 } },
        doc! { "$set": 5 },
        doc! { "$unset": 5 },
        doc! { "$inc": 5 },
        doc! { "$push": [1] },
        doc! {},
        doc! { "$set": {} },
        doc! { "$set": { "_id": 99 } },
        doc! { "$rename": { "a": "_id" } },
        doc! { "$rename": { "a": 5 } },
        // `$rename` onto its own path: `d` → `d.f` used to delete `d` (#63).
        doc! { "$rename": { "s": "s.f" } },
        doc! { "$rename": { "s.f": "s" } },
        doc! { "$rename": { "s": "s" } },
        // Non-numeric `$inc` amounts: the field used to be deleted.
        doc! { "$inc": { "n": "x" } },
        doc! { "$inc": { "n": Bson::Null } },
        doc! { "$inc": { "n": [1] } },
        // `$pop` takes only `1` (the last element) and `-1` (the first).
        doc! { "$pop": { "arr": 2 } },
        doc! { "$pop": { "arr": -2 } },
        doc! { "$pop": { "arr": -1.5 } },
        doc! { "$pop": { "arr": true } },
        doc! { "$pop": { "arr": "x" } },
        doc! { "$pop": { "arr": 0 } },
    ]
}

fn check_bad_updates<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = seeded(store);
    let before = snapshot(&db, "t");
    for update in bad_updates() {
        let txn = db.begin(false).unwrap();
        let r = update_one(&db, &txn, update.clone());
        assert!(is_invalid_query(&r), "{update:?}: {r:?}");
        txn.commit().unwrap();
    }
    assert_eq!(snapshot(&db, "t"), before, "a rejected update changed data");

    // The accepted forms of the guarded operators still work.
    let txn = db.begin(false).unwrap();
    for update in [
        doc! { "$inc": { "n": 1 } },
        doc! { "$inc": { "n": 1_i64 } },
        doc! { "$inc": { "n": 0.5 } },
        doc! { "$pop": { "arr": 1 } },
        doc! { "$pop": { "arr": 1.0 } },
        doc! { "$pop": { "arr": 1_i64 } },
    ] {
        assert_eq!(
            update_one(&db, &txn, update.clone()).unwrap(),
            1,
            "{update:?}"
        );
    }
    txn.commit().unwrap();
    let after = snapshot(&db, "t");
    assert_eq!(after[0].get("n"), Some(&Bson::Double(7.5)));
    assert_eq!(after[0].get("arr"), Some(&Bson::Array(vec![])));
}

#[test]
fn bad_updates_are_invalid_query_memory() {
    check_bad_updates(memory);
}

#[test]
fn bad_updates_are_invalid_query_redb() {
    check_bad_updates(redb);
}

/// `$inc` on a field that holds a non-number, and `$push` onto a non-array,
/// used to report success and delete the field. MongoDB rejects both and leaves
/// the document alone, and so does Slate (#19).
#[test]
fn type_mismatched_update_keeps_the_field() {
    let db = seeded(MemoryStore::new());
    let before = snapshot(&db, "t");
    for update in [
        doc! { "$inc": { "s": 1 } },
        doc! { "$push": { "s": 1 } },
        doc! { "$lpush": { "n": 1 } },
    ] {
        let txn = db.begin(false).unwrap();
        let r = update_one(&db, &txn, update.clone());
        assert!(
            matches!(r, Err(DbError::TypeMismatch { .. })),
            "{update:?}: {r:?}"
        );
        txn.commit().unwrap();
        assert_eq!(snapshot(&db, "t"), before, "{update:?} changed data");
    }
}

// ── Overlapping update paths (#63, #64) ─────────────────────────

/// Each update is rejected as an invalid query whose message contains the
/// given text, and leaves `m` as it was.
fn check_rejected_updates<S: Store + Send + Sync + 'static>(
    make: fn() -> (S, Option<TempDir>),
    cases: &[(Document, &str)],
) {
    let (store, _dir) = make();
    let db = mismatch_db(store);
    let before = snapshot(&db, "m");
    for (update, want) in cases {
        let txn = db.begin(false).unwrap();
        let r = update_m(&db, &txn, update.clone());
        match &r {
            Err(DbError::InvalidQuery(msg)) => assert!(msg.contains(want), "{update:?}: {msg}"),
            _ => panic!("{update:?}: expected InvalidQuery, got {r:?}"),
        }
        txn.commit().unwrap();
        assert_eq!(snapshot(&db, "m"), before, "{update:?} changed data");
    }
}

/// `$rename` from a field onto a path inside it (or the reverse, or onto
/// itself) used to delete the field: `d` → `d.f` left `{}` (#63). MongoDB
/// rejects it, and so does Slate.
fn check_rename_onto_own_path<S: Store + Send + Sync + 'static>(
    make: fn() -> (S, Option<TempDir>),
) {
    check_rejected_updates(
        make,
        &[
            (
                doc! { "$rename": { "d": "d.f" } },
                "$rename must not be on the same path: 'd' → 'd.f'",
            ),
            (
                doc! { "$rename": { "d.e": "d" } },
                "$rename must not be on the same path: 'd.e' → 'd'",
            ),
            (
                doc! { "$rename": { "d": "d" } },
                "$rename must differ: 'd' → 'd'",
            ),
        ],
    );

    // Paths compare by whole segments; a rename between siblings still works.
    let (store, _dir) = make();
    let db = mismatch_db(store);
    let txn = db.begin(false).unwrap();
    for update in [
        doc! { "$rename": { "n": "nn" } },
        doc! { "$rename": { "d.e": "d.f" } },
    ] {
        assert_eq!(
            update_m(&db, &txn, update.clone()).unwrap(),
            1,
            "{update:?}"
        );
    }
    txn.commit().unwrap();
    let after = snapshot(&db, "m");
    assert_eq!(after[0].get("nn"), Some(&Bson::Int32(5)));
    assert_eq!(after[0].get("n"), None);
    assert_eq!(after[0].get("d"), Some(&Bson::Document(doc! { "f": 1 })));
}

#[test]
fn rename_onto_own_path_is_rejected_memory() {
    check_rename_onto_own_path(memory);
}

#[test]
fn rename_onto_own_path_is_rejected_redb() {
    check_rename_onto_own_path(redb);
}

/// Operators writing the same path, or a path and one inside it, used to be
/// applied in order, so one silently won (#64). MongoDB rejects the update
/// (error code 40), and so does Slate.
fn check_conflicting_paths<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    check_rejected_updates(
        make,
        &[
            // Used to turn `s` into `{ x: 1 }`.
            (
                doc! { "$unset": { "s": "" }, "$set": { "s.x": 1 } },
                "updating the path 's.x' would create a conflict at 's'",
            ),
            // The last assignment used to win.
            (
                doc! { "$pop": { "tags": 1 }, "$push": { "tags": 9 } },
                "updating the path 'tags' would create a conflict at 'tags'",
            ),
            // Used to be a type mismatch found in the half-built document.
            (
                doc! { "$set": { "d": 5 }, "$inc": { "d.e": 1 } },
                "updating the path 'd.e' would create a conflict at 'd'",
            ),
            (
                doc! { "$set": { "n": 10 }, "$inc": { "n": 1 } },
                "updating the path 'n' would create a conflict at 'n'",
            ),
            (
                doc! { "$rename": { "n": "d.f" }, "$set": { "d.f": 1 } },
                "updating the path 'd.f' would create a conflict at 'd.f'",
            ),
        ],
    );

    // Writes to sibling paths still apply together.
    let (store, _dir) = make();
    let db = mismatch_db(store);
    let txn = db.begin(false).unwrap();
    let update = doc! {
        "$inc": { "d.e": 1 },
        "$set": { "d.f": 2 },
        "$rename": { "n": "d.g" },
        "$push": { "tags": "r" },
    };
    assert_eq!(update_m(&db, &txn, update).unwrap(), 1);
    txn.commit().unwrap();
    let after = snapshot(&db, "m");
    assert_eq!(
        after[0].get("d"),
        Some(&Bson::Document(doc! { "e": 2, "f": 2, "g": 5 }))
    );
    assert_eq!(after[0].get("n"), None);
    assert_eq!(after[0].get_array("tags").unwrap().len(), 3);
}

#[test]
fn conflicting_update_paths_are_rejected_memory() {
    check_conflicting_paths(memory);
}

#[test]
fn conflicting_update_paths_are_rejected_redb() {
    check_conflicting_paths(redb);
}

// ── Update type mismatches (#19, #30) ───────────────────────────

/// `m` holds one document with a field of each type the cases below trip over.
fn mismatch_db<S: Store + Send + Sync + 'static>(store: S) -> Database<S> {
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("m").execute(&txn).unwrap();
    db.collection("m")
        .insert_many(vec![doc! {
            "_id": 1, "s": "str", "z": Bson::Null, "b": true, "n": 5,
            "tags": ["p", "q"], "d": { "e": 1 },
        }])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn update_m<S: Store>(
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
    update: Document,
) -> Result<u64, DbError> {
    db.collection("m")
        .find(doc! { "_id": 1 })
        .update(update)
        .execute(txn)
        .map(|r| r.affected)
}

/// The update and a copy with an extra dotted `$set`, which sends the whole
/// update down the rebuild path. Single-field updates take the in-place path,
/// so each case runs on both.
fn on_both_paths(update: &Document) -> [Document; 2] {
    let mut rebuild = update.clone();
    rebuild.insert("extra.y", 1);
    [update.clone(), rebuild]
}

/// Each row of the tables in #19 and #30 where MongoDB returns an error, with
/// the operator, the field holding the wrong type, and that type.
fn type_mismatches() -> Vec<(Document, &'static str, &'static str, &'static str)> {
    vec![
        // `$inc` on a non-number.
        (doc! { "$inc": { "s": 1 } }, "$inc", "s", "string"),
        (doc! { "$inc": { "z": 1 } }, "$inc", "z", "null"),
        (doc! { "$inc": { "b": 1 } }, "$inc", "b", "bool"),
        (doc! { "$inc": { "d.e": 1, "s": 1 } }, "$inc", "s", "string"),
        // `$push` / `$lpush` onto a non-array.
        (doc! { "$push": { "s": 1 } }, "$push", "s", "string"),
        (doc! { "$push": { "z": 1 } }, "$push", "z", "null"),
        (doc! { "$lpush": { "s": 1 } }, "$lpush", "s", "string"),
        (doc! { "$lpush": { "z": 1 } }, "$lpush", "z", "null"),
        // `$pop` on a non-array.
        (doc! { "$pop": { "s": 1 } }, "$pop", "s", "string"),
        (doc! { "$pop": { "z": 1 } }, "$pop", "z", "null"),
        (doc! { "$pop": { "s.x": 1 } }, "$pop", "s", "string"),
        (doc! { "$pop": { "z.x": 1 } }, "$pop", "z", "null"),
        (doc! { "$pop": { "s": -1 } }, "$pop", "s", "string"),
        (doc! { "$pop": { "z": -1 } }, "$pop", "z", "null"),
        (doc! { "$pop": { "s.x": -1 } }, "$pop", "s", "string"),
        (doc! { "$pop": { "z.x": -1 } }, "$pop", "z", "null"),
        (doc! { "$pop": { "tags.0": -1 } }, "$pop", "tags", "array"),
        // A dotted path through a non-document (#30).
        (doc! { "$set": { "s.x": 1 } }, "$set", "s", "string"),
        (doc! { "$set": { "z.x": 1 } }, "$set", "z", "null"),
        (doc! { "$set": { "n.x": 1 } }, "$set", "n", "int"),
        (doc! { "$inc": { "s.x": 1 } }, "$inc", "s", "string"),
        (doc! { "$push": { "n.x": 1 } }, "$push", "n", "int"),
        (doc! { "$rename": { "n": "s.x" } }, "$rename", "s", "string"),
        // `$rename` from a path through a scalar; the target `n` is kept.
        (doc! { "$rename": { "s.x": "y" } }, "$rename", "s", "string"),
        (doc! { "$rename": { "s.x": "n" } }, "$rename", "s", "string"),
        (doc! { "$rename": { "z.x": "n" } }, "$rename", "z", "null"),
        // A path into an array, until array-element paths land (#53).
        (doc! { "$set": { "tags.0": "z" } }, "$set", "tags", "array"),
        (doc! { "$set": { "tags.4": "z" } }, "$set", "tags", "array"),
        (doc! { "$set": { "tags.x": "z" } }, "$set", "tags", "array"),
        (
            doc! { "$unset": { "tags.0": "" } },
            "$unset",
            "tags",
            "array",
        ),
        (doc! { "$inc": { "tags.0": 1 } }, "$inc", "tags", "array"),
    ]
}

fn check_type_mismatches<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = mismatch_db(store);
    let before = snapshot(&db, "m");
    for (update, op, at, ty) in type_mismatches() {
        for update in on_both_paths(&update) {
            let txn = db.begin(false).unwrap();
            let r = update_m(&db, &txn, update.clone());
            assert!(
                matches!(&r, Err(DbError::TypeMismatch { operator, field, found, .. })
                    if operator == op && field == at && found == ty),
                "{update:?}: {r:?}"
            );
            // Commit, so a half-applied document would show.
            txn.commit().unwrap();
            assert_eq!(snapshot(&db, "m"), before, "{update:?} changed data");
        }
    }
}

#[test]
fn type_mismatches_leave_the_document_memory() {
    check_type_mismatches(memory);
}

#[test]
fn type_mismatches_leave_the_document_redb() {
    check_type_mismatches(redb);
}

/// The rows of the tables where the field is missing, or where MongoDB quietly
/// does nothing: each still succeeds.
fn check_missing_field_updates<S: Store + Send + Sync + 'static>(
    make: fn() -> (S, Option<TempDir>),
) {
    let (store, _dir) = make();
    let db = mismatch_db(store);
    let before = snapshot(&db, "m");
    let field = |doc: &Document, path: &str| -> Option<Bson> {
        let mut parts = path.split('.');
        let first = doc.get(parts.next()?)?.clone();
        parts.try_fold(first, |cur, p| cur.as_document()?.get(p).cloned())
    };
    // (update, path to read back, the value it should hold)
    let cases: Vec<(Document, &str, Option<Bson>)> = vec![
        (doc! { "$inc": { "c": 2 } }, "c", Some(Bson::Int32(2))),
        (
            doc! { "$push": { "l": 1 } },
            "l",
            Some(Bson::Array(vec![Bson::Int32(1)])),
        ),
        (
            doc! { "$lpush": { "l": 1 } },
            "l",
            Some(Bson::Array(vec![Bson::Int32(1)])),
        ),
        (doc! { "$set": { "q.r": 1 } }, "q.r", Some(Bson::Int32(1))),
        // No change: `$pop` on missing, `$rename` from missing (the target
        // stays), `$unset` through a scalar or a missing field.
        (doc! { "$pop": { "missing": 1 } }, "missing", None),
        (doc! { "$pop": { "missing.x": 1 } }, "missing", None),
        (doc! { "$pop": { "missing": -1 } }, "missing", None),
        (doc! { "$pop": { "missing.x": -1 } }, "missing", None),
        (
            doc! { "$rename": { "missing": "s" } },
            "s",
            Some(Bson::String("str".into())),
        ),
        (
            doc! { "$unset": { "s.x": "" } },
            "s",
            Some(Bson::String("str".into())),
        ),
        (doc! { "$unset": { "missing.x": "" } }, "missing", None),
        (
            doc! { "$rename": { "missing.x": "n" } },
            "n",
            Some(Bson::Int32(5)),
        ),
    ];
    for (update, path, want) in cases {
        for (i, update) in on_both_paths(&update).into_iter().enumerate() {
            let txn = db.begin(false).unwrap();
            update_m(&db, &txn, update.clone()).unwrap();
            let doc = db
                .collection("m")
                .find(doc! { "_id": 1 })
                .iter::<Document>(&txn)
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            assert_eq!(field(&doc, path), want, "{update:?}");
            // The no-change rows leave the whole document as it was.
            if i == 0 && want == field(&before[0], path) {
                assert_eq!(doc, before[0], "{update:?} changed the document");
            }
            txn.rollback().unwrap();
        }
    }
}

#[test]
fn missing_field_updates_succeed_memory() {
    check_missing_field_updates(memory);
}

#[test]
fn missing_field_updates_succeed_redb() {
    check_missing_field_updates(redb);
}

/// One document is all or nothing: a good `$set` beside a failing `$inc` leaves
/// the document as it was, on both update paths.
#[test]
fn one_failing_operator_fails_the_whole_document() {
    let db = mismatch_db(MemoryStore::new());
    let before = snapshot(&db, "m");
    for update in [
        // In place.
        doc! { "$set": { "a": 1 }, "$inc": { "s": 1 } },
        // Rebuild (the dotted path).
        doc! { "$set": { "a.b": 1 }, "$inc": { "s": 1 } },
        doc! { "$set": { "a.b": 1, "s.x": 1 } },
    ] {
        let txn = db.begin(false).unwrap();
        let r = update_m(&db, &txn, update.clone());
        assert!(
            matches!(r, Err(DbError::TypeMismatch { .. })),
            "{update:?}: {r:?}"
        );
        txn.commit().unwrap();
        assert_eq!(snapshot(&db, "m"), before, "{update:?} changed data");
    }
}

/// `update_many` stops at the first failing document. Documents updated before
/// it keep their changes in the open transaction (as in MongoDB); the ones after
/// it are not attempted. Rolling back undoes the lot.
fn check_update_many_stops<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("u").execute(&txn).unwrap();
    db.collection("u")
        .insert_many(vec![
            doc! { "_id": 1, "v": 1 },
            doc! { "_id": 2, "v": "x" },
            doc! { "_id": 3, "v": 3 },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    let before = snapshot(&db, "u");

    for update in on_both_paths(&doc! { "$inc": { "v": 1 } }) {
        let txn = db.begin(false).unwrap();
        let r = db
            .collection("u")
            .find(doc! {})
            .update(update.clone())
            .execute(&txn);
        assert!(
            matches!(&r, Err(DbError::TypeMismatch { field, found, .. })
                if field == "v" && found == "string"),
            "{update:?}: {r:?}"
        );
        let mut seen: Vec<Document> = db
            .collection("u")
            .find(doc! {})
            .iter::<Document>(&txn)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        seen.sort_by_key(|d| format!("{:?}", d.get("_id")));
        let values: Vec<_> = seen.iter().map(|d| d.get("v").cloned()).collect();
        assert_eq!(
            values,
            vec![
                Some(Bson::Int32(2)),
                Some(Bson::String("x".into())),
                Some(Bson::Int32(3)),
            ],
            "{update:?}"
        );
        txn.rollback().unwrap();
        assert_eq!(snapshot(&db, "u"), before, "rollback kept changes");
    }
}

/// The same through the streaming terminals: the stream ends at the error,
/// and calling `next` again writes nothing more.
fn check_update_many_stream_stops<S: Store + Send + Sync + 'static>(
    make: fn() -> (S, Option<TempDir>),
) {
    let (store, _dir) = make();
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("u").execute(&txn).unwrap();
    db.collection("u")
        .insert_many(vec![
            doc! { "_id": 1, "v": 1 },
            doc! { "_id": 2, "v": "x" },
            doc! { "_id": 3, "v": 3 },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    let values = |txn: &DatabaseTransaction<'_, S>| -> Vec<Option<Bson>> {
        let mut seen: Vec<Document> = db
            .collection("u")
            .find(doc! {})
            .iter::<Document>(txn)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        seen.sort_by_key(|d| format!("{:?}", d.get("_id")));
        seen.iter().map(|d| d.get("v").cloned()).collect()
    };
    let want = vec![
        Some(Bson::Int32(2)),
        Some(Bson::String("x".into())),
        Some(Bson::Int32(3)),
    ];
    let is_mismatch = |r: &Result<(), DbError>| matches!(r, Err(DbError::TypeMismatch { .. }));

    for update in on_both_paths(&doc! { "$inc": { "v": 1 } }) {
        // Typed: collect everything, then poll past the end.
        let txn = db.begin(false).unwrap();
        let mut iter = db
            .collection("u")
            .find(doc! {})
            .update(update.clone())
            .iter::<Document>(&txn)
            .unwrap();
        let got: Vec<Result<(), DbError>> = iter.by_ref().map(|r| r.map(|_| ())).collect();
        assert_eq!(got.len(), 2, "{update:?}: {got:?}");
        assert!(
            got[0].is_ok() && is_mismatch(&got[1]),
            "{update:?}: {got:?}"
        );
        assert!(iter.next().is_none(), "{update:?}: the stream went on");
        drop(iter);
        assert_eq!(values(&txn), want, "{update:?}");
        txn.rollback().unwrap();

        // Raw.
        let txn = db.begin(false).unwrap();
        let got: Vec<Result<(), DbError>> = db
            .collection("u")
            .find(doc! {})
            .update(update.clone())
            .iter_raw(&txn)
            .unwrap()
            .map(|r| r.map(|_| ()))
            .collect();
        assert_eq!(got.len(), 2, "{update:?}: {got:?}");
        assert!(
            got[0].is_ok() && is_mismatch(&got[1]),
            "{update:?}: {got:?}"
        );
        assert_eq!(values(&txn), want, "{update:?}");
        txn.rollback().unwrap();
    }

    // Any write stream: an insert that hits a duplicate key inserts nothing
    // after it.
    let txn = db.begin(false).unwrap();
    let got: Vec<bool> = db
        .collection("u")
        .insert_many(vec![
            doc! { "_id": 10, "v": 0 },
            doc! { "_id": 1, "v": 0 },
            doc! { "_id": 11, "v": 0 },
        ])
        .iter_raw(&txn)
        .unwrap()
        .map(|r| r.is_ok())
        .collect();
    assert_eq!(got, vec![true, false]);
    let ids: Vec<Bson> = db
        .collection("u")
        .find(doc! {})
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap().get("_id").cloned().unwrap())
        .collect();
    assert!(!ids.contains(&Bson::Int32(11)), "{ids:?}");
    txn.rollback().unwrap();
}

#[test]
fn update_many_stream_stops_at_the_failing_document_memory() {
    check_update_many_stream_stops(memory);
}

#[test]
fn update_many_stream_stops_at_the_failing_document_redb() {
    check_update_many_stream_stops(redb);
}

#[test]
fn update_many_stops_at_the_failing_document_memory() {
    check_update_many_stops(memory);
}

#[test]
fn update_many_stops_at_the_failing_document_redb() {
    check_update_many_stops(redb);
}

// ── $inc overflow (#62) ─────────────────────────────────────────

/// `o` with integers at and near the Int64 and Int32 limits.
fn overflow_db<S: Store + Send + Sync + 'static>(store: S) -> Database<S> {
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("o").execute(&txn).unwrap();
    db.collection("o")
        .insert_many(vec![doc! {
            "_id": 1,
            "max": i64::MAX, "min": i64::MIN,
            "imax": i32::MAX, "imin": i32::MIN,
            "d": { "max": i64::MAX },
        }])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn update_o<S: Store>(
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
    update: Document,
) -> Result<u64, DbError> {
    db.collection("o")
        .find(doc! { "_id": 1 })
        .update(update)
        .execute(txn)
        .map(|r| r.affected)
}

/// An `$inc` past the Int64 limit fails with `NumericOverflow` on both update
/// paths and leaves the document as it was, even after a commit. It used to
/// panic in debug builds (which these tests are) and write a wrapped value in
/// release builds.
fn check_inc_overflow<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = overflow_db(store);
    let before = snapshot(&db, "o");
    for (update, at, ty) in [
        (doc! { "$inc": { "max": 1_i64 } }, "max", "long"),
        (doc! { "$inc": { "max": 1 } }, "max", "long"),
        (doc! { "$inc": { "min": -1_i64 } }, "min", "long"),
        (doc! { "$inc": { "min": -1 } }, "min", "long"),
        (doc! { "$inc": { "imax": i64::MAX } }, "imax", "int"),
        (doc! { "$inc": { "d.max": 1 } }, "d.max", "long"),
        // Another operator in the same update is not applied either.
        (
            doc! { "$set": { "a": 1 }, "$inc": { "max": 1 } },
            "max",
            "long",
        ),
    ] {
        for update in on_both_paths(&update) {
            let txn = db.begin(false).unwrap();
            let r = update_o(&db, &txn, update.clone());
            assert!(
                matches!(&r, Err(DbError::NumericOverflow { operator, path, found })
                    if operator == "$inc" && path == at && found == ty),
                "{update:?}: {r:?}"
            );
            // Commit, so a half-applied document would show.
            txn.commit().unwrap();
            assert_eq!(snapshot(&db, "o"), before, "{update:?} changed data");
        }
    }
}

#[test]
fn inc_overflow_leaves_the_document_memory() {
    check_inc_overflow(memory);
}

#[test]
fn inc_overflow_leaves_the_document_redb() {
    check_inc_overflow(redb);
}

/// The `$inc` sums near the limits that MongoDB accepts: an Int32 overflow
/// becomes an Int64, and a double operand makes the result a double.
fn check_inc_near_the_limits<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = overflow_db(store);
    for (update, field, want) in [
        (
            doc! { "$inc": { "imax": 1 } },
            "imax",
            Bson::Int64(i32::MAX as i64 + 1),
        ),
        (
            doc! { "$inc": { "imin": -1 } },
            "imin",
            Bson::Int64(i32::MIN as i64 - 1),
        ),
        (
            doc! { "$inc": { "max": 1.0 } },
            "max",
            Bson::Double(i64::MAX as f64 + 1.0),
        ),
        (
            doc! { "$inc": { "max": -1 } },
            "max",
            Bson::Int64(i64::MAX - 1),
        ),
        (
            doc! { "$inc": { "min": 1_i64 } },
            "min",
            Bson::Int64(i64::MIN + 1),
        ),
    ] {
        for update in on_both_paths(&update) {
            let txn = db.begin(false).unwrap();
            assert_eq!(
                update_o(&db, &txn, update.clone()).unwrap(),
                1,
                "{update:?}"
            );
            let got = db
                .collection("o")
                .find(doc! { "_id": 1 })
                .iter::<Document>(&txn)
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            assert_eq!(got.get(field), Some(&want), "{update:?}");
            txn.rollback().unwrap();
        }
    }
}

#[test]
fn inc_near_the_limits_memory() {
    check_inc_near_the_limits(memory);
}

#[test]
fn inc_near_the_limits_redb() {
    check_inc_near_the_limits(redb);
}

/// In a `SELECT`, `INC` overflowing an Int64 is undefined, like integer `+`,
/// so the property is left out of the row rather than failing the query.
fn check_select_inc_overflow<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = overflow_db(store);
    let txn = db.begin(true).unwrap();
    let rows: Vec<Document> = db
        .collection("o")
        .query("SELECT INC(c.max, 1) AS up, INC(c.min, -1) AS down, c.max + 1 AS plus, INC(c.imax, 1) AS promoted FROM c")
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(rows, vec![doc! { "promoted": i32::MAX as i64 + 1 }]);
    txn.rollback().unwrap();
}

#[test]
fn select_inc_overflow_is_undefined_memory() {
    check_select_inc_overflow(memory);
}

#[test]
fn select_inc_overflow_is_undefined_redb() {
    check_select_inc_overflow(redb);
}

// ── Missing collections ─────────────────────────────────────────

fn check_missing_collection<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = seeded(store);
    let missing = |r: Result<String, DbError>, what: &str| {
        assert!(
            matches!(&r, Err(DbError::CollectionNotFound(name)) if name.contains("nope")),
            "{what}: {r:?}"
        );
    };
    let nope = db.collection("nope");
    let txn = db.begin(false).unwrap();
    // Reads.
    missing(
        find_count(&db, &txn, "nope", doc! {}).map(|n| n.to_string()),
        "find",
    );
    missing(
        find_count(&db, &txn, "nope", doc! { "a": 1 }).map(|n| n.to_string()),
        "find filtered",
    );
    missing(
        sql_count(&db, &txn, "nope", "SELECT * FROM c").map(|n| n.to_string()),
        "sql",
    );
    missing(nope.find(doc! {}).explain(&txn), "explain");
    missing(
        nope.find(doc! {})
            .distinct("a")
            .iter_raw(&txn)
            .map(|i| i.count().to_string()),
        "distinct",
    );
    missing(nope.stats(&txn).map(|s| format!("{s:?}")), "stats");
    missing(
        nope.indexes().list(&txn).map(|l| format!("{l:?}")),
        "index list",
    );
    // Writes.
    let affected =
        |r: Result<slate_db::v2::WriteResult, DbError>| r.map(|r| r.affected.to_string());
    missing(
        affected(nope.insert_one(doc! { "_id": 1 }).execute(&txn)),
        "insert",
    );
    missing(
        affected(nope.insert_many(vec![doc! { "_id": 1 }]).execute(&txn)),
        "insert_many",
    );
    missing(
        affected(nope.upsert_many(vec![doc! { "_id": 1 }]).execute(&txn)),
        "upsert",
    );
    missing(
        affected(nope.merge_many(vec![doc! { "_id": 1 }]).execute(&txn)),
        "merge",
    );
    missing(
        affected(
            nope.find(doc! {})
                .update(doc! { "$set": { "a": 1 } })
                .execute(&txn),
        ),
        "update",
    );
    missing(
        affected(nope.find(doc! {}).delete().execute(&txn)),
        "delete",
    );
    missing(
        affected(
            nope.find(doc! { "_id": 1 })
                .replace(doc! { "a": 1 })
                .execute(&txn),
        ),
        "replace",
    );
    // Index creation.
    for (what, r) in [
        (
            "index",
            nope.indexes()
                .create("a", IndexOptions::default())
                .execute(&txn),
        ),
        (
            "unique index",
            nope.indexes()
                .create("a", IndexOptions::unique())
                .execute(&txn),
        ),
        (
            "compound index",
            nope.indexes()
                .create(["a", "b"], IndexOptions::default())
                .execute(&txn),
        ),
    ] {
        missing(r.map(|_| String::new()), what);
    }
    // None of that created the collection.
    let names = db.collections().list(&txn).unwrap();
    assert_eq!(names, vec!["t".to_string()]);

    // Dropping is idempotent by design (the engine maps `CollectionNotFound`
    // to `Ok`), as is dropping an index that isn't there.
    db.collections().remove("nope").execute(&txn).unwrap();
    nope.indexes().remove("a").execute(&txn).unwrap();
    db.collection("t")
        .indexes()
        .remove("zzz")
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    // A dropped collection reads as missing, inside and after the dropping
    // transaction.
    let txn = db.begin(false).unwrap();
    db.collections().remove("t").execute(&txn).unwrap();
    let r = find_count(&db, &txn, "t", doc! {});
    assert!(matches!(r, Err(DbError::CollectionNotFound(_))), "{r:?}");
    txn.commit().unwrap();
    let txn = db.begin(true).unwrap();
    let r = sql_count(&db, &txn, "t", "SELECT * FROM c");
    assert!(matches!(r, Err(DbError::CollectionNotFound(_))), "{r:?}");
}

#[test]
fn missing_collection_is_collection_not_found_memory() {
    check_missing_collection(memory);
}

#[test]
fn missing_collection_is_collection_not_found_redb() {
    check_missing_collection(redb);
}

// ── Duplicate keys ──────────────────────────────────────────────

/// A write to attempt inside a transaction, returning the affected count.
type WriteFn<'a, S> = Box<dyn Fn(&DatabaseTransaction<'_, S>) -> Result<u64, DbError> + 'a>;

fn check_duplicates<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let db = seeded(store);
    let before = snapshot(&db, "t");
    let unique = |r: &Result<u64, DbError>, index: &str| matches!(r, Err(DbError::UniqueViolation { index: i, .. }) if i.ends_with(index));

    let rejected: Vec<(&str, WriteFn<S>, &str)> = vec![
        (
            "dup _id",
            Box::new(|t| insert(&db, t, vec![doc! { "_id": 1 }])),
            "_id",
        ),
        (
            "dup _id in one batch",
            Box::new(|t| insert(&db, t, vec![doc! { "_id": 7 }, doc! { "_id": 7 }])),
            "_id",
        ),
        (
            "dup email",
            Box::new(|t| insert(&db, t, vec![doc! { "_id": 3, "email": "x@y" }])),
            "email",
        ),
        (
            "dup email in one batch",
            Box::new(|t| {
                insert(
                    &db,
                    t,
                    vec![
                        // Distinct `a`, so only the email clashes (a missing
                        // compound component counts as null).
                        doc! { "_id": 3, "email": "m", "a": "p3" },
                        doc! { "_id": 4, "email": "m", "a": "p4" },
                    ],
                )
            }),
            "email",
        ),
        (
            "dup compound",
            Box::new(|t| insert(&db, t, vec![doc! { "_id": 3, "a": "a", "b": "bc" }])),
            "a\u{1}b",
        ),
        (
            "update into dup email",
            Box::new(|t| {
                db.collection("t")
                    .find(doc! { "_id": 2 })
                    .update(doc! { "$set": { "email": "x@y" } })
                    .execute(t)
                    .map(|r| r.affected)
            }),
            "email",
        ),
        (
            "update into dup compound",
            Box::new(|t| {
                db.collection("t")
                    .find(doc! { "_id": 2 })
                    .update(doc! { "$set": { "a": "a", "b": "bc" } })
                    .execute(t)
                    .map(|r| r.affected)
            }),
            "a\u{1}b",
        ),
        (
            "replace into dup email",
            Box::new(|t| {
                db.collection("t")
                    .find(doc! { "_id": 2 })
                    .replace(doc! { "email": "x@y" })
                    .execute(t)
                    .map(|r| r.affected)
            }),
            "email",
        ),
        (
            "upsert into dup email",
            Box::new(|t| {
                db.collection("t")
                    .upsert_many(vec![doc! { "_id": 5, "email": "x@y" }])
                    .execute(t)
                    .map(|r| r.affected)
            }),
            "email",
        ),
        // A missing field and null share one slot (issue #20). Distinct `a`
        // keeps the compound index out of it.
        (
            "missing email twice",
            Box::new(|t| {
                insert(
                    &db,
                    t,
                    vec![doc! { "_id": 3, "a": "p3" }, doc! { "_id": 4, "a": "p4" }],
                )
            }),
            "email",
        ),
        (
            "null and missing email",
            Box::new(|t| {
                insert(
                    &db,
                    t,
                    vec![
                        doc! { "_id": 3, "a": "p3", "email": Bson::Null },
                        doc! { "_id": 4, "a": "p4" },
                    ],
                )
            }),
            "email",
        ),
        (
            "unique index over existing dups",
            Box::new(|t| {
                insert(
                    &db,
                    t,
                    vec![
                        doc! { "_id": 8, "u": "d", "email": "e8", "a": "p8" },
                        doc! { "_id": 9, "u": "d", "email": "e9", "a": "p9" },
                    ],
                )?;
                db.collection("t")
                    .indexes()
                    .create("u", IndexOptions::unique())
                    .execute(t)
                    .map(|_| 0)
            }),
            "u",
        ),
    ];
    for (what, f, index) in &rejected {
        let txn = db.begin(false).unwrap();
        let r = f(&txn);
        if *index == "_id" {
            assert!(matches!(r, Err(DbError::DuplicateKey(_))), "{what}: {r:?}");
        } else {
            assert!(unique(&r, index), "{what}: {r:?}");
        }
        txn.rollback().unwrap();
    }
    assert_eq!(snapshot(&db, "t"), before);

    // Not duplicates: values that only look alike byte-wise, and documents
    // without the field (a unique index is sparse).
    let accepted: Vec<(&str, Vec<Document>)> = vec![
        (
            "email with trailing NUL",
            vec![doc! { "_id": 3, "email": "x@y\0" }],
        ),
        ("email prefix", vec![doc! { "_id": 3, "email": "x@" }]),
        (
            "compound shifted boundary",
            vec![doc! { "_id": 3, "a": "ab", "b": "c" }],
        ),
        (
            "compound empty first",
            vec![doc! { "_id": 3, "a": "", "b": "abc" }],
        ),
        (
            "compound empty second",
            vec![doc! { "_id": 3, "a": "abc", "b": "" }],
        ),
        (
            "compound swapped",
            vec![doc! { "_id": 3, "a": "bc", "b": "a" }],
        ),
    ];
    for (what, docs) in accepted {
        let txn = db.begin(false).unwrap();
        let n = docs.len() as u64;
        assert_eq!(insert(&db, &txn, docs).unwrap(), n, "{what}");
        txn.rollback().unwrap();
    }
}

#[test]
fn duplicate_keys_are_typed_errors_memory() {
    check_duplicates(memory);
}

#[test]
fn duplicate_keys_are_typed_errors_redb() {
    check_duplicates(redb);
}

/// Equality treats `1`, `1_i64` and `1.0` as one value, and `-0.0` as `0`, so
/// a unique index does too (issue #20).
#[test]
fn unique_index_rejects_numerically_equal_values() {
    let db = seeded(MemoryStore::new());
    for (a, b) in [
        (Bson::Int32(1), Bson::Double(1.0)),
        (Bson::Int32(1), Bson::Int64(1)),
        (Bson::Double(-0.0), Bson::Double(0.0)),
    ] {
        let txn = db.begin(false).unwrap();
        let r = insert(
            &db,
            &txn,
            vec![
                doc! { "_id": 10, "email": a.clone() },
                doc! { "_id": 11, "email": b.clone() },
            ],
        );
        assert!(
            matches!(r, Err(DbError::UniqueViolation { .. })),
            "{a:?} vs {b:?}: {r:?}"
        );
        txn.rollback().unwrap();
    }
}

// ── Store written by a newer Slate ──────────────────────────────

/// The `_sys_` format markers, as `slate-engine`'s `kv/formats.rs` lays them
/// out on disk.
const SYS_CF: &str = "_sys_";
const CATALOG_MARKER: &[u8] = b"m\x00catalog_version";
const INDEX_ENCODING_MARKER: &[u8] = b"m\x00index_encoding_version";

/// A store shared through an `Arc`, so a test can read it back after a
/// `DatabaseBuilder::open` that consumed (and, on failure, dropped) its handle.
struct Shared<S>(Arc<S>);

impl<S: Store> Store for Shared<S> {
    type Txn<'a>
        = S::Txn<'a>
    where
        Self: 'a;

    fn begin(&self, read_only: bool) -> Result<Self::Txn<'_>, StoreError> {
        self.0.begin(read_only)
    }

    fn begin_with_durability(&self, durability: Durability) -> Result<Self::Txn<'_>, StoreError> {
        self.0.begin_with_durability(durability)
    }

    fn default_durability(&self) -> Durability {
        self.0.default_durability()
    }

    fn create_cf(&self, name: &str) -> Result<(), StoreError> {
        self.0.create_cf(name)
    }

    fn drop_cf(&self, name: &str) -> Result<(), StoreError> {
        self.0.drop_cf(name)
    }

    fn delete_range(&self, cf: &str, range: impl RangeBounds<Vec<u8>>) -> Result<(), StoreError> {
        self.0.delete_range(cf, range)
    }
}

/// Set the given `_sys_` format markers, as a store written by another Slate
/// would have them.
fn stamp_markers<S: Store>(store: &S, markers: &[(&[u8], u8)]) {
    store.create_cf(SYS_CF).unwrap();
    let txn = store.begin(false).unwrap();
    let sys = txn.cf(SYS_CF).unwrap();
    for (key, version) in markers {
        txn.put(&sys, key, &[*version]).unwrap();
    }
    txn.commit().unwrap();
}

/// Every key and value in the `_sys_` and default column families.
fn store_contents<S: Store>(store: &S) -> Vec<(&'static str, Vec<u8>, Vec<u8>)> {
    let txn = store.begin(true).unwrap();
    let mut out = Vec::new();
    for name in [SYS_CF, DEFAULT_CF] {
        let cf = txn.cf(name).unwrap();
        for entry in txn.scan_prefix(&cf, b"").unwrap() {
            let (k, v) = entry.unwrap();
            out.push((name, k, v));
        }
    }
    txn.rollback().unwrap();
    out
}

fn expect_unsupported<S: Store + Send + Sync + 'static>(
    store: S,
    want_format: &str,
    want_found: u8,
) {
    match DatabaseBuilder::new().open(store) {
        Err(DbError::UnsupportedFormatVersion {
            format,
            found,
            supported,
        }) => {
            assert_eq!(format, want_format);
            assert_eq!(found, want_found);
            assert!(supported < found, "supported {supported} >= found {found}");
        }
        Err(other) => panic!("expected UnsupportedFormatVersion, got {other:?}"),
        Ok(_) => panic!("a store with a newer {want_format} format opened"),
    }
}

/// Opening a store whose format is newer than this binary must fail with the
/// typed `UnsupportedFormatVersion` (naming the format and both versions), not
/// `InvalidQuery`, so a caller can tell "upgrade Slate" apart. Both active
/// formats, each on a fresh store.
fn check_newer_format_refuses_typed<S: Store + Send + Sync + 'static>(
    make: fn() -> (S, Option<TempDir>),
) {
    for (marker, name) in [
        (CATALOG_MARKER, "catalog"),
        (INDEX_ENCODING_MARKER, "index_encoding"),
    ] {
        let (store, _dir) = make();
        stamp_markers(&store, &[(marker, u8::MAX)]);
        expect_unsupported(store, name, u8::MAX);
    }
}

#[test]
fn newer_format_refuses_with_typed_error_memory() {
    check_newer_format_refuses_typed(memory);
}

#[test]
fn newer_format_refuses_with_typed_error_redb() {
    check_newer_format_refuses_typed(redb);
}

/// A refused open writes nothing. The store has data, unique and compound
/// indexes, an old index encoding (v1, which on a normal open is migrated:
/// array markers added, compound entries rebuilt, marker stamped) and a
/// too-new catalog. Every format is checked before any is migrated, so the
/// refusal leaves every key and value exactly as it was.
fn check_refused_open_writes_nothing<S: Store + Send + Sync + 'static>(
    make: fn() -> (S, Option<TempDir>),
) {
    let (store, _dir) = make();
    let store = Arc::new(store);
    drop(seeded(Shared(Arc::clone(&store))));
    stamp_markers(
        &*store,
        &[(INDEX_ENCODING_MARKER, 1), (CATALOG_MARKER, u8::MAX)],
    );
    let before = store_contents(&*store);

    expect_unsupported(Shared(Arc::clone(&store)), "catalog", u8::MAX);

    let after = store_contents(&*store);
    assert!(
        after.iter().any(|(cf, k, v)| *cf == SYS_CF
            && k.as_slice() == INDEX_ENCODING_MARKER
            && v.as_slice() == [1]),
        "index-encoding marker was re-stamped"
    );
    assert_eq!(before, after, "a refused open changed the store");
}

#[test]
fn refused_open_writes_nothing_memory() {
    check_refused_open_writes_nothing(memory);
}

#[test]
fn refused_open_writes_nothing_redb() {
    check_refused_open_writes_nothing(redb);
}
