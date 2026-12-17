//! Error paths through the public API: malformed SQL, unknown and malformed
//! Mongo operators, wrong argument types, missing collections and unique-key
//! violations. Each must come back as a typed `DbError` (asserted by variant),
//! never a panic, and never as a silently wrong result. Every case runs on the
//! memory and the redb store.

use bson::{Bson, Document, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, DatabaseTransaction, DbError};
use slate_store::{MemoryStore, RedbStore, Store};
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
        // An unknown function is caught only when a row is evaluated (see
        // `unknown_function_errors_on_an_empty_collection`), so not by explain.
        if !sql.contains("NOSUCHFN") {
            let r = db.collection("t").query(sql).explain(&txn);
            assert!(is_invalid_query(&r), "explain {sql:?}: {r:?}");
        }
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

/// An unknown function is reported by the evaluator, so only once a row is
/// evaluated: on an empty collection (or one whose filter matches nothing) the
/// query succeeds with no rows.
///
/// Ignored: rejecting it at plan time needs the planner to know every builtin
/// and registered UDF name. See the PR that added this test.
#[test]
#[ignore = "known bug: unknown SQL function passes on an empty collection"]
fn unknown_function_errors_on_an_empty_collection() {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("empty").execute(&txn).unwrap();
    let r = sql_count(&db, &txn, "empty", "SELECT NOSUCHFN(c.a) FROM c");
    assert!(is_invalid_query(&r), "{r:?}");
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
        // Non-numeric `$inc` amounts: the field used to be deleted.
        doc! { "$inc": { "n": "x" } },
        doc! { "$inc": { "n": Bson::Null } },
        doc! { "$inc": { "n": [1] } },
        // `$pop` only removes the last element; Mongo's `-1` (remove the first)
        // used to remove the last one too.
        doc! { "$pop": { "arr": -1 } },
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
/// report success and delete the field: the helpers they desugar to return
/// `undefined` on a type mismatch, and assigning `undefined` removes a field.
/// Mongo rejects both.
///
/// Ignored: `INC`/`RPUSH`/`LPUSH` are also SQL functions documented to return
/// `undefined` on a mismatch, so making the update fail needs a design
/// decision. See the PR that added this test.
#[test]
#[ignore = "known bug: $inc/$push on a mismatched field type delete the field"]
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
        assert!(is_invalid_query(&r), "{update:?}: {r:?}");
        txn.commit().unwrap();
        assert_eq!(snapshot(&db, "t"), before, "{update:?} changed data");
    }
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
                        doc! { "_id": 3, "email": "m" },
                        doc! { "_id": 4, "email": "m" },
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
        (
            "unique index over existing dups",
            Box::new(|t| {
                insert(
                    &db,
                    t,
                    vec![doc! { "_id": 8, "u": "d" }, doc! { "_id": 9, "u": "d" }],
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
        ("missing twice", vec![doc! { "_id": 3 }, doc! { "_id": 4 }]),
        (
            "null twice",
            vec![
                doc! { "_id": 3, "email": Bson::Null },
                doc! { "_id": 4, "email": Bson::Null },
            ],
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

/// Equality treats `1`, `1_i64` and `1.0` as one value, and `-0.0` as `0`, but
/// a unique index lets them coexist: its key keeps each value's type tag (and
/// the sign of zero), unlike the f64-collapsed secondary index key.
///
/// Ignored: fixing it changes the unique key encoding, which is on disk. See
/// the PR that added this test.
#[test]
#[ignore = "known bug: unique index allows numerically equal values"]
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
