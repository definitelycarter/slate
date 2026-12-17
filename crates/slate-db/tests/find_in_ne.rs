//! Mongo `$in`, `$nin` and `$ne` through `find`: Mongo semantics over scalar,
//! array, null and missing fields, agreement with SQL `IN`/`!=` where the two
//! overlap, the same results with and without an index, and an indexed `$in`
//! planned as index lookups rather than a full scan.

use bson::{Bson, RawDocumentBuf, doc, rawdoc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder};
use slate_store::MemoryStore;

/// One document per shape `status` can take. `n` is an indexed scalar field for
/// the plan tests.
fn seed(indexed: bool) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    if indexed {
        for field in ["status", "n"] {
            db.collection("t")
                .indexes()
                .create(field, IndexOptions::default())
                .execute(&txn)
                .unwrap();
        }
    }
    db.collection("t")
        .insert_many(vec![
            doc! { "_id": "a", "status": "active", "n": 1 },
            doc! { "_id": "b", "status": "snoozed", "n": 2 },
            doc! { "_id": "c", "status": "rejected", "n": 3 },
            doc! { "_id": "d", "n": 4 },
            doc! { "_id": "e", "status": Bson::Null, "n": 5 },
            doc! { "_id": "f", "status": 5, "n": 6 },
            doc! { "_id": "g", "status": ["active", "z"], "n": 7 },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn find_ids(db: &Database<MemoryStore>, filter: RawDocumentBuf) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    let mut ids: Vec<String> = db
        .collection("t")
        .find(filter)
        .iter_raw(&txn)
        .unwrap()
        .map(|r| r.unwrap().get_str("_id").unwrap().to_string())
        .collect();
    txn.rollback().unwrap();
    ids.sort();
    ids
}

fn sql_ids(db: &Database<MemoryStore>, sql: &str) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    let mut ids: Vec<String> = db
        .collection("t")
        .query(sql)
        .iter::<String>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    txn.rollback().unwrap();
    ids.sort();
    ids
}

fn explain(db: &Database<MemoryStore>, filter: RawDocumentBuf) -> String {
    let txn = db.begin(true).unwrap();
    let plan = db.collection("t").find(filter).explain(&txn).unwrap();
    txn.rollback().unwrap();
    plan
}

/// Run `filter` against both an unindexed and an indexed collection, assert
/// they agree, and return the ids.
fn both(filter: RawDocumentBuf) -> Vec<String> {
    let plain = find_ids(&seed(false), filter.clone());
    let indexed = find_ids(&seed(true), filter.clone());
    assert_eq!(plain, indexed, "indexed result differs for {filter:?}");
    plain
}

#[test]
fn in_matches_scalars_and_array_elements() {
    // `g` holds an array containing "active": found with and without the
    // index (a scalar index has no entry for it, so the planner doesn't answer
    // `$in` from that index alone while `status` holds an array).
    assert_eq!(
        both(rawdoc! { "status": { "$in": ["active", "snoozed"] } }),
        vec!["a", "b", "g"]
    );
    assert_eq!(both(rawdoc! { "status": "active" }), vec!["a", "g"]);
}

#[test]
fn in_coerces_numbers_like_eq() {
    assert_eq!(both(rawdoc! { "status": { "$in": [5.0] } }), vec!["f"]);
    assert_eq!(both(rawdoc! { "n": { "$in": [2, 4.0] } }), vec!["b", "d"]);
}

#[test]
fn empty_in_matches_nothing() {
    assert!(both(rawdoc! { "status": { "$in": [] } }).is_empty());
}

#[test]
fn in_null_also_matches_missing() {
    assert_eq!(
        both(rawdoc! { "status": { "$in": [null] } }),
        vec!["d", "e"]
    );
    assert_eq!(
        both(rawdoc! { "status": { "$in": [null, "snoozed"] } }),
        vec!["b", "d", "e"]
    );
}

#[test]
fn ne_matches_missing_and_skips_arrays_containing_the_value() {
    assert_eq!(
        both(rawdoc! { "status": { "$ne": "active" } }),
        vec!["b", "c", "d", "e", "f"]
    );
}

#[test]
fn ne_null_excludes_null_and_missing() {
    assert_eq!(
        both(rawdoc! { "status": { "$ne": null } }),
        vec!["a", "b", "c", "f", "g"]
    );
}

#[test]
fn nin_is_the_complement_of_in() {
    assert_eq!(
        both(rawdoc! { "status": { "$nin": ["active", "snoozed"] } }),
        vec!["c", "d", "e", "f"]
    );
    assert_eq!(
        both(rawdoc! { "status": { "$nin": [] } }),
        vec!["a", "b", "c", "d", "e", "f", "g"]
    );
}

#[test]
fn ne_combines_with_other_operators() {
    assert_eq!(
        both(rawdoc! { "status": { "$ne": "active", "$exists": true } }),
        vec!["b", "c", "e", "f"]
    );
    assert_eq!(
        both(rawdoc! { "n": { "$gt": 2, "$nin": [4, 6] } }),
        vec!["c", "e", "g"]
    );
}

#[test]
fn matches_sql_where_the_semantics_overlap() {
    // Over a defined scalar field, Mongo `$in`/`$nin`/`$ne` are SQL
    // `IN`/`NOT IN`/`!=`. (`n` is a scalar on every document.)
    let db = seed(false);
    assert_eq!(
        find_ids(&db, rawdoc! { "n": { "$in": [1, 3, 9] } }),
        sql_ids(&db, "SELECT VALUE c._id FROM c WHERE c.n IN (1, 3, 9)")
    );
    assert_eq!(
        find_ids(&db, rawdoc! { "n": { "$nin": [1, 3, 9] } }),
        sql_ids(&db, "SELECT VALUE c._id FROM c WHERE c.n NOT IN (1, 3, 9)")
    );
    assert_eq!(
        find_ids(&db, rawdoc! { "n": { "$ne": 3 } }),
        sql_ids(&db, "SELECT VALUE c._id FROM c WHERE c.n != 3")
    );
}

#[test]
fn indexed_in_plans_as_index_lookups() {
    let db = seed(true);
    let plan = explain(&db, rawdoc! { "n": { "$in": [1, 3] } });
    assert!(
        plan.contains("IndexMerge"),
        "expected an index union: {plan}"
    );
    assert!(plan.contains("IndexScan"), "expected index scans: {plan}");
    assert!(plan.contains("KeyLookup"), "expected a key lookup: {plan}");
    assert!(
        !plan.lines().any(|l| l.trim_start().starts_with("Scan")),
        "indexed $in must not fall back to a full scan: {plan}"
    );
    assert_eq!(
        find_ids(&db, rawdoc! { "n": { "$in": [1, 3] } }),
        vec!["a", "c"]
    );

    // One value is a plain indexed equality.
    let plan = explain(&db, rawdoc! { "n": { "$in": [1] } });
    assert!(plan.contains("IndexScan"), "expected an index scan: {plan}");
    assert!(
        !plan.lines().any(|l| l.trim_start().starts_with("Scan")),
        "single-value $in must not fall back to a full scan: {plan}"
    );
}

#[test]
fn unindexable_in_falls_back_to_a_scan() {
    // `null` isn't in a sparse index, so a list containing it can't be served
    // from the index — the whole `$in` is a filtered scan (results checked in
    // `in_null_also_matches_missing`).
    let plan = explain(&seed(true), rawdoc! { "n": { "$in": [null, 1] } });
    assert!(
        plan.lines().any(|l| l.trim_start().starts_with("Scan")),
        "expected a scan: {plan}"
    );
}
