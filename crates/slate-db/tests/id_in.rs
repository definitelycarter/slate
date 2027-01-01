//! `$in` on the primary key, and SQL `c._id IN (…)`, planned as key lookups
//! (#137): the same rows as a scan for every id type, repeated, missing, null and
//! non-scalar values, and the lists that must keep scanning. `id_numbers.rs` covers
//! numeric ids in depth.

use bson::oid::ObjectId;
use bson::{Bson, DateTime, RawDocumentBuf, doc, rawdoc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder};
use slate_store::MemoryStore;

const OID: ObjectId = ObjectId::from_bytes([7; 12]);

/// One document per id type the engine accepts, with the numeric ones stored
/// under every type that holds the same value. `n` counts them; `kind` is indexed.
fn seed() -> Database<MemoryStore> {
    let ids = vec![
        Bson::String("a".into()),
        Bson::String("b".into()),
        Bson::String("1".into()),
        Bson::String(String::new()),
        Bson::ObjectId(OID),
        Bson::DateTime(DateTime::from_millis(1)),
        Bson::DateTime(DateTime::from_millis(-1)),
        Bson::Boolean(true),
        Bson::Boolean(false),
        Bson::Int32(1),
        Bson::Int64(1),
        Bson::Double(1.0),
        Bson::Double(0.0),
        Bson::Double(-0.0),
        Bson::Double(2.5),
        Bson::Double(f64::NAN),
    ];
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    db.collection("t")
        .indexes()
        .create("kind", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    let docs: Vec<_> = ids
        .into_iter()
        .enumerate()
        .map(|(n, id)| doc! { "_id": id, "n": n as i32, "kind": if n % 2 == 0 { "even" } else { "odd" } })
        .collect();
    db.collection("t").insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

fn id_in(values: Vec<Bson>) -> RawDocumentBuf {
    RawDocumentBuf::try_from(&doc! { "_id": { "$in": values } }).unwrap()
}

/// The `n` of every match, in result order.
fn find(db: &Database<MemoryStore>, filter: RawDocumentBuf) -> Vec<i32> {
    let txn = db.begin(true).unwrap();
    db.collection("t")
        .find(filter)
        .iter_raw(&txn)
        .unwrap()
        .map(|r| r.unwrap().get_i32("n").unwrap())
        .collect()
}

fn sql(db: &Database<MemoryStore>, sql: &str) -> Vec<i32> {
    let txn = db.begin(true).unwrap();
    db.collection("t")
        .query(sql)
        .iter::<i32>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

fn explain(db: &Database<MemoryStore>, filter: RawDocumentBuf) -> String {
    let txn = db.begin(true).unwrap();
    db.collection("t").find(filter).explain(&txn).unwrap()
}

fn explain_sql(db: &Database<MemoryStore>, sql: &str) -> String {
    let txn = db.begin(true).unwrap();
    db.collection("t").query(sql).explain(&txn).unwrap()
}

fn scans(plan: &str) -> bool {
    plan.lines().any(|l| l.trim_start().starts_with("Scan"))
}

fn assert_key_lookup(plan: &str, ids: usize) {
    assert!(!scans(plan), "expected no scan: {plan}");
    assert!(plan.contains("KeyLookup"), "expected a key lookup: {plan}");
    assert!(
        plan.contains(&format!("Values ({ids} rows)")),
        "expected {ids} ids: {plan}"
    );
}

/// Run `filter`, assert it returns what a scan returns, and give back the sorted
/// `n`s. The scan is forced by an `$or` with an unindexed branch that is never
/// true.
fn same_as_scan(db: &Database<MemoryStore>, filter: RawDocumentBuf) -> Vec<i32> {
    let forced = rawdoc! { "$or": [filter.clone(), { "nope": true }] };
    assert!(scans(&explain(db, forced.clone())));
    let mut expected = find(db, forced);
    let mut got = find(db, filter.clone());
    expected.sort();
    got.sort();
    assert_eq!(got, expected, "differs from a scan: {filter:?}");
    got
}

#[test]
fn every_exact_id_type_is_looked_up() {
    let db = seed();
    let values = vec![
        Bson::String("a".into()),
        Bson::String("1".into()),
        Bson::String(String::new()),
        Bson::ObjectId(OID),
        Bson::DateTime(DateTime::from_millis(1)),
        Bson::DateTime(DateTime::from_millis(-1)),
        Bson::Boolean(true),
        Bson::Boolean(false),
    ];
    assert_key_lookup(&explain(&db, id_in(values.clone())), values.len());
    assert_eq!(
        same_as_scan(&db, id_in(values.clone())),
        vec![0, 2, 3, 4, 5, 6, 7, 8]
    );
    // Every pair, so no type is matched through another's key.
    for x in &values {
        for y in &values {
            same_as_scan(&db, id_in(vec![x.clone(), y.clone()]));
        }
    }
}

#[test]
fn repeated_and_missing_ids() {
    let db = seed();
    let filter = rawdoc! { "_id": { "$in": ["b", "gone", "a", "b", "a", "gone"] } };
    assert_key_lookup(&explain(&db, filter.clone()), 3);
    // Results follow the list, each document once.
    assert_eq!(find(&db, filter.clone()), vec![1, 0]);
    same_as_scan(&db, filter);
    assert!(same_as_scan(&db, rawdoc! { "_id": { "$in": ["x", "y"] } }).is_empty());
    assert!(find(&db, rawdoc! { "_id": { "$in": [] } }).is_empty());
    // Longer than any stored id can be.
    let long = "x".repeat(usize::from(u16::MAX) + 1);
    assert_eq!(
        same_as_scan(
            &db,
            id_in(vec![Bson::String(long), Bson::String("a".into())])
        ),
        vec![0]
    );
}

/// A number is looked up under every type it could be stored as (#88): `ids` is
/// how many that makes.
#[test]
fn a_list_with_a_number_is_looked_up() {
    let db = seed();
    for (values, ids, expected) in [
        (vec![Bson::Int32(1), "a".into()], 4, vec![0, 9, 10, 11]),
        (vec!["a".into(), Bson::Int64(1)], 4, vec![0, 9, 10, 11]),
        (
            vec![Bson::Double(1.0), Bson::Int32(0)],
            7,
            vec![9, 10, 11, 12, 13],
        ),
        (vec![Bson::Int32(1), Bson::Int32(1)], 3, vec![9, 10, 11]),
        (vec![Bson::Int32(1), Bson::Double(1.0)], 3, vec![9, 10, 11]),
        (vec![Bson::Double(2.5), Bson::Double(3.5)], 2, vec![14]),
    ] {
        assert_key_lookup(&explain(&db, id_in(values.clone())), ids);
        assert_eq!(same_as_scan(&db, id_in(values)), expected);
    }
}

/// From 2^53 up, `=` matches more integers than can be looked up, and a
/// `Decimal128` can't be a stored id but can equal one.
#[test]
fn a_list_with_a_number_a_lookup_cannot_answer_still_scans() {
    let db = seed();
    for (values, expected) in [
        (
            vec![Bson::Decimal128("1".parse().unwrap()), "a".into()],
            vec![0, 9, 10, 11],
        ),
        (vec![Bson::Int64(1 << 53), "a".into()], vec![0]),
        (vec![Bson::Double(-1e17), "a".into()], vec![0]),
        // `find` doesn't plan an equality with NaN as one; it matches nothing.
        (vec![Bson::Double(f64::NAN), "a".into()], vec![0]),
    ] {
        let plan = explain(&db, id_in(values.clone()));
        assert!(scans(&plan), "expected a scan for {values:?}: {plan}");
        assert_eq!(same_as_scan(&db, id_in(values)), expected);
    }
}

#[test]
fn null_and_non_scalar_values_match_the_scan() {
    let db = seed();
    assert_eq!(
        same_as_scan(&db, rawdoc! { "_id": { "$in": [null, "a"] } }),
        vec![0]
    );
    let query = |values: &str| format!("SELECT VALUE c.n FROM c WHERE c._id IN ({values})");
    for values in [r#""a", null"#, r#""a", [1]"#, r#""a", {"x": 1}"#] {
        assert_eq!(sql(&db, &query(values)), vec![0], "{values}");
    }
}

#[test]
fn sql_in_and_or_are_looked_up() {
    let db = seed();
    for filter in [
        r#"c._id IN ("b", "a", "b")"#,
        r#"c._id = "b" OR "a" = c._id"#,
        r#"DOCUMENTID(c) IN ("b", "a")"#,
    ] {
        let query = format!("SELECT VALUE c.n FROM c WHERE {filter}");
        assert_key_lookup(&explain_sql(&db, &query), 2);
        assert_eq!(sql(&db, &query), vec![1, 0], "{filter}");
    }
}

#[test]
fn a_list_inside_an_and_is_looked_up() {
    let db = seed();
    let ids = || rawdoc! { "$in": ["a", "b", "1"] };
    // Beside an unindexed and an indexed field: both stay as the filter.
    for other in [rawdoc! { "n": { "$gte": 1 } }, rawdoc! { "kind": "odd" }] {
        let filter = rawdoc! { "$and": [other, { "_id": ids() }] };
        let plan = explain(&db, filter.clone());
        assert_key_lookup(&plan, 3);
        assert!(plan.contains("Filter"), "{plan}");
        assert!(same_as_scan(&db, filter).contains(&1));
    }
    // Two pk conditions: the shorter list is looked up, the other filters.
    let filter = rawdoc! { "$and": [{ "_id": ids() }, { "_id": "a" }] };
    assert_key_lookup(&explain(&db, filter.clone()), 1);
    assert_eq!(same_as_scan(&db, filter), vec![0]);
    let filter = rawdoc! { "$and": [{ "_id": ids() }, { "_id": { "$in": ["b", "z"] } }] };
    assert_key_lookup(&explain(&db, filter.clone()), 2);
    assert_eq!(same_as_scan(&db, filter), vec![1]);
}

#[test]
fn nin_and_a_mixed_or_still_scan() {
    let db = seed();
    let nin = rawdoc! { "_id": { "$nin": ["a", "b"] } };
    assert!(scans(&explain(&db, nin.clone())));
    assert_eq!(find(&db, nin).len(), 14);
    assert!(scans(&explain_sql(
        &db,
        r#"SELECT VALUE c.n FROM c WHERE c._id NOT IN ("a", "b")"#
    )));
    let mixed = rawdoc! { "$or": [{ "_id": { "$in": ["a", "b"] } }, { "n": 4 }] };
    assert!(scans(&explain(&db, mixed.clone())));
    assert_eq!(same_as_scan(&db, mixed), vec![0, 1, 4]);
}

#[test]
fn update_and_delete_touch_each_listed_document_once() {
    let db = seed();
    let filter = || rawdoc! { "_id": { "$in": ["a", "b", "a", "gone"] } };
    let txn = db.begin(false).unwrap();
    let plan = db
        .collection("t")
        .find(filter())
        .delete()
        .explain(&txn)
        .unwrap();
    assert_key_lookup(&plan, 3);
    db.collection("t")
        .find(filter())
        .update(doc! { "$inc": { "n": 100 } })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(find(&db, filter()), vec![100, 101]);

    let txn = db.begin(false).unwrap();
    db.collection("t")
        .find(filter())
        .delete()
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    assert!(find(&db, filter()).is_empty());
    assert_eq!(find(&db, rawdoc! {}).len(), 14);
}
