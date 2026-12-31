//! `IndexMerge` identifies documents by their exact `_id` (#135).
//!
//! It used to compare a bare 64-bit hash that was the same for every datetime,
//! double and boolean id, so a union dropped documents and an intersection kept
//! ones that didn't match, and `delete` then removed them. Every query here must
//! pick the same documents with and without indexes, for each id type the engine
//! accepts.

use bson::{Bson, DateTime, Document, doc, oid::ObjectId};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder};
use slate_store::MemoryStore;

/// Every id type the engine accepts, plus ids that are equal as numbers, or have
/// the same bytes, but name different documents.
fn id_sets() -> Vec<(&'static str, Vec<Bson>)> {
    let oid = |n: u8| Bson::ObjectId(ObjectId::from_bytes([n; 12]));
    let date = |ms: i64| Bson::DateTime(DateTime::from_millis(ms));
    vec![
        ("string", vec!["a".into(), "b".into(), "c".into()]),
        ("objectid", vec![oid(1), oid(2), oid(3)]),
        ("int32", vec![1_i32.into(), 2_i32.into(), 3_i32.into()]),
        ("int64", vec![1_i64.into(), 2_i64.into(), 3_i64.into()]),
        ("double", vec![1.5.into(), 2.5.into(), 3.5.into()]),
        (
            "special doubles",
            vec![0.0.into(), (-0.0).into(), f64::NAN.into()],
        ),
        ("datetime", vec![date(1), date(2), date(3)]),
        ("boolean", vec![false.into(), true.into()]),
        (
            "mixed",
            vec![
                1_i32.into(),
                1_i64.into(),
                1.0.into(),
                "1".into(),
                true.into(),
                date(1),
            ],
        ),
    ]
}

/// One document per id: `n` = 0, 1, 2, ... and `m` = 10, 11, 12, ...
fn seed(ids: &[Bson], indexed: bool) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let coll = db.collection("t");
    if indexed {
        for field in ["n", "m"] {
            coll.indexes()
                .create(field, IndexOptions::default())
                .execute(&txn)
                .unwrap();
        }
    }
    let docs: Vec<Document> = ids
        .iter()
        .zip(0_i32..)
        .map(|(id, n)| doc! { "_id": id.clone(), "n": n, "m": n + 10 })
        .collect();
    coll.insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

/// Filters planned as an `IndexMerge`, the same condition in SQL, and the `n`
/// of each document they match among six (fewer documents just match fewer).
fn cases() -> Vec<(Document, &'static str, Vec<i32>)> {
    vec![
        (
            doc! { "n": { "$in": [0, 1, 2] } },
            "c.n IN (0, 1, 2)",
            vec![0, 1, 2],
        ),
        (
            doc! { "$or": [{ "n": 0 }, { "m": { "$gt": 10 } }] },
            "c.n = 0 OR c.m > 10",
            vec![0, 1, 2, 3, 4, 5],
        ),
        // Both sides find `n` = 1: it must come back once.
        (
            doc! { "$or": [{ "n": { "$lte": 1 } }, { "m": 11 }] },
            "c.n <= 1 OR c.m = 11",
            vec![0, 1],
        ),
        // Each side finds documents, but never the same one.
        (
            doc! { "n": 0, "m": { "$gt": 10 } },
            "c.n = 0 AND c.m > 10",
            vec![],
        ),
        (
            doc! { "n": { "$gte": 1 }, "m": { "$lt": 12 } },
            "c.n >= 1 AND c.m < 12",
            vec![1],
        ),
        // A union inside an intersection.
        (
            doc! { "n": { "$in": [0, 1] }, "m": { "$gt": 10 } },
            "c.n IN (0, 1) AND c.m > 10",
            vec![1],
        ),
    ]
}

/// Every document in the collection, sorted. Compared in debug form, which
/// shows the id's type and sign, and where `NaN` equals `NaN`.
fn contents(db: &Database<MemoryStore>) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    let mut docs: Vec<String> = db
        .collection("t")
        .find(doc! {})
        .iter::<Document>(&txn)
        .unwrap()
        .map(|d| format!("{:?}", d.unwrap()))
        .collect();
    docs.sort();
    docs
}

/// Run `check` for each id set, case and indexing, with the ids the case should
/// match and the ones it should leave alone.
fn for_each_case(
    check: impl Fn(&Database<MemoryStore>, &Document, &str, &[(Bson, i32)], &[(Bson, i32)], &str),
) {
    for (name, ids) in id_sets() {
        for (filter, sql, want) in cases() {
            for indexed in [false, true] {
                let db = seed(&ids, indexed);
                let context = format!("{name} ids, {filter}, indexed={indexed}");
                let txn = db.begin(true).unwrap();
                let plan = db
                    .collection("t")
                    .find(filter.clone())
                    .explain(&txn)
                    .unwrap();
                assert_eq!(plan.contains("IndexMerge"), indexed, "{context}: {plan}");
                txn.rollback().unwrap();
                let (matched, rest): (Vec<_>, Vec<_>) = ids
                    .iter()
                    .cloned()
                    .zip(0_i32..)
                    .partition(|(_, n)| want.contains(n));
                check(&db, &filter, sql, &matched, &rest, &context);
            }
        }
    }
}

/// The debug form of `docs`, sorted, as [`contents`] shows them.
fn shown(docs: impl IntoIterator<Item = Document>) -> Vec<String> {
    let mut out: Vec<String> = docs.into_iter().map(|d| format!("{d:?}")).collect();
    out.sort();
    out
}

fn original((id, n): &(Bson, i32)) -> Document {
    doc! { "_id": id.clone(), "n": *n, "m": *n + 10 }
}

#[test]
fn reads_return_exactly_the_matching_documents() {
    for_each_case(|db, filter, sql, matched, _, context| {
        let want = shown(matched.iter().map(original));
        let txn = db.begin(true).unwrap();
        let coll = db.collection("t");
        let found = coll
            .find(filter.clone())
            .iter::<Document>(&txn)
            .unwrap()
            .map(|d| d.unwrap());
        assert_eq!(shown(found), want, "find: {context}");
        let selected = coll
            .query(format!("SELECT * FROM c WHERE {sql}").as_str())
            .iter::<Document>(&txn)
            .unwrap()
            .map(|d| d.unwrap());
        assert_eq!(shown(selected), want, "SQL: {context}");
    });
}

#[test]
fn delete_removes_exactly_the_matching_documents() {
    for_each_case(|db, filter, _, matched, rest, context| {
        let txn = db.begin(false).unwrap();
        let affected = db
            .collection("t")
            .find(filter.clone())
            .delete()
            .execute(&txn)
            .unwrap()
            .affected;
        txn.commit().unwrap();
        assert_eq!(affected, matched.len() as u64, "{context}");
        assert_eq!(contents(db), shown(rest.iter().map(original)), "{context}");
    });
}

#[test]
fn update_changes_exactly_the_matching_documents() {
    for_each_case(|db, filter, _, matched, rest, context| {
        let txn = db.begin(false).unwrap();
        let affected = db
            .collection("t")
            .find(filter.clone())
            .update(doc! { "hit": true })
            .execute(&txn)
            .unwrap()
            .affected;
        txn.commit().unwrap();
        assert_eq!(affected, matched.len() as u64, "{context}");
        let updated = matched.iter().map(|m| {
            let mut d = original(m);
            d.insert("hit", true);
            d
        });
        assert_eq!(
            contents(db),
            shown(updated.chain(rest.iter().map(original))),
            "{context}"
        );
    });
}
