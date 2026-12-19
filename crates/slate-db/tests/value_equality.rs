//! `GROUP BY` and `=` / `!=` compare arrays, documents and `ObjectId`s by value
//! (#70).
//!
//! Before the fix, `GROUP BY` called two values equal when the sort order did,
//! and the sort order ranks every array alike (and every document, and every
//! `ObjectId`), so distinct arrays merged into one group. `=` compared scalars
//! only, so `c.v = [1]` matched nothing. Expected results come from the Cosmos
//! DB emulator (see `tools/cosmos-parity/queries/value_equality.sql`): deep
//! equality, numbers by value, object keys in any order.

use bson::oid::ObjectId;
use bson::{Bson, Document, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder};
use slate_store::MemoryStore;

/// The issue's documents plus key-order and nesting cases.
fn docs() -> Vec<Document> {
    vec![
        doc! { "_id": "1", "v": [1] },
        doc! { "_id": "2", "v": [2] },
        doc! { "_id": "3", "v": [1.0] },
        doc! { "_id": "4", "v": [3, 0] },
        doc! { "_id": "5", "v": { "a": 1 } },
        doc! { "_id": "6", "v": { "a": 2 } },
        doc! { "_id": "7", "v": { "a": 1, "b": 2 } },
        doc! { "_id": "8", "v": { "b": 2, "a": 1 } },
        doc! { "_id": "9", "v": 1 },
        doc! { "_id": "10", "v": [[1], { "a": 1 }] },
        doc! { "_id": "11", "v": [] },
        doc! { "_id": "12", "v": {} },
    ]
}

/// Open a collection `t` holding `docs`, with an index on `v` when `indexed`
/// (an array or document literal isn't an index bound, so the result must not
/// depend on it).
fn open(docs: Vec<Document>, indexed: bool) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let coll = db.collection("t");
    if indexed {
        coll.indexes()
            .create("v", IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    coll.insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

fn rows(db: &Database<MemoryStore>, sql: &str) -> Vec<Bson> {
    let txn = db.begin(true).unwrap();
    db.collection("t")
        .query(sql)
        .iter::<Bson>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

/// The `_id`s a `WHERE` predicate selects, sorted.
fn ids(db: &Database<MemoryStore>, pred: &str) -> Vec<String> {
    let mut out: Vec<String> = rows(db, &format!("SELECT VALUE c._id FROM c WHERE {pred}"))
        .into_iter()
        .map(|b| b.as_str().unwrap().to_owned())
        .collect();
    out.sort_by_key(|s| s.parse::<u32>().unwrap());
    out
}

/// `GROUP BY c.v` as sorted `"<value> x<count>"` strings, with whole floats
/// shown as integers (the group keeps its first member's representation).
fn groups(db: &Database<MemoryStore>) -> Vec<String> {
    let mut out: Vec<String> = rows(db, "SELECT c.v, COUNT(1) AS n FROM c GROUP BY c.v")
        .into_iter()
        .map(|b| {
            let d = b.as_document().unwrap();
            let v = d
                .get("v")
                .unwrap()
                .clone()
                .into_relaxed_extjson()
                .to_string();
            format!("{} x{}", v.replace(".0", ""), d.get_i64("n").unwrap())
        })
        .collect();
    out.sort();
    out
}

#[test]
fn group_by_groups_arrays_and_documents_by_value() {
    for indexed in [false, true] {
        let db = open(docs(), indexed);
        assert_eq!(
            groups(&db),
            [
                "1 x1",
                "[1] x2",
                "[2] x1",
                "[3,0] x1",
                "[[1],{\"a\":1}] x1",
                "[] x1",
                "{\"a\":1,\"b\":2} x2",
                "{\"a\":1} x1",
                "{\"a\":2} x1",
                "{} x1",
            ],
            "indexed={indexed}"
        );
    }
}

#[test]
fn group_by_groups_object_ids_by_value() {
    let (a, b, c) = (
        ObjectId::from_bytes([1; 12]),
        ObjectId::from_bytes([2; 12]),
        ObjectId::from_bytes([3; 12]),
    );
    let db = open(
        vec![
            doc! { "_id": "1", "v": a },
            doc! { "_id": "2", "v": b },
            doc! { "_id": "3", "v": c },
            doc! { "_id": "4", "v": a },
        ],
        false,
    );
    let mut counts: Vec<i64> = rows(&db, "SELECT VALUE COUNT(1) FROM c GROUP BY c.v")
        .into_iter()
        .map(|b| b.as_i64().unwrap())
        .collect();
    counts.sort();
    assert_eq!(counts, [1, 1, 2]);
}

#[test]
fn eq_compares_arrays_and_documents_by_value() {
    for indexed in [false, true] {
        let db = open(docs(), indexed);
        for (pred, want) in [
            ("c.v = [1]", vec!["1", "3"]),
            ("c.v = [1.0]", vec!["1", "3"]),
            ("c.v = []", vec!["11"]),
            ("c.v = [[1], {'a': 1}]", vec!["10"]),
            ("c.v = {'a': 1}", vec!["5"]),
            ("c.v = {'a': 1, 'b': 2}", vec!["7", "8"]),
            ("c.v = {'b': 2, 'a': 1}", vec!["7", "8"]),
            ("c.v = {}", vec!["12"]),
            ("c.v IN ([2], {'a': 2})", vec!["2", "6"]),
            (
                "c.v != [1]",
                vec!["2", "4", "5", "6", "7", "8", "9", "10", "11", "12"],
            ),
            // Ordering comparisons on arrays stay undefined (#71).
            ("c.v < [2]", vec![]),
        ] {
            assert_eq!(ids(&db, pred), want, "{pred} (indexed={indexed})");
        }
    }
}

#[test]
fn eq_compares_object_ids_by_value() {
    let (a, b) = (ObjectId::from_bytes([1; 12]), ObjectId::from_bytes([2; 12]));
    let db = open(
        vec![
            doc! { "_id": "1", "v": a, "w": a },
            doc! { "_id": "2", "v": a, "w": b },
        ],
        false,
    );
    assert_eq!(ids(&db, "c.v = c.w"), ["1"]);
    assert_eq!(ids(&db, "c.v != c.w"), ["2"]);
}

// ── The Mongo `find` surface ───────────────────────────────────────

/// How the `find` tests index the field `r`.
#[derive(Clone, Copy, Debug)]
enum RIndex {
    None,
    /// A single-field index on `r`.
    Field,
    /// A multikey index on `r.[]`.
    Multikey,
}

const R_INDEXES: [RIndex; 3] = [RIndex::None, RIndex::Field, RIndex::Multikey];

fn oid(b: u8) -> ObjectId {
    ObjectId::from_bytes([b; 12])
}

/// `r` holds ObjectIds as scalars and in an array; one document lacks it.
fn object_id_docs() -> Vec<Document> {
    vec![
        doc! { "_id": "1", "r": oid(1) },
        doc! { "_id": "2", "r": oid(2) },
        doc! { "_id": "3", "r": [oid(1), oid(2)] },
        doc! { "_id": "4", "r": [oid(3)] },
        doc! { "_id": "5" },
    ]
}

fn open_r(docs: Vec<Document>, index: RIndex) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let coll = db.collection("t");
    let idx = coll.indexes();
    match index {
        RIndex::None => {}
        RIndex::Field => idx
            .create("r", IndexOptions::default())
            .execute(&txn)
            .unwrap(),
        RIndex::Multikey => idx
            .create("r.[]", IndexOptions::default())
            .execute(&txn)
            .unwrap(),
    }
    coll.insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

/// The sorted `_id`s `find(filter)` returns.
fn find_ids(db: &Database<MemoryStore>, filter: Document) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    let mut found: Vec<String> = db
        .collection("t")
        .find(filter)
        .iter_raw(&txn)
        .unwrap()
        .map(|d| d.unwrap().get_str("_id").unwrap().to_owned())
        .collect();
    found.sort();
    found
}

/// `find` builds the same equality, so ObjectId filters match by value: the
/// implicit equality, the explicit multikey form, `$in`, and the negations
/// `$ne` / `$nin` (which used to match every document). With and without an
/// index on the field, and with a multikey index.
#[test]
fn find_compares_object_ids_by_value() {
    for index in R_INDEXES {
        let db = open_r(object_id_docs(), index);
        for (filter, want) in [
            (doc! { "r": oid(1) }, vec!["1", "3"]),
            (doc! { "r": oid(3) }, vec!["4"]),
            (doc! { "r": oid(9) }, vec![]),
            (doc! { "r.[]": oid(1) }, vec!["3"]),
            (doc! { "r.[]": oid(3) }, vec!["4"]),
            (
                doc! { "r": { "$in": [oid(2), oid(3)] } },
                vec!["2", "3", "4"],
            ),
            (doc! { "r": { "$ne": oid(1) } }, vec!["2", "4", "5"]),
            (doc! { "r": { "$nin": [oid(1), oid(3)] } }, vec!["2", "5"]),
        ] {
            assert_eq!(find_ids(&db, filter.clone()), want, "{filter} ({index:?})");
        }
    }
}

/// Update and delete filters use the same equality, so they reach the
/// documents an ObjectId filter names.
#[test]
fn update_and_delete_filters_match_object_ids() {
    for index in R_INDEXES {
        let db = open_r(object_id_docs(), index);
        let txn = db.begin(false).unwrap();
        db.collection("t")
            .find(doc! { "r": oid(1) })
            .update(doc! { "$set": { "hit": true } })
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
        assert_eq!(find_ids(&db, doc! { "hit": true }), ["1", "3"], "{index:?}");

        let txn = db.begin(false).unwrap();
        db.collection("t")
            .find(doc! { "r": { "$ne": oid(1) } })
            .delete()
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
        assert_eq!(find_ids(&db, doc! {}), ["1", "3"], "{index:?}");
    }
}

/// Binary, timestamp and regex values inside an array compare by value too.
/// (A top-level or nested field of these types still reads as missing to the
/// evaluator, because slate-rawbson's field lookup doesn't convert them, so
/// only array elements are covered here. A bare regex value in a filter is a
/// pattern match (issue #94), so the by-value equality is `$eq`.)
#[test]
fn find_compares_binary_timestamp_and_regex_by_value_in_arrays() {
    let bin = |b: u8| {
        Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: vec![b],
        })
    };
    let ts = |t: u32| {
        Bson::Timestamp(bson::Timestamp {
            time: t,
            increment: 1,
        })
    };
    let re = |p: &str| {
        Bson::RegularExpression(bson::Regex {
            pattern: bson::raw::CString::try_from(p).unwrap(),
            options: bson::raw::CString::try_from("").unwrap(),
        })
    };
    for index in R_INDEXES {
        let db = open_r(
            vec![
                doc! { "_id": "1", "r": [bin(1)] },
                doc! { "_id": "2", "r": [bin(2)] },
                doc! { "_id": "3", "r": [ts(1)] },
                doc! { "_id": "4", "r": [ts(2)] },
                doc! { "_id": "5", "r": [re("a")] },
                doc! { "_id": "6", "r": [re("b")] },
                doc! { "_id": "7", "r": [bin(1), ts(2)] },
            ],
            index,
        );
        for (value, want) in [
            (bin(1), vec!["1", "7"]),
            (ts(2), vec!["4", "7"]),
            (re("a"), vec!["5"]),
        ] {
            assert_eq!(
                find_ids(&db, doc! { "r": { "$eq": value.clone() } }),
                want,
                "{value} ({index:?})"
            );
            let mut ne = find_ids(&db, doc! { "r": { "$ne": value.clone() } });
            ne.sort_by_key(|s| s.parse::<u32>().unwrap());
            let expected: Vec<&str> = ["1", "2", "3", "4", "5", "6", "7"]
                .into_iter()
                .filter(|i| !want.contains(i))
                .collect();
            assert_eq!(ne, expected, "$ne {value} ({index:?})");
        }
    }
}
