//! `DISTINCT` and `find().distinct()` compare values the way `GROUP BY` does
//! (#117).
//!
//! Before the fix, `DISTINCT` kept a bare 64-bit hash per value, and the hash
//! had no case for Decimal128 (or binary, timestamp, …), so every decimal
//! merged into one value. The hash also included the BSON type and a double's
//! bits, so `1` and `1.0`, `[1]` and `[1.0]`, `{x: 1}` and `{x: 1.0}`, and
//! `0.0` and `-0.0` stayed apart — while `GROUP BY` (#110) merged them.

use bson::{Bson, Decimal128, Document, doc, rawdoc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder};
use slate_store::MemoryStore;

fn dec(s: &str) -> Bson {
    Bson::Decimal128(s.parse::<Decimal128>().unwrap())
}

/// Open a collection `t` holding `docs`, with an index on `field` when
/// `indexed` (it changes the scan feeding DISTINCT, not the result).
fn open(docs: Vec<Document>, field: &str, indexed: bool) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let coll = db.collection("t");
    if indexed {
        coll.indexes()
            .create(field, IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    coll.insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

fn sql(db: &Database<MemoryStore>, q: &str) -> Vec<Bson> {
    let txn = db.begin(true).unwrap();
    db.collection("t")
        .query(q)
        .iter::<Bson>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

fn find_distinct(db: &Database<MemoryStore>, field: &str) -> Vec<Bson> {
    let txn = db.begin(true).unwrap();
    db.collection("t")
        .find(rawdoc! {})
        .distinct(field)
        .iter_raw(&txn)
        .unwrap()
        .map(|r| Bson::try_from(r.unwrap()).unwrap())
        .collect()
}

/// Values as sorted relaxed-extjson strings, whole floats shown as integers
/// (a merged value keeps whichever representation it met first).
fn shown(values: Vec<Bson>) -> Vec<String> {
    let mut out: Vec<String> = values
        .into_iter()
        .map(|v| v.into_relaxed_extjson().to_string().replace(".0", ""))
        .collect();
    out.sort();
    out
}

fn with_ids(field: &str, values: Vec<Bson>) -> Vec<Document> {
    values
        .into_iter()
        .enumerate()
        .map(|(i, v)| {
            let mut d = doc! { "_id": i.to_string() };
            d.insert(field, v);
            d
        })
        .collect()
}

/// The issue's first table: three Decimal128 values stay three.
#[test]
fn distinct_keeps_decimals_apart() {
    let docs = with_ids("d", vec![dec("1.5"), dec("2.5"), dec("3.5"), dec("2.5")]);
    for indexed in [false, true] {
        let db = open(docs.clone(), "d", indexed);
        let want = [dec("1.5"), dec("2.5"), dec("3.5")];
        for got in [
            sql(&db, "SELECT DISTINCT VALUE c.d FROM c"),
            find_distinct(&db, "d"),
        ] {
            assert_eq!(got.len(), 3, "indexed={indexed}: {got:?}");
            for w in &want {
                assert!(got.contains(w), "indexed={indexed}: {got:?}");
            }
        }
        let rows = sql(&db, "SELECT DISTINCT c.d FROM c");
        assert_eq!(rows.len(), 3, "indexed={indexed}: {rows:?}");
    }
}

/// The issue's second table: equal values in different representations are
/// one value, through SQL `DISTINCT VALUE`, `DISTINCT` and `find().distinct()`.
#[test]
fn distinct_merges_equal_values() {
    let cases: Vec<(Vec<Bson>, Vec<&str>)> = vec![
        (vec![Bson::Int32(1), Bson::Double(1.0)], vec!["1"]),
        (
            vec![Bson::Int32(1), Bson::Int64(1), dec("1"), Bson::Double(1.0)],
            vec!["1"],
        ),
        (
            vec![
                Bson::Array(vec![Bson::Int32(1)]),
                Bson::Array(vec![Bson::Double(1.0)]),
            ],
            vec!["[1]"],
        ),
        (
            vec![
                Bson::Document(doc! { "x": 1 }),
                Bson::Document(doc! { "x": 1.0 }),
            ],
            vec!["{\"x\":1}"],
        ),
        (
            vec![
                Bson::Document(doc! { "a": 1, "b": 2 }),
                Bson::Document(doc! { "b": 2, "a": 1 }),
            ],
            vec!["{\"a\":1,\"b\":2}"],
        ),
        (vec![Bson::Double(0.0), Bson::Double(-0.0)], vec!["0"]),
        (
            vec![Bson::Double(f64::NAN), dec("NaN"), Bson::Double(f64::NAN)],
            vec!["{\"$numberDouble\":\"NaN\"}"],
        ),
    ];
    for (values, want) in cases {
        let docs = with_ids("n", values.clone());
        for indexed in [false, true] {
            let db = open(docs.clone(), "n", indexed);
            let ctx = format!("{values:?} indexed={indexed}");
            let distinct_value = shown(sql(&db, "SELECT DISTINCT VALUE c.n FROM c"));
            // `0` shows as "0" or "-0" depending on which one is kept first.
            let norm = |v: Vec<String>| -> Vec<String> {
                v.into_iter().map(|s| s.replace("-0", "0")).collect()
            };
            assert_eq!(norm(distinct_value), want, "DISTINCT VALUE {ctx}");
            assert_eq!(
                sql(&db, "SELECT DISTINCT c.n FROM c").len(),
                want.len(),
                "DISTINCT {ctx}"
            );
            // `find().distinct()` flattens arrays; for scalars and documents it
            // returns the same values.
            if !matches!(values[0], Bson::Array(_)) {
                assert_eq!(norm(shown(find_distinct(&db, "n"))), want, "find {ctx}");
            }
        }
    }
}

/// Multikey `find().distinct()` on an array field (the `flatten` path): the
/// elements of different arrays merge by value, and decimals stay apart.
#[test]
fn find_distinct_on_array_field_merges_elements_by_value() {
    let docs = with_ids(
        "a",
        vec![
            Bson::Array(vec![Bson::Int32(1), dec("1.5")]),
            Bson::Array(vec![Bson::Double(1.0), dec("2.5"), Bson::Int64(1)]),
            Bson::Array(vec![dec("3.5"), Bson::Double(1.5), Bson::Double(-0.0)]),
            Bson::Array(vec![Bson::Int32(0), Bson::Array(vec![Bson::Int32(1)])]),
            Bson::Array(vec![Bson::Array(vec![Bson::Double(1.0)])]),
        ],
    );
    for indexed in [false, true] {
        let db = open(docs.clone(), "a", indexed);
        let got = find_distinct(&db, "a");
        assert_eq!(
            shown(got.clone()),
            [
                "-0",
                "1",
                "[1]",
                "{\"$numberDecimal\":\"1.5\"}",
                "{\"$numberDecimal\":\"2.5\"}",
                "{\"$numberDecimal\":\"3.5\"}",
            ],
            "indexed={indexed}: {got:?}"
        );
        assert!(got.contains(&dec("1.5")), "keeps the first 1.5: {got:?}");
        // SQL DISTINCT keeps whole arrays (no flatten): all five differ.
        assert_eq!(
            sql(&db, "SELECT DISTINCT VALUE c.a FROM c").len(),
            5,
            "indexed={indexed}"
        );
    }
}

/// `DISTINCT` and `GROUP BY` agree on the same mixed data, like #110's
/// `GROUP BY` parity cases.
#[test]
fn distinct_agrees_with_group_by() {
    let values = vec![
        Bson::Int32(1),
        Bson::Double(1.0),
        dec("1"),
        Bson::Int64(2),
        dec("2.5"),
        dec("3.5"),
        Bson::Double(2.5),
        Bson::Double(0.0),
        Bson::Double(-0.0),
        Bson::Double(f64::NAN),
        dec("NaN"),
        Bson::String("1".into()),
        Bson::Null,
        Bson::Boolean(true),
        Bson::Array(vec![Bson::Int32(1)]),
        Bson::Array(vec![Bson::Double(1.0)]),
        Bson::Array(vec![Bson::Int32(2), Bson::Int32(1)]),
        Bson::Array(vec![Bson::Int32(1), Bson::Int32(2)]),
        Bson::Array(vec![]),
        Bson::Document(doc! { "x": 1 }),
        Bson::Document(doc! { "x": 1.0 }),
        Bson::Document(doc! { "a": 1, "b": [2] }),
        Bson::Document(doc! { "b": [2.0], "a": 1_i64 }),
        Bson::Document(doc! {}),
        Bson::ObjectId(bson::oid::ObjectId::from_bytes([1; 12])),
        Bson::ObjectId(bson::oid::ObjectId::from_bytes([2; 12])),
        Bson::ObjectId(bson::oid::ObjectId::from_bytes([1; 12])),
    ];
    let docs = with_ids("v", values);
    for indexed in [false, true] {
        let db = open(docs.clone(), "v", indexed);
        let distinct = sql(&db, "SELECT DISTINCT VALUE c.v FROM c");
        let groups = sql(&db, "SELECT VALUE c.v FROM c GROUP BY c.v");
        assert_eq!(distinct.len(), 18, "indexed={indexed}: {distinct:?}");
        assert_eq!(shown(distinct), shown(groups), "indexed={indexed}");
    }
}

/// Binary, Timestamp, regex and the other rare types read as values (#116), so
/// DISTINCT sees them: equal ones merge, different ones stay apart, and GROUP BY
/// agrees. The old hash had no case for most of them and merged them all.
#[test]
fn distinct_compares_rare_bson_types_by_value() {
    let bin = |sub: u8, b: u8| {
        Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::from(sub),
            bytes: vec![b],
        })
    };
    let ts = |time: u32, increment: u32| Bson::Timestamp(bson::Timestamp { time, increment });
    let re = |p: &str| {
        Bson::RegularExpression(bson::Regex {
            pattern: bson::raw::CString::try_from(p).unwrap(),
            options: bson::raw::CString::try_from("i").unwrap(),
        })
    };
    let values = vec![
        bin(0, 1),
        bin(0, 2),
        bin(0, 1),
        bin(4, 1),
        ts(1, 2),
        ts(2, 1),
        ts(1, 2),
        re("a"),
        re("b"),
        re("a"),
        Bson::JavaScriptCode("f()".into()),
        Bson::JavaScriptCode("f()".into()),
        Bson::Symbol("s".into()),
        Bson::MinKey,
        Bson::MaxKey,
        Bson::MaxKey,
    ];
    // Distinct: bin ×3, ts ×2, re ×2, code, symbol, MinKey, MaxKey.
    let want = 11;
    let docs = with_ids("v", values);
    for indexed in [false, true] {
        let db = open(docs.clone(), "v", indexed);
        let distinct = sql(&db, "SELECT DISTINCT VALUE c.v FROM c");
        assert_eq!(distinct.len(), want, "indexed={indexed}: {distinct:?}");
        for v in [
            bin(0, 1),
            bin(0, 2),
            bin(4, 1),
            ts(1, 2),
            ts(2, 1),
            re("a"),
            re("b"),
        ] {
            assert!(
                distinct.contains(&v),
                "indexed={indexed}: {v:?} in {distinct:?}"
            );
        }
        assert_eq!(
            find_distinct(&db, "v").len(),
            want,
            "find indexed={indexed}"
        );
        let groups = sql(&db, "SELECT VALUE c.v FROM c GROUP BY c.v");
        assert_eq!(shown(distinct), shown(groups), "indexed={indexed}");
    }
}
