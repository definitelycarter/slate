//! NaN in ORDER BY, GROUP BY and MIN/MAX (#67), through both query surfaces.
//!
//! Ordering follows MongoDB: NaN equals NaN and sorts below every other
//! number, `-Infinity` included, and above null. So NaN is its own GROUP BY
//! group, `MIN` returns NaN, and `MAX` skips it unless every value is NaN.
//! Before the fix NaN compared equal to every number, so results depended on
//! the order documents were read in; each case here runs over several
//! insertion orders, with and without a single-field index on `v`.
//!
//! `WHERE` is deliberately *not* changed: a NaN operand stays incomparable
//! (`NaN = NaN` is false). The last section pins that behaviour as it was
//! before the fix, for `find()` and SQL alike.

use bson::{Bson, Document, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, SortDirection};
use slate_store::MemoryStore;

// ── Helpers ─────────────────────────────────────────────────────

fn open(index: bool, docs: Vec<Document>) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    if index {
        db.collection("t")
            .indexes()
            .create("v", IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    db.collection("t").insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

/// A value as a string that is the same for numerically equal values
/// (`1 == 1.0`, `-0.0 == 0`, every NaN alike), so a sorted sequence of these
/// is fixed even though tied rows may come back in either order.
fn show(v: Option<&Bson>) -> String {
    let num = |f: f64| {
        if f.is_nan() {
            "NaN".to_string()
        } else if f == 0.0 {
            "0".to_string()
        } else {
            format!("{f}")
        }
    };
    match v {
        None => "missing".into(),
        Some(Bson::Null) => "null".into(),
        Some(Bson::Int32(n)) => num(*n as f64),
        Some(Bson::Int64(n)) => num(*n as f64),
        Some(Bson::Double(f)) => num(*f),
        Some(other) => format!("{other:?}"),
    }
}

fn sql_docs(db: &Database<MemoryStore>, sql: &str) -> Vec<Document> {
    let txn = db.begin(true).unwrap();
    db.collection("t")
        .query(sql)
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

fn sql_one(db: &Database<MemoryStore>, sql: &str) -> String {
    let txn = db.begin(true).unwrap();
    let out: Vec<Bson> = db
        .collection("t")
        .query(sql)
        .iter::<Bson>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(out.len(), 1, "{sql}: {out:?}");
    show(out.first())
}

/// `v` in `ORDER BY c.v` order, through SQL.
fn sql_sorted(db: &Database<MemoryStore>, dir: &str) -> Vec<String> {
    sql_docs(db, &format!("SELECT c._id, c.v FROM c ORDER BY c.v {dir}"))
        .iter()
        .map(|d| show(d.get("v")))
        .collect()
}

/// `v` in `find({}).sort({v: dir})` order.
fn find_sorted(db: &Database<MemoryStore>, dir: SortDirection) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    db.collection("t")
        .find(doc! {})
        .sort("v", dir)
        .iter_raw(&txn)
        .unwrap()
        .map(|r| show(Document::try_from(r.unwrap().as_ref()).unwrap().get("v")))
        .collect()
}

/// `GROUP BY c.v` as sorted `value:count` strings.
fn groups(db: &Database<MemoryStore>) -> Vec<String> {
    let mut out: Vec<String> = sql_docs(db, "SELECT c.v AS v, COUNT(1) AS n FROM c GROUP BY c.v")
        .iter()
        .map(|d| format!("{}:{}", show(d.get("v")), d.get_i64("n").unwrap()))
        .collect();
    out.sort();
    out
}

fn strs(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

/// Every rotation of `items` plus its reverse: enough insertion orders to put
/// NaN first, last and in the middle.
fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    let mut out = Vec::new();
    for i in 0..items.len() {
        let mut r = items.to_vec();
        r.rotate_left(i);
        out.push(r);
    }
    let mut rev = items.to_vec();
    rev.reverse();
    out.push(rev);
    out
}

// ── The issue's table ───────────────────────────────────────────

/// `{v: 5}`, `{v: NaN}`, `{v: 1}` in the three insertion orders from #67.
#[test]
fn issue_67_table_is_independent_of_insertion_order() {
    let five = doc! { "_id": 1, "v": 5.0 };
    let nan = doc! { "_id": 2, "v": f64::NAN };
    let one = doc! { "_id": 3, "v": 1.0 };
    let inputs = [
        vec![five.clone(), nan.clone(), one.clone()],
        vec![one.clone(), five.clone(), nan.clone()],
        vec![nan, five, one],
    ];
    for docs in inputs {
        for index in [false, true] {
            let db = open(index, docs.clone());
            let ctx = format!("index={index} docs={docs:?}");
            let asc = strs(&["NaN", "1", "5"]);
            let desc = strs(&["5", "1", "NaN"]);
            assert_eq!(sql_sorted(&db, "ASC"), asc, "{ctx}");
            assert_eq!(sql_sorted(&db, "DESC"), desc, "{ctx}");
            assert_eq!(find_sorted(&db, SortDirection::Asc), asc, "{ctx}");
            assert_eq!(find_sorted(&db, SortDirection::Desc), desc, "{ctx}");
            assert_eq!(groups(&db), strs(&["1:1", "5:1", "NaN:1"]), "{ctx}");
            assert_eq!(sql_one(&db, "SELECT VALUE MIN(c.v) FROM c"), "NaN", "{ctx}");
            assert_eq!(sql_one(&db, "SELECT VALUE MAX(c.v) FROM c"), "5", "{ctx}");
        }
    }
}

// ── NaN beside infinities, null, missing and mixed widths ───────

fn mixed_docs() -> Vec<Document> {
    vec![
        doc! { "_id": "nan", "v": f64::NAN },
        doc! { "_id": "neg_nan", "v": -f64::NAN },
        doc! { "_id": "ninf", "v": f64::NEG_INFINITY },
        doc! { "_id": "inf", "v": f64::INFINITY },
        doc! { "_id": "null", "v": Bson::Null },
        doc! { "_id": "missing" },
        doc! { "_id": "i32_0", "v": 0_i32 },
        doc! { "_id": "neg_zero", "v": -0.0 },
        doc! { "_id": "i64_0", "v": 0_i64 },
        doc! { "_id": "i32_1", "v": 1_i32 },
        doc! { "_id": "i64_1", "v": 1_i64 },
        doc! { "_id": "f64_1", "v": 1.0 },
        doc! { "_id": "f64_1_5", "v": 1.5 },
        doc! { "_id": "i64_2", "v": 2_i64 },
        doc! { "_id": "f64_neg", "v": -2.5 },
    ]
}

const MIXED_ASC: [&str; 15] = [
    "missing", "null", "NaN", "NaN", "-inf", "-2.5", "0", "0", "0", "1", "1", "1", "1.5", "2",
    "inf",
];

#[test]
fn nan_sorts_below_negative_infinity_and_above_null() {
    let mut desc = strs(&MIXED_ASC);
    desc.reverse();
    for docs in orders(&mixed_docs()) {
        for index in [false, true] {
            let db = open(index, docs.clone());
            let ctx = format!("index={index} first={:?}", docs[0].get("_id"));
            assert_eq!(sql_sorted(&db, "ASC"), strs(&MIXED_ASC), "{ctx}");
            assert_eq!(sql_sorted(&db, "DESC"), desc, "{ctx}");
            assert_eq!(
                find_sorted(&db, SortDirection::Asc),
                strs(&MIXED_ASC),
                "{ctx}"
            );
            assert_eq!(find_sorted(&db, SortDirection::Desc), desc, "{ctx}");
        }
    }
}

#[test]
fn nan_is_its_own_group() {
    let want = strs(&[
        "-2.5:1",
        "-inf:1",
        "0:3",
        "1.5:1",
        "1:3",
        "2:1",
        "NaN:2",
        "inf:1",
        "missing:1",
        "null:1",
    ]);
    for docs in orders(&mixed_docs()) {
        for index in [false, true] {
            let db = open(index, docs.clone());
            assert_eq!(
                groups(&db),
                want,
                "index={index} first={:?}",
                docs[0].get("_id")
            );
        }
    }
}

#[test]
fn min_is_nan_and_max_skips_it() {
    let min = "SELECT VALUE MIN(c.v) FROM c WHERE IS_NUMBER(c.v)";
    let max = "SELECT VALUE MAX(c.v) FROM c WHERE IS_NUMBER(c.v)";
    let cases: [(Vec<Bson>, &str, &str); 4] = [
        (
            vec![Bson::Int32(3), Bson::Double(f64::NAN), Bson::Int64(7)],
            "NaN",
            "7",
        ),
        (
            vec![
                Bson::Double(f64::INFINITY),
                Bson::Double(f64::NAN),
                Bson::Double(f64::NEG_INFINITY),
            ],
            "NaN",
            "inf",
        ),
        (
            vec![Bson::Double(f64::NAN), Bson::Double(f64::NEG_INFINITY)],
            "NaN",
            "-inf",
        ),
        (
            vec![Bson::Double(f64::NAN), Bson::Double(-f64::NAN)],
            "NaN",
            "NaN",
        ),
    ];
    for (vals, want_min, want_max) in cases {
        let docs: Vec<Document> = vals
            .iter()
            .enumerate()
            .map(|(i, v)| doc! { "_id": i as i32, "v": v.clone() })
            .collect();
        for docs in orders(&docs) {
            for index in [false, true] {
                let db = open(index, docs.clone());
                let ctx = format!("index={index} docs={docs:?}");
                assert_eq!(sql_one(&db, min), want_min, "{ctx}");
                assert_eq!(sql_one(&db, max), want_max, "{ctx}");
            }
        }
    }
}

/// A grouped MIN/MAX: NaN must neither merge groups nor win MAX.
#[test]
fn grouped_min_max_with_nan() {
    let docs = vec![
        doc! { "_id": 1, "g": "a", "v": f64::NAN },
        doc! { "_id": 2, "g": "a", "v": 4 },
        doc! { "_id": 3, "g": "b", "v": 9_i64 },
        doc! { "_id": 4, "g": "b", "v": -1.5 },
    ];
    for docs in orders(&docs) {
        for index in [false, true] {
            let db = open(index, docs.clone());
            let mut got: Vec<String> = sql_docs(
                &db,
                "SELECT c.g AS g, MIN(c.v) AS lo, MAX(c.v) AS hi FROM c GROUP BY c.g",
            )
            .iter()
            .map(|d| {
                format!(
                    "{}:{}..{}",
                    d.get_str("g").unwrap(),
                    show(d.get("lo")),
                    show(d.get("hi"))
                )
            })
            .collect();
            got.sort();
            assert_eq!(got, strs(&["a:NaN..4", "b:-1.5..9"]), "index={index}");
        }
    }
}

/// `distinct(...).sort(...)` runs the same Sort node: NaN first ascending.
#[test]
fn sorted_distinct_puts_nan_first() {
    let docs = vec![
        doc! { "_id": 1, "v": 5 },
        doc! { "_id": 2, "v": f64::NAN },
        doc! { "_id": 3, "v": 1.5 },
        doc! { "_id": 4, "v": f64::NEG_INFINITY },
    ];
    for docs in orders(&docs) {
        for index in [false, true] {
            let db = open(index, docs.clone());
            let txn = db.begin(true).unwrap();
            for (dir, want) in [
                (SortDirection::Asc, ["NaN", "-inf", "1.5", "5"]),
                (SortDirection::Desc, ["5", "1.5", "-inf", "NaN"]),
            ] {
                let got: Vec<String> = db
                    .collection("t")
                    .find(doc! {})
                    .distinct("v")
                    .sort(dir)
                    .iter_raw(&txn)
                    .unwrap()
                    .map(|r| show(Some(&Bson::try_from(r.unwrap()).unwrap())))
                    .collect();
                assert_eq!(got, strs(&want), "index={index} {dir:?}");
            }
        }
    }
}

// ── WHERE with NaN: unchanged by #67 ────────────────────────────

fn where_docs() -> Vec<Document> {
    vec![
        doc! { "_id": "nan", "v": f64::NAN },
        doc! { "_id": "one", "v": 1 },
        doc! { "_id": "ninf", "v": f64::NEG_INFINITY },
        doc! { "_id": "null", "v": Bson::Null },
        doc! { "_id": "missing" },
    ]
}

/// The `_id`s a filter selects (sorted), or the error text.
fn find_ids(db: &Database<MemoryStore>, filter: &Document) -> Result<Vec<String>, String> {
    let txn = db.begin(true).unwrap();
    let rows = db
        .collection("t")
        .find(filter)
        .iter_raw(&txn)
        .map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for row in rows {
        let row = row.map_err(|e| e.to_string())?;
        out.push(row.get_str("_id").unwrap().to_string());
    }
    out.sort();
    Ok(out)
}

fn sql_ids(db: &Database<MemoryStore>, pred: &str) -> Result<Vec<String>, String> {
    let txn = db.begin(true).unwrap();
    let rows = db
        .collection("t")
        .query(&format!("SELECT VALUE c._id FROM c WHERE {pred}"))
        .iter::<String>(&txn)
        .map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for id in rows {
        out.push(id.map_err(|e| e.to_string())?);
    }
    out.sort();
    Ok(out)
}

type Want = Result<&'static [&'static str], ()>;

const ALL: &[&str] = &["missing", "nan", "ninf", "null", "one"];
const DEFINED: &[&str] = &["nan", "ninf", "null", "one"];
const NONE: &[&str] = &[];
/// A NaN range bound on an indexed field is rejected at plan time, while the
/// same query unindexed returns no rows. That predates #67 and is pinned here
/// only so the ordering change provably leaves it alone.
const NAN_BOUND_ERR: &str = "cannot scan index `v` for a NaN bound";

fn check(got: Result<Vec<String>, String>, want: Want, ctx: &str) {
    match want {
        Ok(ids) => assert_eq!(got, Ok(strs(ids)), "{ctx}"),
        Err(()) => match got {
            Err(e) => assert!(e.contains(NAN_BOUND_ERR), "{ctx}: {e}"),
            Ok(rows) => panic!("{ctx}: expected the NaN-bound error, got {rows:?}"),
        },
    }
}

#[test]
fn where_with_nan_is_unchanged_find() {
    let nan = f64::NAN;
    // (filter, unindexed, indexed)
    let cases: Vec<(Document, Want, Want)> = vec![
        (doc! { "v": nan }, Ok(NONE), Ok(NONE)),
        (doc! { "v": { "$eq": nan } }, Ok(NONE), Ok(NONE)),
        (doc! { "v": { "$ne": nan } }, Ok(ALL), Ok(ALL)),
        (doc! { "v": { "$lt": nan } }, Ok(NONE), Err(())),
        (doc! { "v": { "$lte": nan } }, Ok(NONE), Err(())),
        (doc! { "v": { "$gt": nan } }, Ok(NONE), Err(())),
        (doc! { "v": { "$gte": nan } }, Ok(NONE), Err(())),
        (doc! { "v": { "$in": [nan] } }, Ok(NONE), Ok(NONE)),
        (doc! { "v": { "$nin": [nan] } }, Ok(ALL), Ok(ALL)),
        (doc! { "v": { "$gt": 0 } }, Ok(&["one"]), Ok(&["one"])),
        (
            doc! { "v": { "$lt": 2 } },
            Ok(&["ninf", "one"]),
            Ok(&["ninf", "one"]),
        ),
        (
            doc! { "v": { "$gte": f64::NEG_INFINITY } },
            Ok(&["ninf", "one"]),
            Ok(&["ninf", "one"]),
        ),
        (
            doc! { "v": { "$ne": 1 } },
            Ok(&["missing", "nan", "ninf", "null"]),
            Ok(&["missing", "nan", "ninf", "null"]),
        ),
    ];
    for (filter, unindexed, indexed) in cases {
        for (index, want) in [(false, unindexed), (true, indexed)] {
            let db = open(index, where_docs());
            check(
                find_ids(&db, &filter),
                want,
                &format!("index={index} {filter:?}"),
            );
        }
    }
}

#[test]
fn where_with_nan_is_unchanged_sql() {
    // (predicate, unindexed, indexed)
    let cases: Vec<(&str, Want, Want)> = vec![
        ("c.v = NaN", Ok(NONE), Err(())),
        ("c.v != NaN", Ok(DEFINED), Ok(DEFINED)),
        ("c.v <> NaN", Ok(DEFINED), Ok(DEFINED)),
        ("c.v < NaN", Ok(NONE), Err(())),
        ("c.v <= NaN", Ok(NONE), Err(())),
        ("c.v > NaN", Ok(NONE), Err(())),
        ("c.v >= NaN", Ok(NONE), Err(())),
        ("c.v IN (NaN)", Ok(NONE), Err(())),
        ("NOT (c.v = NaN)", Ok(DEFINED), Ok(DEFINED)),
        // NaN is not even equal to itself in WHERE.
        (
            "c.v = c.v",
            Ok(&["ninf", "null", "one"]),
            Ok(&["ninf", "null", "one"]),
        ),
        ("c.v > 0", Ok(&["one"]), Ok(&["one"])),
        ("c.v < 2", Ok(&["ninf", "one"]), Ok(&["ninf", "one"])),
        (
            "c.v >= -Infinity",
            Ok(&["ninf", "one"]),
            Ok(&["ninf", "one"]),
        ),
        ("c.v <= -Infinity", Ok(&["ninf"]), Ok(&["ninf"])),
        (
            "c.v BETWEEN -Infinity AND 2",
            Ok(&["ninf", "one"]),
            Ok(&["ninf", "one"]),
        ),
        (
            "c.v != 1",
            Ok(&["nan", "ninf", "null"]),
            Ok(&["nan", "ninf", "null"]),
        ),
    ];
    for (pred, unindexed, indexed) in cases {
        for (index, want) in [(false, unindexed), (true, indexed)] {
            let db = open(index, where_docs());
            check(sql_ids(&db, pred), want, &format!("index={index} {pred}"));
        }
    }
}
