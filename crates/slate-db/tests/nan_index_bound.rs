//! A NaN comparison bound gives the same rows with or without an index (#69).
//!
//! `WHERE` treats NaN as incomparable, so every comparison against it is
//! false and a full scan returns no rows. An index must never change a query's
//! result: an index scan bounded by NaN is empty too, where it used to fail
//! with "cannot scan index `v` for a NaN bound".
//!
//! Every comparison operator runs through SQL and Mongo `find`, over a full
//! scan, a single-field index, two single-field indexes (an index
//! intersection), and compound indexes with `v` leading and trailing. Each
//! query also filters `w = 1`, which every document passes, so the compound
//! indexes can serve it. The plan checks prove the index path really ran.
//!
//! Whether Mongo `find` should *match* a NaN document (`{v: NaN}`, `$lte`,
//! `$gte`), as MongoDB does, is a separate question (#55); this file pins only
//! that an index does not change the answer.

use bson::{Bson, Document, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder};
use slate_store::MemoryStore;

/// How the collection is indexed.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Setup {
    /// No index: every query is a full scan.
    NoIndex,
    /// A single-field index on `v`.
    V,
    /// Single-field indexes on `v` and on `w`.
    VAndW,
    /// A compound `[v, w]` index: `v` leads.
    VW,
    /// A compound `[w, v]` index: `v` follows an equality on `w`.
    WV,
}

const SETUPS: [Setup; 5] = [Setup::NoIndex, Setup::V, Setup::VAndW, Setup::VW, Setup::WV];

fn open(setup: Setup) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let coll = db.collection("t");
    let idx = coll.indexes();
    let opts = IndexOptions::default;
    match setup {
        Setup::NoIndex => {}
        Setup::V => idx.create("v", opts()).execute(&txn).unwrap(),
        Setup::VAndW => {
            idx.create("v", opts()).execute(&txn).unwrap();
            idx.create("w", opts()).execute(&txn).unwrap();
        }
        Setup::VW => idx.create(["v", "w"], opts()).execute(&txn).unwrap(),
        Setup::WV => idx.create(["w", "v"], opts()).execute(&txn).unwrap(),
    }
    let docs = vec![
        doc! { "_id": "nan", "v": f64::NAN, "w": 1 },
        doc! { "_id": "one", "v": 1, "w": 1 },
        doc! { "_id": "ninf", "v": f64::NEG_INFINITY, "w": 1 },
        doc! { "_id": "null", "v": Bson::Null, "w": 1 },
        doc! { "_id": "missing", "w": 1 },
    ];
    coll.insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

/// Whether `plan` seeks an index with a NaN bound: a NaN outside a residual
/// `Filter` line can only be an index scan's (or intersection part's) bound.
fn nan_reaches_index(plan: &str) -> bool {
    plan.lines()
        .any(|l| l.contains("NaN") && !l.trim_start().starts_with("Filter"))
}

/// The indexed setups.
const INDEXED: &[Setup] = &[Setup::V, Setup::VAndW, Setup::VW, Setup::WV];
/// The setups with a single-field index on `v`, the only kind that serves an
/// `IN` list (an `OR` of equalities).
const V_SINGLE: &[Setup] = &[Setup::V, Setup::VAndW];
/// No setup.
const NOWHERE: &[Setup] = &[];

/// The plan and the sorted `_id`s of `SELECT ... WHERE {pred}`, binding `@p`
/// to `p`.
fn sql(db: &Database<MemoryStore>, pred: &str, p: Bson) -> (String, Result<Vec<String>, String>) {
    let txn = db.begin(true).unwrap();
    let coll = db.collection("t");
    let text = format!("SELECT VALUE c._id FROM c WHERE {pred}");
    let q = coll.query(&text).params(doc! { "p": p });
    let plan = q.explain(&txn).unwrap();
    let ids = q
        .iter::<String>(&txn)
        .map_err(|e| e.to_string())
        .and_then(|rows| {
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())
        })
        .map(sorted);
    (plan, ids)
}

/// The plan and the sorted `_id`s `find(filter)` selects.
fn find(db: &Database<MemoryStore>, filter: Document) -> (String, Result<Vec<String>, String>) {
    let txn = db.begin(true).unwrap();
    let coll = db.collection("t");
    let q = coll.find(filter);
    let plan = q.explain(&txn).unwrap();
    let ids = q
        .iter_raw(&txn)
        .map_err(|e| e.to_string())
        .and_then(|rows| {
            rows.map(|r| {
                r.map(|d| d.get_str("_id").unwrap().to_string())
                    .map_err(|e| e.to_string())
            })
            .collect::<Result<Vec<_>, _>>()
        });
    (plan, ids.map(sorted))
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}

fn strs(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|s| s.to_string()).collect()
}

const NONE: &[&str] = &[];
const ONE: &[&str] = &["one"];

/// Every SQL comparison against NaN — as a literal and as a bound parameter,
/// on either side of the operator, alone or beside a real bound — returns no
/// rows under every index setup. `IN` with a real value beside NaN still finds
/// that value.
#[test]
fn sql_nan_bound_returns_no_rows_with_or_without_an_index() {
    let nan = || Bson::Double(f64::NAN);
    // (predicate on `v`, expected ids, the setups whose plan seeks an index
    // with the NaN bound). `@p` is bound to NaN; the planner never seeks with
    // a parameter, so those run as a full scan (or off the `w` index) and pin
    // only the results.
    let cases: &[(&str, &[&str], &[Setup])] = &[
        ("c.v = NaN", NONE, INDEXED),
        ("c.v < NaN", NONE, INDEXED),
        ("c.v <= NaN", NONE, INDEXED),
        ("c.v > NaN", NONE, INDEXED),
        ("c.v >= NaN", NONE, INDEXED),
        ("NaN = c.v", NONE, INDEXED),
        ("NaN < c.v", NONE, INDEXED),
        ("NaN >= c.v", NONE, INDEXED),
        ("c.v IN (NaN)", NONE, INDEXED),
        ("c.v IN (NaN, 1)", ONE, V_SINGLE),
        ("c.v BETWEEN NaN AND 2", NONE, INDEXED),
        ("c.v BETWEEN 0 AND NaN", NONE, INDEXED),
        ("c.v > NaN AND c.v < 2", NONE, INDEXED),
        ("c.v > 0 AND c.v < NaN", NONE, INDEXED),
        ("c.v = @p", NONE, NOWHERE),
        ("c.v < @p", NONE, NOWHERE),
        ("c.v <= @p", NONE, NOWHERE),
        ("c.v > @p", NONE, NOWHERE),
        ("c.v >= @p", NONE, NOWHERE),
        // Sanity: real bounds still find their rows through every index.
        ("c.v = 1", ONE, NOWHERE),
        ("c.v > 0", ONE, NOWHERE),
        ("c.v < 2", &["ninf", "one"], NOWHERE),
    ];
    for setup in SETUPS {
        let db = open(setup);
        for &(pred, want, served) in cases {
            for pred in [format!("{pred} AND c.w = 1"), format!("c.w = 1 AND {pred}")] {
                let (plan, got) = sql(&db, &pred, nan());
                let ctx = format!("{setup:?}: {pred}\n{plan}");
                assert_eq!(got, Ok(strs(want)), "{ctx}");
                assert_eq!(nan_reaches_index(&plan), served.contains(&setup), "{ctx}");
            }
        }
    }
}

/// Every Mongo `find` comparison against NaN returns no rows under every index
/// setup, as it does unindexed.
#[test]
fn find_nan_bound_returns_no_rows_with_or_without_an_index() {
    let nan = f64::NAN;
    // (filter on `v`, expected ids, the setups whose plan seeks an index with
    // the NaN bound). `find`'s equality is `v = x OR ARRAY_CONTAINS(v, x)`,
    // which an index on `v` serves only once no document's `v` is confirmed to
    // be an array, so those run as a filter and pin only the results. Its
    // `w: 1` is the same idiom, so a `[w, v]` index can't lead with it. A range
    // is `v < x OR ARRAY_ANY_LT(v, x)` (#93), confirmed the same way; only a
    // single-field index can be confirmed array-free, so a `[v, w]` index
    // doesn't serve it.
    let cases: Vec<(Document, &[&str], &[Setup])> = vec![
        (doc! { "v": nan }, NONE, NOWHERE),
        (doc! { "v": { "$eq": nan } }, NONE, NOWHERE),
        (doc! { "v": { "$lt": nan } }, NONE, V_SINGLE),
        (doc! { "v": { "$lte": nan } }, NONE, V_SINGLE),
        (doc! { "v": { "$gt": nan } }, NONE, V_SINGLE),
        (doc! { "v": { "$gte": nan } }, NONE, V_SINGLE),
        (doc! { "v": { "$in": [nan] } }, NONE, NOWHERE),
        (doc! { "v": { "$in": [nan, 1] } }, ONE, NOWHERE),
        (doc! { "v": { "$gt": nan, "$lt": 2 } }, NONE, V_SINGLE),
        (doc! { "v": { "$gt": 0, "$lt": nan } }, NONE, V_SINGLE),
        // Sanity: real bounds still find their rows through every index.
        (doc! { "v": { "$gt": 0 } }, ONE, NOWHERE),
        (doc! { "v": { "$lt": 2 } }, &["ninf", "one"], NOWHERE),
    ];
    for setup in SETUPS {
        let db = open(setup);
        for (filter, want, served) in &cases {
            let mut filter = filter.clone();
            filter.insert("w", 1);
            let (plan, got) = find(&db, filter.clone());
            let ctx = format!("{setup:?}: {filter:?}\n{plan}");
            assert_eq!(got, Ok(strs(want)), "{ctx}");
            assert_eq!(nan_reaches_index(&plan), served.contains(&setup), "{ctx}");
        }
    }
}
