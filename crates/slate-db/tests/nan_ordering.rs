//! NaN in ORDER BY, GROUP BY and MIN/MAX (#67), through both query surfaces.
//!
//! Ordering follows MongoDB: NaN equals NaN and sorts below every other
//! number, `-Infinity` included, and above null. So NaN is its own GROUP BY
//! group, `MIN` over numbers returns NaN, and `MAX` skips it unless every value
//! is NaN. Before the fix NaN compared equal to every number, so results
//! depended on the order documents were read in; each case here runs over
//! several insertion orders.
//!
//! Each ordering query filters on a scalar field `g` (`WHERE c.g = 'a'`), so it
//! runs both as a full `Scan` and, with an index on `g`, through an
//! `IndexScan`; [`plan_check`] asserts which one the planner chose. A NaN can't
//! be a filter on `v` itself without excluding the NaN rows. A compound
//! `[g, v]` index runs the same checks; since #18 / PR #60 a NaN component gets
//! an (undefined) entry, so those rows no longer drop out.
//!
//! `WHERE` is deliberately *not* changed: a NaN operand stays incomparable
//! (`NaN = NaN` is false). The last section pins that behaviour as it was
//! before the fix, for `find()` and SQL alike.

use bson::{Bson, Document, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, SortDirection};
use slate_store::MemoryStore;

// ── Helpers ─────────────────────────────────────────────────────

/// How the ordering tests index the collection.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Setup {
    /// No index: every query is a `Scan`.
    NoIndex,
    /// A single-field index on the filter field `g`.
    G,
    /// A compound `[g, v]` index.
    GV,
}

const SETUPS: [Setup; 2] = [Setup::NoIndex, Setup::G];

/// The filter every ordering query applies, in SQL and in `find` form.
const WHERE_G: &str = "c.g = 'a'";
fn filter_g() -> Document {
    doc! { "g": "a" }
}

/// Seed `t` with `docs` (each given `g: "a"` unless it has a `g`), plus decoys
/// under `g: "0"` that every query's filter must exclude.
fn open(setup: Setup, docs: Vec<Document>) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let coll = db.collection("t");
    let idx = coll.indexes();
    match setup {
        Setup::NoIndex => {}
        Setup::G => idx
            .create("g", IndexOptions::default())
            .execute(&txn)
            .unwrap(),
        Setup::GV => idx
            .create(["g", "v"], IndexOptions::default())
            .execute(&txn)
            .unwrap(),
    }
    let mut docs: Vec<Document> = docs
        .into_iter()
        .map(|mut d| {
            if !d.contains_key("g") {
                d.insert("g", "a");
            }
            d
        })
        .collect();
    docs.push(doc! { "_id": "decoy_nan", "g": "0", "v": f64::NAN });
    docs.push(doc! { "_id": "decoy", "g": "0", "v": -1 });
    coll.insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

/// Which query surface a plan came from.
#[derive(Clone, Copy, PartialEq)]
enum Surface {
    Sql,
    Find,
}

/// Assert the plan reads through the index `setup` provides, or none.
///
/// One exception: a `find` against the compound `[g, v]` index may plan a
/// plain `Scan`. Mongo's implicit equality `{g: "a"}` lowers to
/// `g = "a" OR ARRAY_CONTAINS(g, "a")`, which a single-field index on `g`
/// serves but a compound index does not (not sargable there on `main`), so
/// only the SQL queries are guaranteed a `CompoundIndexScan`.
fn plan_check(setup: Setup, surface: Surface, plan: &str, ctx: &str) {
    let ok = match (setup, surface) {
        (Setup::NoIndex, _) => !plan.contains("IndexScan"),
        (Setup::G, _) => plan.contains("IndexScan") && !plan.contains("CompoundIndexScan"),
        (Setup::GV, Surface::Sql) => plan.contains("CompoundIndexScan"),
        (Setup::GV, Surface::Find) => {
            plan.contains("CompoundIndexScan") || !plan.contains("IndexScan")
        }
    };
    assert!(ok, "{ctx}: {setup:?} chose\n{plan}");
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
        Some(Bson::String(s)) => s.clone(),
        Some(other) => format!("{other:?}"),
    }
}

/// `rows` with a missing value shown as null: the two tie in a `find` sort
/// (#71), so they may come back in either order.
fn missing_as_null(rows: &[String]) -> Vec<String> {
    rows.iter().map(|r| r.replace("missing", "null")).collect()
}

/// Run `sql`, after checking its plan against `setup`.
fn sql_rows(db: &Database<MemoryStore>, setup: Setup, sql: &str) -> Vec<Bson> {
    let txn = db.begin(true).unwrap();
    let coll = db.collection("t");
    let q = coll.query(sql);
    plan_check(setup, Surface::Sql, &q.explain(&txn).unwrap(), sql);
    q.iter::<Bson>(&txn).unwrap().map(|r| r.unwrap()).collect()
}

fn sql_docs(db: &Database<MemoryStore>, setup: Setup, sql: &str) -> Vec<Document> {
    sql_rows(db, setup, sql)
        .into_iter()
        .map(|b| match b {
            Bson::Document(d) => d,
            other => panic!("{sql}: expected a document, got {other:?}"),
        })
        .collect()
}

fn sql_one(db: &Database<MemoryStore>, setup: Setup, sql: &str) -> String {
    let out = sql_rows(db, setup, sql);
    assert_eq!(out.len(), 1, "{sql}: {out:?}");
    show(out.first())
}

/// `v` in `ORDER BY c.v` order, through SQL.
fn sql_sorted(db: &Database<MemoryStore>, setup: Setup, dir: &str) -> Vec<String> {
    let sql = format!("SELECT c._id, c.v FROM c WHERE {WHERE_G} ORDER BY c.v {dir}");
    sql_docs(db, setup, &sql)
        .iter()
        .map(|d| show(d.get("v")))
        .collect()
}

/// Rows of a `find(filter)` sorted by `keys`, after checking its plan.
fn find_rows(
    db: &Database<MemoryStore>,
    setup: Setup,
    filter: Document,
    keys: &[(&str, SortDirection)],
) -> Vec<Document> {
    let txn = db.begin(true).unwrap();
    let coll = db.collection("t");
    let mut q = coll.find(filter);
    for (field, dir) in keys {
        q = q.sort(field, *dir);
    }
    plan_check(
        setup,
        Surface::Find,
        &q.explain(&txn).unwrap(),
        &format!("find {keys:?}"),
    );
    q.iter_raw(&txn)
        .unwrap()
        .map(|r| Document::try_from(r.unwrap().as_ref()).unwrap())
        .collect()
}

/// `v` in `find({g: "a"}).sort({v: dir})` order.
fn find_sorted(db: &Database<MemoryStore>, setup: Setup, dir: SortDirection) -> Vec<String> {
    find_rows(db, setup, filter_g(), &[("v", dir)])
        .iter()
        .map(|d| show(d.get("v")))
        .collect()
}

/// `GROUP BY c.v` as sorted `value:count` strings.
fn groups(db: &Database<MemoryStore>, setup: Setup) -> Vec<String> {
    let sql = format!("SELECT c.v AS v, COUNT(1) AS n FROM c WHERE {WHERE_G} GROUP BY c.v");
    let mut out: Vec<String> = sql_docs(db, setup, &sql)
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
fn check_issue_table(setup: Setup) {
    let five = doc! { "_id": 1, "v": 5.0 };
    let nan = doc! { "_id": 2, "v": f64::NAN };
    let one = doc! { "_id": 3, "v": 1.0 };
    let inputs = [
        vec![five.clone(), nan.clone(), one.clone()],
        vec![one.clone(), five.clone(), nan.clone()],
        vec![nan, five, one],
    ];
    let min = format!("SELECT VALUE MIN(c.v) FROM c WHERE {WHERE_G}");
    let max = format!("SELECT VALUE MAX(c.v) FROM c WHERE {WHERE_G}");
    for docs in inputs {
        let db = open(setup, docs.clone());
        let ctx = format!("{setup:?} docs={docs:?}");
        let asc = strs(&["NaN", "1", "5"]);
        let desc = strs(&["5", "1", "NaN"]);
        assert_eq!(sql_sorted(&db, setup, "ASC"), asc, "{ctx}");
        assert_eq!(sql_sorted(&db, setup, "DESC"), desc, "{ctx}");
        assert_eq!(find_sorted(&db, setup, SortDirection::Asc), asc, "{ctx}");
        assert_eq!(find_sorted(&db, setup, SortDirection::Desc), desc, "{ctx}");
        assert_eq!(groups(&db, setup), strs(&["1:1", "5:1", "NaN:1"]), "{ctx}");
        assert_eq!(sql_one(&db, setup, &min), "NaN", "{ctx}");
        assert_eq!(sql_one(&db, setup, &max), "5", "{ctx}");
    }
}

#[test]
fn issue_67_table_is_independent_of_insertion_order() {
    for setup in SETUPS {
        check_issue_table(setup);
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

fn check_mixed_sort(setup: Setup) {
    let mut desc = strs(&MIXED_ASC);
    desc.reverse();
    for docs in orders(&mixed_docs()) {
        let db = open(setup, docs.clone());
        let ctx = format!("{setup:?} first={:?}", docs[0].get("_id"));
        assert_eq!(sql_sorted(&db, setup, "ASC"), strs(&MIXED_ASC), "{ctx}");
        assert_eq!(sql_sorted(&db, setup, "DESC"), desc, "{ctx}");
        let find = |dir| missing_as_null(&find_sorted(&db, setup, dir));
        let want = missing_as_null(&strs(&MIXED_ASC));
        assert_eq!(find(SortDirection::Asc), want, "{ctx}");
        let want = missing_as_null(&desc);
        assert_eq!(find(SortDirection::Desc), want, "{ctx}");
    }
}

#[test]
fn nan_sorts_below_negative_infinity_and_above_null() {
    for setup in SETUPS {
        check_mixed_sort(setup);
    }
}

fn check_mixed_groups(setup: Setup) {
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
        let db = open(setup, docs.clone());
        assert_eq!(
            groups(&db, setup),
            want,
            "{setup:?} first={:?}",
            docs[0].get("_id")
        );
    }
}

#[test]
fn nan_is_its_own_group() {
    for setup in SETUPS {
        check_mixed_groups(setup);
    }
}

fn check_min_max(setup: Setup) {
    let min = format!("SELECT VALUE MIN(c.v) FROM c WHERE {WHERE_G} AND IS_NUMBER(c.v)");
    let max = format!("SELECT VALUE MAX(c.v) FROM c WHERE {WHERE_G} AND IS_NUMBER(c.v)");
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
            let db = open(setup, docs.clone());
            let ctx = format!("{setup:?} docs={docs:?}");
            assert_eq!(sql_one(&db, setup, &min), want_min, "{ctx}");
            assert_eq!(sql_one(&db, setup, &max), want_max, "{ctx}");
        }
    }
}

#[test]
fn min_is_nan_and_max_skips_it() {
    for setup in SETUPS {
        check_min_max(setup);
    }
}

/// MIN/MAX order NaN below the numbers, but other types still take part by
/// type rank: null ranks below every number, so it is the MIN.
#[test]
fn min_max_over_null_nan_and_a_number() {
    let docs = vec![
        doc! { "_id": 1, "v": Bson::Null },
        doc! { "_id": 2, "v": f64::NAN },
        doc! { "_id": 3, "v": 5 },
    ];
    let min = format!("SELECT VALUE MIN(c.v) FROM c WHERE {WHERE_G}");
    let max = format!("SELECT VALUE MAX(c.v) FROM c WHERE {WHERE_G}");
    for setup in SETUPS {
        for docs in orders(&docs) {
            let db = open(setup, docs.clone());
            assert_eq!(sql_one(&db, setup, &min), "null", "{setup:?}");
            assert_eq!(sql_one(&db, setup, &max), "5", "{setup:?}");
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
    let sql = "SELECT c.g AS g, MIN(c.v) AS lo, MAX(c.v) AS hi FROM c \
               WHERE c.g >= 'a' GROUP BY c.g";
    for setup in SETUPS {
        for docs in orders(&docs) {
            let db = open(setup, docs.clone());
            let mut got: Vec<String> = sql_docs(&db, setup, sql)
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
            assert_eq!(got, strs(&["a:NaN..4", "b:-1.5..9"]), "{setup:?}");
        }
    }
}

// ── NaN in the second sort key ──────────────────────────────────

fn multi_key_docs() -> Vec<Document> {
    vec![
        doc! { "_id": 1, "g": "a", "v": 5 },
        doc! { "_id": 2, "g": "b", "v": f64::NAN },
        doc! { "_id": 3, "g": "a", "v": f64::NAN },
        doc! { "_id": 4, "g": "b", "v": Bson::Null },
        doc! { "_id": 5, "g": "a", "v": 1.0 },
        doc! { "_id": 6, "g": "b" },
        doc! { "_id": 7, "g": "a", "v": f64::NEG_INFINITY },
        doc! { "_id": 8, "g": "b", "v": 2_i64 },
        doc! { "_id": 9, "g": "b", "v": -f64::NAN },
    ]
}

const MULTI_ASC: [&str; 9] = [
    "a/NaN",
    "a/-inf",
    "a/1",
    "a/5",
    "b/missing",
    "b/null",
    "b/NaN",
    "b/NaN",
    "b/2",
];

fn check_multi_key(setup: Setup) {
    use SortDirection::{Asc, Desc};
    let mut desc = strs(&MULTI_ASC);
    desc.reverse();
    let gv = |rows: Vec<Document>| -> Vec<String> {
        rows.iter()
            .map(|d| format!("{}/{}", show(d.get("g")), show(d.get("v"))))
            .collect()
    };
    let sql = |dir: &str| {
        format!("SELECT c.g, c.v FROM c WHERE c.g >= 'a' ORDER BY c.g {dir}, c.v {dir}")
    };
    let filter = || doc! { "g": { "$gte": "a" } };
    for docs in orders(&multi_key_docs()) {
        let db = open(setup, docs.clone());
        let ctx = format!("{setup:?} first={:?}", docs[0].get("_id"));
        assert_eq!(
            gv(sql_docs(&db, setup, &sql("ASC"))),
            strs(&MULTI_ASC),
            "{ctx}"
        );
        assert_eq!(gv(sql_docs(&db, setup, &sql("DESC"))), desc, "{ctx}");
        let find = |dir| {
            let rows = find_rows(&db, setup, filter(), &[("g", dir), ("v", dir)]);
            missing_as_null(&gv(rows))
        };
        assert_eq!(find(Asc), missing_as_null(&strs(&MULTI_ASC)), "{ctx}");
        assert_eq!(find(Desc), missing_as_null(&desc), "{ctx}");
    }
}

#[test]
fn nan_in_the_second_sort_key() {
    for setup in SETUPS {
        check_multi_key(setup);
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
    for setup in SETUPS {
        for docs in orders(&docs) {
            let db = open(setup, docs.clone());
            let txn = db.begin(true).unwrap();
            for (dir, want) in [
                (SortDirection::Asc, ["NaN", "-inf", "1.5", "5"]),
                (SortDirection::Desc, ["5", "1.5", "-inf", "NaN"]),
            ] {
                let coll = db.collection("t");
                let q = coll.find(filter_g()).distinct("v").sort(dir);
                let got: Vec<String> = q
                    .iter_raw(&txn)
                    .unwrap()
                    .map(|r| show(Some(&Bson::try_from(r.unwrap()).unwrap())))
                    .collect();
                assert_eq!(got, strs(&want), "{setup:?} {dir:?}");
            }
        }
    }
}

/// DISTINCT dedups with GROUP BY's equality (#117): two NaN payloads are one
/// value, and so are `1` and `1.0`, exactly as GROUP BY merges them. (Before
/// #117, DISTINCT kept both pairs apart.)
#[test]
fn distinct_merges_nan_payloads_and_widths_like_group_by() {
    let docs = vec![
        doc! { "_id": 1, "v": f64::NAN },
        doc! { "_id": 2, "v": -f64::NAN },
        doc! { "_id": 3, "v": 1 },
        doc! { "_id": 4, "v": 1.0 },
    ];
    for setup in SETUPS {
        let db = open(setup, docs.clone());
        let sql = format!("SELECT DISTINCT VALUE c.v FROM c WHERE {WHERE_G}");
        let mut got: Vec<String> = sql_rows(&db, setup, &sql)
            .iter()
            .map(|b| show(Some(b)))
            .collect();
        got.sort();
        assert_eq!(got, strs(&["1", "NaN"]), "{setup:?}");
        assert_eq!(groups(&db, setup), strs(&["1:2", "NaN:2"]), "{setup:?}");
    }
}

// ── Compound [g, v] index ───────────────────────────────────────

#[test]
fn compound_g_v_index_orders_nan_like_a_scan() {
    check_issue_table(Setup::GV);
    check_mixed_sort(Setup::GV);
    check_mixed_groups(Setup::GV);
    check_min_max(Setup::GV);
    check_multi_key(Setup::GV);
}

// ── WHERE with NaN: unchanged by #67 ────────────────────────────

/// Seed `t` with `docs`, optionally indexing `v` itself (the WHERE pins need
/// the NaN-bound behaviour of an index on the compared field).
fn open_v(index: bool, docs: Vec<Document>) -> Database<MemoryStore> {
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

type Want = &'static [&'static str];

const ALL: &[&str] = &["missing", "nan", "ninf", "null", "one"];
const DEFINED: &[&str] = &["nan", "ninf", "null", "one"];
const NONE: &[&str] = &[];
/// The index columns match the unindexed ones: a NaN bound on an indexed field
/// scans nothing, as the same query unindexed returns nothing (#69;
/// `nan_index_bound.rs` covers it fully).
fn check(got: Result<Vec<String>, String>, want: Want, ctx: &str) {
    assert_eq!(got, Ok(strs(want)), "{ctx}");
}

#[test]
fn where_with_nan_is_unchanged_find() {
    let nan = f64::NAN;
    // (filter, unindexed, indexed)
    let cases: Vec<(Document, Want, Want)> = vec![
        (doc! { "v": nan }, NONE, NONE),
        (doc! { "v": { "$eq": nan } }, NONE, NONE),
        (doc! { "v": { "$ne": nan } }, ALL, ALL),
        (doc! { "v": { "$lt": nan } }, NONE, NONE),
        (doc! { "v": { "$lte": nan } }, NONE, NONE),
        (doc! { "v": { "$gt": nan } }, NONE, NONE),
        (doc! { "v": { "$gte": nan } }, NONE, NONE),
        (doc! { "v": { "$in": [nan] } }, NONE, NONE),
        (doc! { "v": { "$nin": [nan] } }, ALL, ALL),
        (doc! { "v": { "$gt": 0 } }, &["one"], &["one"]),
        (
            doc! { "v": { "$lt": 2 } },
            &["ninf", "one"],
            &["ninf", "one"],
        ),
        (
            doc! { "v": { "$gte": f64::NEG_INFINITY } },
            &["ninf", "one"],
            &["ninf", "one"],
        ),
        (
            doc! { "v": { "$ne": 1 } },
            &["missing", "nan", "ninf", "null"],
            &["missing", "nan", "ninf", "null"],
        ),
    ];
    for (filter, unindexed, indexed) in cases {
        for (index, want) in [(false, unindexed), (true, indexed)] {
            let db = open_v(index, where_docs());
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
        ("c.v = NaN", NONE, NONE),
        ("c.v != NaN", DEFINED, DEFINED),
        ("c.v <> NaN", DEFINED, DEFINED),
        ("c.v < NaN", NONE, NONE),
        ("c.v <= NaN", NONE, NONE),
        ("c.v > NaN", NONE, NONE),
        ("c.v >= NaN", NONE, NONE),
        ("c.v IN (NaN)", NONE, NONE),
        ("NOT (c.v = NaN)", DEFINED, DEFINED),
        // NaN is not even equal to itself in WHERE.
        (
            "c.v = c.v",
            &["ninf", "null", "one"],
            &["ninf", "null", "one"],
        ),
        ("c.v > 0", &["one"], &["one"]),
        ("c.v < 2", &["ninf", "one"], &["ninf", "one"]),
        ("c.v >= -Infinity", &["ninf", "one"], &["ninf", "one"]),
        ("c.v <= -Infinity", &["ninf"], &["ninf"]),
        (
            "c.v BETWEEN -Infinity AND 2",
            &["ninf", "one"],
            &["ninf", "one"],
        ),
        (
            "c.v != 1",
            &["nan", "ninf", "null"],
            &["nan", "ninf", "null"],
        ),
    ];
    for (pred, unindexed, indexed) in cases {
        for (index, want) in [(false, unindexed), (true, indexed)] {
            let db = open_v(index, where_docs());
            check(sql_ids(&db, pred), want, &format!("index={index} {pred}"));
        }
    }
}
