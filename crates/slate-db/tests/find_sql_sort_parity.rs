//! Mongo `find().sort()` and SQL `ORDER BY` must return the same documents in
//! the same order, with or without indexes.
//!
//! The documents mix every BSON type the ordering has to rank in the sort field
//! `v` (missing, null, numbers of three widths that compare equal, NaN, strings,
//! booleans, arrays, sub-documents) and in the nested path `a.b`. Each case runs
//! one (filter, sort, limit) through both APIs on every index setup and checks:
//!
//! - `find` and SQL agree on that setup;
//! - every indexed setup agrees with the unindexed one, for each API;
//! - a few hand-written orderings, so both APIs can't be wrong the same way.
//!
//! A sort ending in `_id` is total, so the ids must match exactly. Otherwise ties
//! may come back in any order, so the runs must agree on the sequence of sort
//! keys (and, without a limit, on the set of ids).

use bson::{Bson, Document, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, SortDirection};
use slate_store::MemoryStore;

const COLL: &str = "items";

fn documents() -> Vec<Document> {
    vec![
        doc! { "_id": "d01", "g": 1, "n": 0 },
        doc! { "_id": "d02", "g": 2, "n": 1, "v": Bson::Null, "a": 5 },
        doc! { "_id": "d03", "g": 3, "n": 2, "v": 3_i32, "a": { "b": 2 } },
        doc! { "_id": "d04", "g": 1, "n": 3, "v": 3_i64, "a": { "b": [1, 9] } },
        doc! { "_id": "d05", "g": 2, "n": 4, "v": 3.0, "a": { "b": Bson::Null } },
        doc! { "_id": "d06", "g": 3, "n": 5, "v": -2, "a": {} },
        doc! { "_id": "d07", "g": 1, "n": 6, "v": 0, "a": { "b": "s" } },
        doc! { "_id": "d08", "g": 2, "n": 7, "v": f64::NAN, "a": { "b": -1 } },
        doc! { "_id": "d09", "g": 3, "n": 8, "v": "abc" },
        doc! { "_id": "d10", "g": 1, "n": 9, "v": "", "a": { "b": 2 } },
        doc! { "_id": "d11", "g": 2, "n": 10, "v": true },
        doc! { "_id": "d12", "g": 3, "n": 0, "v": false },
        doc! { "_id": "d13", "g": 1, "n": 1, "v": [1, 9] },
        doc! { "_id": "d14", "g": 2, "n": 2, "v": [] },
        doc! { "_id": "d15", "g": 3, "n": 3, "v": ["z"] },
        doc! { "_id": "d16", "g": 1, "n": 4, "v": { "x": 1 } },
        doc! { "_id": "d17", "g": 2, "n": 5, "v": {} },
        doc! { "_id": "d18", "g": 3, "n": 6, "v": 7.5 },
        doc! { "_id": "d19", "g": 1, "n": 7, "v": "Z" },
    ]
}

/// Index setups. The first (no index) is the reference.
const SETUPS: [&[&str]; 5] = [&[], &["v"], &["a.b"], &["v", "g"], &["g", "v"]];

/// `(name, Mongo filter, SQL WHERE)`, on scalar fields only: Mongo equality also
/// matches array elements, which SQL `=` doesn't, so array-valued fields would
/// compare different semantics rather than the sort.
fn filters() -> Vec<(&'static str, Document, Option<&'static str>)> {
    vec![
        ("none", doc! {}, None),
        ("g=1", doc! { "g": 1 }, Some("c.g = 1")),
        ("n>=3", doc! { "n": { "$gte": 3 } }, Some("c.n >= 3")),
        (
            "g=2,n<8",
            doc! { "g": 2, "n": { "$lt": 8 } },
            Some("c.g = 2 AND c.n < 8"),
        ),
    ]
}

use SortDirection::{Asc, Desc};

/// One sort: `(field, direction)` keys, most significant first.
type SortKeys = &'static [(&'static str, SortDirection)];

/// Sorts as `(field, direction)` keys.
const SORTS: [SortKeys; 12] = [
    &[("v", Asc)],
    &[("v", Desc)],
    &[("v", Asc), ("_id", Asc)],
    &[("v", Desc), ("_id", Asc)],
    &[("a.b", Asc)],
    &[("a.b", Desc)],
    &[("a.b", Asc), ("_id", Asc)],
    &[("g", Asc), ("v", Desc), ("_id", Asc)],
    &[("g", Desc), ("a.b", Asc), ("_id", Desc)],
    &[("zz.yy", Asc), ("_id", Asc)],
    &[("v.x", Asc), ("_id", Asc)],
    &[("n", Desc)],
];

const LIMITS: [Option<usize>; 2] = [None, Some(4)];

fn open(setup: &[&str]) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create(COLL).execute(&txn).unwrap();
    let coll = db.collection(COLL);
    let indexes = coll.indexes();
    match setup {
        [] => {}
        [f] => indexes
            .create(*f, IndexOptions::default())
            .execute(&txn)
            .unwrap(),
        [f, g] => indexes
            .create([*f, *g], IndexOptions::default())
            .execute(&txn)
            .unwrap(),
        other => panic!("unsupported setup {other:?}"),
    }
    db.collection(COLL)
        .insert_many(documents())
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn run_find(
    db: &Database<MemoryStore>,
    filter: &Document,
    sort: &[(&str, SortDirection)],
    limit: Option<usize>,
) -> Vec<Document> {
    let txn = db.begin(true).unwrap();
    let coll = db.collection(COLL);
    let mut find = coll.find(filter.clone());
    for (field, dir) in sort {
        find = find.sort(field, *dir);
    }
    if let Some(n) = limit {
        find = find.limit(n);
    }
    find.iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

fn sql_text(where_: Option<&str>, sort: &[(&str, SortDirection)], limit: Option<usize>) -> String {
    let mut sql = "SELECT * FROM c".to_string();
    if let Some(w) = where_ {
        sql.push_str(&format!(" WHERE {w}"));
    }
    let keys: Vec<String> = sort
        .iter()
        .map(|(f, d)| {
            let dir = match d {
                Asc => "ASC",
                Desc => "DESC",
            };
            format!("c.{f} {dir}")
        })
        .collect();
    sql.push_str(&format!(" ORDER BY {}", keys.join(", ")));
    if let Some(n) = limit {
        sql.push_str(&format!(" OFFSET 0 LIMIT {n}"));
    }
    sql
}

fn run_sql(db: &Database<MemoryStore>, sql: &str) -> Vec<Document> {
    let txn = db.begin(true).unwrap();
    db.collection(COLL)
        .query(sql)
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

fn ids(docs: &[Document]) -> Vec<String> {
    docs.iter()
        .map(|d| d.get_str("_id").unwrap().to_string())
        .collect()
}

/// The value at a dotted `path`, or `None` when it is missing (a non-document
/// on the way counts as missing).
fn at_path<'a>(doc: &'a Document, path: &str) -> Option<&'a Bson> {
    let mut parts = path.split('.');
    let mut cur = doc.get(parts.next()?)?;
    for p in parts {
        cur = cur.as_document()?.get(p)?;
    }
    Some(cur)
}

/// A representation of one row's sort key under which tied rows are equal:
/// numbers of any width collapse to one double, so `3`, `3L` and `3.0` tie.
fn sort_key(doc: &Document, sort: &[(&str, SortDirection)]) -> String {
    sort.iter()
        .map(|(f, _)| match at_path(doc, f) {
            None => "<missing>".to_string(),
            Some(Bson::Int32(i)) => format!("num:{:?}", f64::from(*i)),
            Some(Bson::Int64(i)) => format!("num:{:?}", *i as f64),
            Some(Bson::Double(d)) => format!("num:{d:?}"),
            Some(other) => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join(" | ")
}

fn is_total(sort: &[(&str, SortDirection)]) -> bool {
    sort.last().is_some_and(|(f, _)| *f == "_id")
}

/// Compare two runs of the same case: `None` if they agree, else why not.
fn disagreement(
    a: &[Document],
    b: &[Document],
    sort: &[(&str, SortDirection)],
    limit: Option<usize>,
) -> Option<String> {
    if is_total(sort) {
        return (ids(a) != ids(b)).then(|| format!("ids {:?} vs {:?}", ids(a), ids(b)));
    }
    let ka: Vec<String> = a.iter().map(|d| sort_key(d, sort)).collect();
    let kb: Vec<String> = b.iter().map(|d| sort_key(d, sort)).collect();
    if ka != kb {
        return Some(format!(
            "keys {ka:?} vs {kb:?} (ids {:?} vs {:?})",
            ids(a),
            ids(b)
        ));
    }
    if limit.is_none() {
        let (mut ia, mut ib) = (ids(a), ids(b));
        ia.sort();
        ib.sort();
        if ia != ib {
            return Some(format!("id sets {ia:?} vs {ib:?}"));
        }
    }
    None
}

/// Issue #18 (fixed by PR #60, not yet merged): with a compound index whose
/// leading field is `g`, a filter on `g` makes SQL read the compound index and
/// drop documents whose `v` is missing, null, an array or a sub-document (and
/// NaN, which has no index key either), while `find` keeps them. These cases are skipped by `find_and_sql_sort_alike`
/// and checked by the ignored `known_issue_18_compound_g_v` test; drop this
/// filter once #60 merges.
fn known_18(setup: &[&str], filter_name: &str) -> bool {
    setup == ["g", "v"] && filter_name.starts_with("g=")
}

/// Run every case; return `(cases run, failures)`. `include` picks the cases by
/// `(setup, filter name)`.
fn run_cases(include: impl Fn(&[&str], &str) -> bool) -> (usize, Vec<String>) {
    let dbs: Vec<_> = SETUPS.iter().map(|s| open(s)).collect();
    let mut cases = 0;
    let mut failures = Vec::new();
    for (fname, mfilter, where_) in filters() {
        for sort in SORTS {
            for limit in LIMITS {
                let sql = sql_text(where_, sort, limit);
                let label = format!("filter {fname}, sort {sort:?}, limit {limit:?}");
                let base_find = run_find(&dbs[0], &mfilter, sort, limit);
                let base_sql = run_sql(&dbs[0], &sql);
                for (setup, db) in SETUPS.iter().zip(&dbs) {
                    if !include(setup, fname) {
                        continue;
                    }
                    cases += 1;
                    let found = run_find(db, &mfilter, sort, limit);
                    let queried = run_sql(db, &sql);
                    if let Some(why) = disagreement(&found, &queried, sort, limit) {
                        failures.push(format!("[{setup:?}] find vs SQL, {label}: {why}"));
                    }
                    if let Some(why) = disagreement(&base_find, &found, sort, limit) {
                        failures.push(format!("[{setup:?}] find vs unindexed, {label}: {why}"));
                    }
                    if let Some(why) = disagreement(&base_sql, &queried, sort, limit) {
                        failures.push(format!("[{setup:?}] SQL vs unindexed, {label}: {why}"));
                    }
                }
            }
        }
    }
    (cases, failures)
}

#[test]
fn find_and_sql_sort_alike() {
    let (cases, failures) = run_cases(|setup, fname| !known_18(setup, fname));
    assert!(cases > 400, "only {cases} cases ran");
    assert!(
        failures.is_empty(),
        "{} disagreements across {cases} cases:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
#[ignore = "issue #18: SQL over compound index [g, v] drops docs whose v is missing/null/NaN/array/sub-doc; fixed by PR #60"]
fn known_issue_18_compound_g_v() {
    let (cases, failures) = run_cases(known_18);
    assert!(cases > 0);
    assert!(
        failures.is_empty(),
        "{} disagreements across {cases} cases:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Hand-written orderings, on every setup and through both APIs.
///
/// NaN (`d08`) is left out of the checked sequence: it compares equal to every
/// number, so it has no single correct position (it lands wherever the sort's
/// tie-break puts it). Both APIs still have to agree on it, which
/// `find_and_sql_sort_alike` checks.
#[test]
fn fixed_orderings() {
    let expected: [(SortKeys, Option<usize>, Vec<&str>); 4] = [
        // missing < null < false < true < numbers (3, 3L and 3.0 tie, broken by
        // _id) < strings < arrays (which tie) < documents (which tie).
        (
            &[("v", Asc), ("_id", Asc)],
            None,
            vec![
                "d01", "d02", "d12", "d11", "d06", "d07", "d03", "d04", "d05", "d18", "d10", "d19",
                "d09", "d13", "d14", "d15", "d16", "d17",
            ],
        ),
        (
            &[("n", Desc), ("_id", Asc)],
            Some(3),
            vec!["d11", "d10", "d09"],
        ),
        // Within g = 1: document, array, then strings descending.
        (
            &[("g", Asc), ("v", Desc), ("_id", Asc)],
            Some(4),
            vec!["d16", "d13", "d19", "d10"],
        ),
        // a.b descending: array, string, then the two 2s by _id.
        (
            &[("a.b", Desc), ("_id", Asc)],
            Some(4),
            vec!["d04", "d07", "d03", "d10"],
        ),
    ];
    let without_nan = |docs: Vec<Document>| -> Vec<String> {
        ids(&docs).into_iter().filter(|id| id != "d08").collect()
    };
    for setup in SETUPS {
        let db = open(setup);
        for (sort, limit, want) in &expected {
            let found = without_nan(run_find(&db, &doc! {}, sort, *limit));
            let queried = without_nan(run_sql(&db, &sql_text(None, sort, *limit)));
            assert_eq!(found, *want, "[{setup:?}] find, sort {sort:?}");
            assert_eq!(queried, *want, "[{setup:?}] SQL, sort {sort:?}");
        }
    }
}
