//! `find().sort()` and SQL `ORDER BY` over the same documents, with or without
//! indexes.
//!
//! Each API has its own sort order (#71): MongoDB's for `find`, Cosmos DB's for
//! SQL. They agree on missing values, numbers and strings, and differ once a
//! field holds other types. The documents mix those types in the sort field `v`
//! (missing, null, numbers of three widths that compare equal, NaN, strings,
//! booleans, arrays, sub-documents) and in the nested path `a.b`; the field `p`
//! holds only what both APIs order alike. Each case runs one (filter, sort,
//! limit) through both APIs on every index setup and checks:
//!
//! - `find` and SQL agree on that setup, when the sort uses no mixed field;
//! - every indexed setup agrees with the unindexed one, for each API;
//! - a few hand-written orderings, so neither API can drift unnoticed.
//!
//! A sort ending in `_id` is total, so the ids must match exactly. Otherwise ties
//! may come back in any order, so the runs must agree on the sequence of sort
//! keys (and, without a limit, on the set of ids).

use bson::{Bson, Document, bson, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, SortDirection};
use slate_store::MemoryStore;

const COLL: &str = "items";

fn documents() -> Vec<Document> {
    let mut docs = vec![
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
    ];
    for d in &mut docs {
        let shared = match d.get("v") {
            Some(v @ (Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::String(_))) => {
                v.clone()
            }
            _ => continue,
        };
        d.insert("p", shared);
    }
    docs
}

/// Fields whose values the two APIs order differently.
const MIXED: [&str; 2] = ["v", "a.b"];

/// Index setups. The first (no index) is the reference.
const SETUPS: [&[&str]; 7] = [
    &[],
    &["v"],
    &["a.b"],
    &["v", "g"],
    &["g", "v"],
    &["p"],
    &["g", "p"],
];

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
const SORTS: [SortKeys; 17] = [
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
    &[("p", Asc)],
    &[("p", Desc)],
    &[("p", Asc), ("_id", Asc)],
    &[("p", Desc), ("_id", Asc)],
    &[("g", Asc), ("p", Desc), ("_id", Asc)],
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
/// numbers of any width collapse to one double, so `3`, `3L` and `3.0` tie. A
/// missing value and null are kept apart, although they tie in `find`: every
/// setup reads the documents a `find` sorts in the same order.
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

/// Run every case on every setup; return `(cases run, failures)`.
///
/// This includes the compound `[g, v]` index with a filter on `g`, where SQL
/// used to drop documents whose `v` had no index key (issue #18).
fn run_cases() -> (usize, Vec<String>) {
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
                    cases += 1;
                    let found = run_find(db, &mfilter, sort, limit);
                    let queried = run_sql(db, &sql);
                    let shared = sort.iter().all(|(field, _)| !MIXED.contains(field));
                    if shared && let Some(why) = disagreement(&found, &queried, sort, limit) {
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
fn find_and_sql_sort_consistently() {
    let (cases, failures) = run_cases();
    let all = filters().len() * SORTS.len() * LIMITS.len() * SETUPS.len();
    assert_eq!(cases, all, "only {cases} of {all} cases ran");
    assert!(
        failures.is_empty(),
        "{} disagreements across {cases} cases:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Hand-written orderings, on every setup: `(sort, limit, find ids, SQL ids)`.
#[test]
fn fixed_orderings() {
    let expected: [(SortKeys, Option<usize>, &str, &str); 6] = [
        // SQL: missing < null < false < true < numbers (NaN lowest; 3, 3L and
        // 3.0 tie, broken by _id) < strings < arrays < documents.
        // find: [] < missing = null < numbers < strings < documents < false <
        // true, with [1, 9] sorting as 1 and ["z"] as "z".
        (
            &[("v", Asc), ("_id", Asc)],
            None,
            "d14 d01 d02 d08 d06 d07 d13 d03 d04 d05 d18 d10 d19 d09 d15 d17 d16 d12 d11",
            "d01 d02 d12 d11 d08 d06 d07 d03 d04 d05 d18 d10 d19 d09 d14 d13 d15 d17 d16",
        ),
        // Descending, find sorts [1, 9] as 9: above 7.5.
        (
            &[("v", Desc), ("_id", Asc)],
            None,
            "d11 d12 d16 d17 d15 d09 d19 d10 d13 d18 d03 d04 d05 d07 d06 d08 d01 d02 d14",
            "d16 d17 d15 d13 d14 d09 d19 d10 d18 d03 d04 d05 d07 d06 d08 d11 d12 d02 d01",
        ),
        (
            &[("n", Desc), ("_id", Asc)],
            Some(3),
            "d11 d10 d09",
            "d11 d10 d09",
        ),
        // Within g = 1: d01 missing, d04 3, d07 0, d10 "", d13 [1, 9], d16 a
        // document, d19 "Z".
        (
            &[("g", Asc), ("v", Desc), ("_id", Asc)],
            Some(4),
            "d16 d19 d10 d13",
            "d16 d13 d19 d10",
        ),
        // a.b: d04 is [1, 9], d07 "s", d03 and d10 are 2, d08 -1, d05 null.
        (
            &[("a.b", Desc), ("_id", Asc)],
            Some(4),
            "d07 d04 d03 d10",
            "d04 d07 d03 d10",
        ),
        // The same field missing, then NaN, numbers and strings, in both.
        (
            &[("p", Desc), ("_id", Asc)],
            Some(11),
            "d09 d19 d10 d18 d03 d04 d05 d07 d06 d08 d01",
            "d09 d19 d10 d18 d03 d04 d05 d07 d06 d08 d01",
        ),
    ];
    for setup in SETUPS {
        let db = open(setup);
        for (sort, limit, want_find, want_sql) in &expected {
            let found = ids(&run_find(&db, &doc! {}, sort, *limit)).join(" ");
            let queried = ids(&run_sql(&db, &sql_text(None, sort, *limit))).join(" ");
            assert_eq!(found, *want_find, "[{setup:?}] find, sort {sort:?}");
            assert_eq!(queried, *want_sql, "[{setup:?}] SQL, sort {sort:?}");
        }
    }
}

// ── The probes on issue #71, through the database ───────────────

/// Open a collection holding one `{_id, v}` document per row, in this order.
fn open_values(rows: Vec<(&str, Option<Bson>)>) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create(COLL).execute(&txn).unwrap();
    let docs: Vec<Document> = rows
        .into_iter()
        .map(|(id, v)| {
            let mut d = doc! { "_id": id };
            if let Some(v) = v {
                d.insert("v", v);
            }
            d
        })
        .collect();
    db.collection(COLL).insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

/// `find().sort({v: 1, _id: 1})` and its descending twin, as MongoDB 8.0.12
/// returned them. The ids carry a letter that repeats the probe's tie-break.
#[test]
fn find_sort_matches_mongodb() {
    let oid = bson::oid::ObjectId::from_bytes([1; 12]);
    let db = open_values(vec![
        ("a missing", None),
        ("b null", Some(Bson::Null)),
        ("c []", Some(bson!([]))),
        ("d [1,3]", Some(bson!([1, 3]))),
        ("e [1,5]", Some(bson!([1, 5]))),
        ("f [2]", Some(bson!([2]))),
        ("g 5", Some(bson!(5))),
        ("h [7,a]", Some(bson!([7, "a"]))),
        ("i s", Some(bson!("s"))),
        ("j {a:1}", Some(bson!({ "a": 1 }))),
        ("k [[1]]", Some(bson!([[1]]))),
        ("l ObjectId", Some(Bson::ObjectId(oid))),
        ("m true", Some(bson!(true))),
        (
            "n Date",
            Some(Bson::DateTime(bson::DateTime::from_millis(0))),
        ),
    ]);
    let run = |dir| ids(&run_find(&db, &doc! {}, &[("v", dir), ("_id", Asc)], None));
    assert_eq!(
        run(Asc),
        [
            "c []",
            "a missing",
            "b null",
            "d [1,3]",
            "e [1,5]",
            "f [2]",
            "g 5",
            "h [7,a]",
            "i s",
            "j {a:1}",
            "k [[1]]",
            "l ObjectId",
            "m true",
            "n Date"
        ]
    );
    assert_eq!(
        run(Desc),
        [
            "n Date",
            "m true",
            "l ObjectId",
            "k [[1]]",
            "j {a:1}",
            "i s",
            "h [7,a]",
            "e [1,5]",
            "g 5",
            "d [1,3]",
            "f [2]",
            "a missing",
            "b null",
            "c []"
        ]
    );
}

/// `ORDER BY c.v` over the issue's Cosmos documents: arrays element by element,
/// then documents.
#[test]
fn order_by_sorts_arrays_and_documents_by_value() {
    let db = open_values(vec![
        ("1", Some(bson!([1]))),
        ("2", Some(bson!([2]))),
        ("3", Some(bson!([1]))),
        ("4", Some(bson!({ "a": 1 }))),
        ("5", Some(bson!({ "a": 2 }))),
        ("6", Some(bson!([3, 0]))),
    ]);
    let run = |dir| {
        let sort = [("v", dir), ("_id", Asc)];
        ids(&run_sql(&db, &sql_text(None, &sort, None))).join(" ")
    };
    assert_eq!(run(Asc), "1 3 2 6 4 5");
    assert_eq!(run(Desc), "5 4 6 2 1 3");
}

#[test]
fn object_ids_sort_by_value_in_both_apis() {
    let oid = |b| Some(Bson::ObjectId(bson::oid::ObjectId::from_bytes([b; 12])));
    let db = open_values(vec![("0", oid(3)), ("1", oid(1)), ("2", oid(2))]);
    for (dir, want) in [(Asc, ["1", "2", "0"]), (Desc, ["0", "2", "1"])] {
        assert_eq!(ids(&run_find(&db, &doc! {}, &[("v", dir)], None)), want);
        assert_eq!(
            ids(&run_sql(&db, &sql_text(None, &[("v", dir)], None))),
            want
        );
    }
}

/// A sorted `distinct` follows MongoDB's order. It unpacks one array level, so
/// `[[4, 1]]` leaves the value `[4, 1]`, which sorts by its elements in turn.
#[test]
fn sorted_distinct_follows_mongodb() {
    let db = open_values(vec![
        ("1", Some(bson!(true))),
        ("2", Some(bson!("s"))),
        ("3", Some(bson!([3, 2]))),
        ("4", Some(bson!([[4, 1]]))),
        ("5", Some(bson!({ "a": 1 }))),
        ("6", Some(Bson::Null)),
    ]);
    let run = |dir| -> Vec<Bson> {
        let txn = db.begin(true).unwrap();
        db.collection(COLL)
            .find(doc! {})
            .distinct("v")
            .sort(dir)
            .iter::<Bson>(&txn)
            .unwrap()
            .map(|v| v.unwrap())
            .collect()
    };
    let (null, arr, obj) = (Bson::Null, bson!([4, 1]), bson!({ "a": 1 }));
    let [two, three, s, yes] = [bson!(2), bson!(3), bson!("s"), bson!(true)];
    let asc = [&null, &arr, &two, &three, &s, &obj, &yes];
    let desc = [&yes, &obj, &s, &arr, &three, &two, &null];
    assert_eq!(run(Asc).iter().collect::<Vec<_>>(), asc);
    assert_eq!(run(Desc).iter().collect::<Vec<_>>(), desc);
}
