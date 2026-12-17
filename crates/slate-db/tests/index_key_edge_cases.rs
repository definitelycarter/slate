//! Index key encoding edge cases, end to end through the public API.
//!
//! Index keys hold numbers as sortable `f64` bytes and strings as their raw
//! UTF-8 bytes, with no terminator and no type tag; a compound key is the
//! components' bytes concatenated. These tests push awkward values through that
//! encoding — negative and signed-zero numbers, mixed int/float widths, integers
//! past 2^53, empty strings, NUL and `\x01` bytes, unicode, very long strings —
//! and check the one invariant that matters: an indexed query returns exactly
//! what an unindexed scan of the same data returns. Every case runs on the
//! memory and the redb store, against a single-field index and compound indexes
//! with the value in each component.

use bson::{Bson, Document, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, DbError, SortDirection};
use slate_store::{MemoryStore, RedbStore, Store};
use tempfile::TempDir;

const BIG: i64 = (1 << 53) + 1;
const TWO_53: i64 = 1 << 53;

/// Every awkward value `v` takes, one document each.
fn values() -> Vec<Bson> {
    let long = "x".repeat(100_000);
    vec![
        // Numbers: negatives, signed zero, the same value at three widths,
        // extremes and integers f64 can't hold exactly.
        Bson::Int32(-5),
        Bson::Int64(-5),
        Bson::Double(-5.0),
        Bson::Double(-0.0),
        Bson::Int32(0),
        Bson::Double(0.0),
        Bson::Double(-1.5),
        Bson::Double(-1e300),
        Bson::Double(0.1),
        Bson::Int32(i32::MIN),
        Bson::Int32(i32::MAX),
        Bson::Int64(i64::MIN),
        Bson::Int64(i64::MAX),
        Bson::Int64(TWO_53),
        Bson::Int64(BIG),
        Bson::Double(TWO_53 as f64),
        Bson::Double(f64::NEG_INFINITY),
        Bson::Double(f64::INFINITY),
        // Strings: empty, NUL and the compound separator, prefixes of each
        // other, unicode, and very long (past the 64 KiB a u16 offset holds).
        Bson::String(String::new()),
        Bson::String("\0".into()),
        Bson::String("\0\0".into()),
        Bson::String("a".into()),
        Bson::String("a\0".into()),
        Bson::String("a\0b".into()),
        Bson::String("\x01".into()),
        Bson::String("a\x01".into()),
        Bson::String("a\x01b".into()),
        Bson::String("ab".into()),
        Bson::String("b".into()),
        Bson::String("é".into()),
        Bson::String("日本".into()),
        Bson::String("😀".into()),
        Bson::String("\u{FFFF}".into()),
        Bson::String(long.clone()),
        Bson::String(format!("{long}y")),
        Bson::String("x".repeat(70_000)),
        // Non-indexable neighbours, so ranges must keep skipping them.
        Bson::Boolean(false),
        Bson::Boolean(true),
        Bson::Null,
    ]
}

/// The `g` values cycled across documents: numbers and strings that collide
/// byte-wise with `v` values once concatenated in a compound key.
fn g_values() -> Vec<Bson> {
    vec![
        Bson::Int32(1),
        Bson::Int32(2),
        Bson::String("b".into()),
        Bson::String("\x01b".into()),
        Bson::String(String::new()),
        Bson::Double(-1.0),
        Bson::String("\0".into()),
    ]
}

fn docs() -> Vec<Document> {
    let gs = g_values();
    let mut out: Vec<Document> = values()
        .into_iter()
        .enumerate()
        .map(|(i, v)| doc! { "_id": format!("d{i:02}"), "v": v, "g": gs[i % gs.len()].clone() })
        .collect();
    // One document with no `v` at all.
    out.push(doc! { "_id": "missing", "g": 1 });
    out
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Setup {
    None,
    Single,
    /// Compound `["v", "g"]`: `v` is the leading component.
    VThenG,
    /// Compound `["g", "v"]`: `v` is the trailing component.
    GThenV,
}

const INDEXED: [Setup; 3] = [Setup::Single, Setup::VThenG, Setup::GThenV];

fn memory() -> (MemoryStore, Option<TempDir>) {
    (MemoryStore::new(), None)
}

fn redb() -> (RedbStore, Option<TempDir>) {
    let dir = tempfile::tempdir().unwrap();
    let store = RedbStore::open(&dir.path().join("db.redb")).unwrap();
    (store, Some(dir))
}

/// Seed `t` with `docs`. `index_first` builds the index before the insert
/// (write-path maintenance) instead of after (backfill).
fn seed<S: Store + Send + Sync + 'static>(
    store: S,
    setup: Setup,
    index_first: bool,
    docs: Vec<Document>,
) -> Database<S> {
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let make_index = |txn: &slate_db::DatabaseTransaction<'_, S>| {
        let coll = db.collection("t");
        let idx = coll.indexes();
        match setup {
            Setup::None => {}
            Setup::Single => idx
                .create("v", IndexOptions::default())
                .execute(txn)
                .unwrap(),
            Setup::VThenG => idx
                .create(["v", "g"], IndexOptions::default())
                .execute(txn)
                .unwrap(),
            Setup::GThenV => idx
                .create(["g", "v"], IndexOptions::default())
                .execute(txn)
                .unwrap(),
        }
    };
    if index_first {
        make_index(&txn);
    }
    db.collection("t").insert_many(docs).execute(&txn).unwrap();
    if !index_first {
        make_index(&txn);
    }
    txn.commit().unwrap();
    db
}

/// The rows a filter selects, as sorted `_id` debug strings, or the error.
fn select<S: Store>(db: &Database<S>, filter: &Document) -> Result<Vec<String>, String> {
    let txn = db.begin(true).unwrap();
    let rows = db
        .collection("t")
        .find(filter)
        .iter_raw(&txn)
        .map_err(|e| format!("{e:?}"))?;
    let mut ids = Vec::new();
    for row in rows {
        let row = row.map_err(|e| format!("{e:?}"))?;
        let id = Bson::try_from(row.get("_id").unwrap().unwrap()).unwrap();
        ids.push(format!("{id:?}"));
    }
    txn.rollback().unwrap();
    ids.sort();
    Ok(ids)
}

/// The `_id`s a `SELECT VALUE c._id` query returns, like [`select`].
fn select_sql<S: Store>(db: &Database<S>, sql: &str) -> Result<Vec<String>, String> {
    let txn = db.begin(true).unwrap();
    let rows = db
        .collection("t")
        .query(sql)
        .iter::<Bson>(&txn)
        .map_err(|e| format!("{e:?}"))?;
    let mut ids = Vec::new();
    for id in rows {
        ids.push(format!("{:?}", id.map_err(|e| format!("{e:?}"))?));
    }
    txn.rollback().unwrap();
    ids.sort();
    Ok(ids)
}

/// A sort key that treats numerically equal values alike (`-0.0 == 0`,
/// `5 == 5.0`), so rows that tie may come back in either order.
fn canon(v: Option<&Bson>) -> String {
    match v {
        None => "missing".into(),
        Some(Bson::Int32(n)) => format!("num:{}", *n as f64),
        Some(Bson::Int64(n)) => format!("num:{}", *n as f64),
        Some(Bson::Double(f)) if *f == 0.0 => "num:0".into(),
        Some(Bson::Double(f)) => format!("num:{f}"),
        Some(other) => format!("{other:?}"),
    }
}

/// Sorted rows as runs of tied `v`; each run's ids are sorted, so the result
/// pins the order between distinct values but not within a tie.
fn sorted<S: Store>(
    db: &Database<S>,
    filter: &Document,
    dir: SortDirection,
) -> Vec<(String, Vec<String>)> {
    let txn = db.begin(true).unwrap();
    let rows: Vec<Document> = db
        .collection("t")
        .find(filter)
        .sort("v", dir)
        .iter_raw(&txn)
        .unwrap()
        .map(|r| Document::try_from(r.unwrap().as_ref()).unwrap())
        .collect();
    txn.rollback().unwrap();
    let mut runs: Vec<(String, Vec<String>)> = Vec::new();
    for row in rows {
        let key = canon(row.get("v"));
        let id = format!("{:?}", row.get("_id").unwrap());
        match runs.last_mut() {
            Some((k, ids)) if *k == key => ids.push(id),
            _ => runs.push((key, vec![id])),
        }
    }
    for (_, ids) in &mut runs {
        ids.sort();
    }
    runs
}

/// Mongo filters over `v`: equality and every range operator at each value.
fn v_filters() -> Vec<Document> {
    let mut out = Vec::new();
    for v in values() {
        if v == Bson::Null {
            continue;
        }
        out.push(doc! { "v": v.clone() });
        out.push(doc! { "v": { "$in": [v.clone()] } });
        for op in ["$gt", "$gte", "$lt", "$lte"] {
            out.push(doc! { "v": { op: v.clone() } });
        }
        out.push(doc! { "v": { "$gte": v.clone(), "$lte": v.clone() } });
    }
    out
}

/// `v` as a SQL literal. Parameters would be simpler, but the planner doesn't
/// push `@param` predicates into an index, so they'd never reach one.
fn sql_lit(v: &Bson) -> String {
    match v {
        Bson::Int32(n) => n.to_string(),
        Bson::Int64(n) => n.to_string(),
        Bson::Double(f) if f.is_infinite() => {
            if *f > 0.0 {
                "Infinity".into()
            } else {
                "-Infinity".into()
            }
        }
        Bson::Double(f) => format!("{f:?}"),
        Bson::Boolean(b) => b.to_string(),
        // The lexer keeps raw characters, NUL and `\x01` included; only the
        // quote and the backslash need escaping.
        Bson::String(s) => format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'")),
        other => panic!("no SQL literal for {other:?}"),
    }
}

/// SQL `WHERE` clauses over `v` and `g`: SQL equality is what reaches a
/// compound index (a Mongo equality also matches array elements, which a
/// compound index can't answer).
fn sql_cases() -> Vec<String> {
    let mut out = Vec::new();
    let sql = |w: String| format!("SELECT VALUE c._id FROM c WHERE {w}");
    for v in values() {
        if v == Bson::Null {
            continue;
        }
        let v = sql_lit(&v);
        out.push(sql(format!("c.v = {v}")));
        for op in ["<", "<=", ">", ">="] {
            out.push(sql(format!("c.v {op} {v}")));
        }
        // The v × g cross product skips the very long strings to keep the
        // test quick; they still sit in every compound index and get the
        // single-field cases above.
        if v.len() > 1_000 {
            continue;
        }
        for g in g_values() {
            let g = sql_lit(&g);
            out.push(sql(format!("c.v = {v} AND c.g = {g}")));
            out.push(sql(format!("c.g = {g} AND c.v > {v}")));
            out.push(sql(format!("c.g = {g} AND c.v <= {v}")));
            out.push(sql(format!("c.v = {v} AND c.g >= {g}")));
            out.push(sql(format!("c.v = {v} AND c.g < {g}")));
            out.push(sql(format!("c.v < {v} AND c.g = {g}")));
        }
    }
    out
}

fn check_against_scan<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    let (store, _dir) = make();
    let baseline = seed(store, Setup::None, true, docs());
    let filters = v_filters();
    let sqls = sql_cases();
    let want_find: Vec<_> = filters.iter().map(|f| select(&baseline, f)).collect();
    let want_sql: Vec<_> = sqls.iter().map(|q| select_sql(&baseline, q)).collect();
    let mut failures = Vec::new();
    // Build each index before the insert (write-path maintenance); for the
    // single-field index also after it (backfill). Compound backfill shares
    // the entry encoder, and skipping it halves the runtime.
    let runs = INDEXED
        .iter()
        .map(|&s| (s, true))
        .chain([(Setup::Single, false)]);
    for (setup, index_first) in runs {
        {
            let (store, _dir) = make();
            let db = seed(store, setup, index_first, docs());

            // The index must actually serve a query, or the comparison is vacuous.
            let txn = db.begin(true).unwrap();
            let probe = "SELECT VALUE c._id FROM c WHERE c.v = 'a' AND c.g = 1";
            let plan = db.collection("t").query(probe).explain(&txn).unwrap();
            txn.rollback().unwrap();
            assert!(
                plan.contains("IndexScan"),
                "{setup:?}: no index used:\n{plan}"
            );

            let mut mismatches = Vec::new();
            for (filter, want) in filters.iter().zip(&want_find) {
                let got = select(&db, filter);
                if got != *want {
                    mismatches.push(format!(
                        "{filter:?}\n  indexed: {got:?}\n  scan:    {want:?}"
                    ));
                }
            }
            for (sql, want) in sqls.iter().zip(&want_sql) {
                let got = select_sql(&db, sql);
                if got != *want {
                    mismatches.push(format!("{sql:?}\n  indexed: {got:?}\n  scan:    {want:?}"));
                }
            }
            if !mismatches.is_empty() {
                failures.push(format!(
                    "{setup:?} index_first={index_first}: {} mismatches:\n{}",
                    mismatches.len(),
                    mismatches.join("\n")
                ));
            }
            for dir in [SortDirection::Asc, SortDirection::Desc] {
                for filter in [
                    doc! {},
                    doc! { "v": { "$gte": -5 } },
                    doc! { "v": { "$gt": "a" } },
                ] {
                    assert_eq!(
                        sorted(&db, &filter, dir),
                        sorted(&baseline, &filter, dir),
                        "{setup:?} sort {dir:?}: {filter:?}"
                    );
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

#[test]
fn indexed_queries_match_scan_memory() {
    check_against_scan(memory);
}

#[test]
fn indexed_queries_match_scan_redb() {
    check_against_scan(redb);
}

/// Spot-check the scan's own answers, so "indexed == unindexed" can't pass by
/// both being wrong the same way.
#[test]
fn scan_answers_are_right() {
    let (store, _dir) = memory();
    let db = seed(store, Setup::Single, true, docs());
    let id = |i: usize| format!("{:?}", Bson::String(format!("d{i:02}")));
    // Match by debug form: `==` would conflate `-0.0` with `0.0`.
    let pos = |v: Bson| {
        let want = format!("{v:?}");
        values()
            .iter()
            .position(|x| format!("{x:?}") == want)
            .unwrap()
    };
    let ids = |vs: Vec<Bson>| {
        let mut out: Vec<String> = vs.into_iter().map(|v| id(pos(v))).collect();
        out.sort();
        out
    };
    // -5 at three widths are one value.
    assert_eq!(
        select(&db, &doc! { "v": -5 }).unwrap(),
        ids(vec![Bson::Int32(-5), Bson::Int64(-5), Bson::Double(-5.0)])
    );
    // -0.0 equals 0.
    assert_eq!(
        select(&db, &doc! { "v": 0 }).unwrap(),
        ids(vec![Bson::Double(-0.0), Bson::Int32(0), Bson::Double(0.0)])
    );
    assert_eq!(
        select(&db, &doc! { "v": -0.0 }).unwrap(),
        ids(vec![Bson::Double(-0.0), Bson::Int32(0), Bson::Double(0.0)])
    );
    // Empty string is a value, distinct from missing and null.
    assert_eq!(
        select(&db, &doc! { "v": "" }).unwrap(),
        ids(vec![Bson::String(String::new())])
    );
    // NUL and \x01 are ordinary bytes: no prefix confusion.
    assert_eq!(
        select(&db, &doc! { "v": "a\0" }).unwrap(),
        ids(vec![Bson::String("a\0".into())])
    );
    assert_eq!(
        select(&db, &doc! { "v": "a\x01" }).unwrap(),
        ids(vec![Bson::String("a\x01".into())])
    );
    // Strings strictly between "a" and "b": the "a…" family only.
    assert_eq!(
        select(&db, &doc! { "v": { "$gt": "a", "$lt": "b" } }).unwrap(),
        ids(vec![
            Bson::String("a\0".into()),
            Bson::String("a\0b".into()),
            Bson::String("a\x01".into()),
            Bson::String("a\x01b".into()),
            Bson::String("ab".into()),
        ])
    );
    // Numbers below zero: never strings or booleans.
    assert_eq!(
        select(&db, &doc! { "v": { "$lt": 0 } }).unwrap(),
        ids(vec![
            Bson::Int32(-5),
            Bson::Int64(-5),
            Bson::Double(-5.0),
            Bson::Double(-1.5),
            Bson::Double(-1e300),
            Bson::Int32(i32::MIN),
            Bson::Int64(i64::MIN),
            Bson::Double(f64::NEG_INFINITY),
        ])
    );
    // The two long strings are told apart.
    let long = "x".repeat(100_000);
    assert_eq!(
        select(&db, &doc! { "v": long.clone() }).unwrap(),
        ids(vec![Bson::String(long.clone())])
    );
    // Above it: its own extension, and every string starting past `x`.
    assert_eq!(
        select(&db, &doc! { "v": { "$gt": long.clone() } }).unwrap(),
        ids(vec![
            Bson::String(format!("{long}y")),
            Bson::String("é".into()),
            Bson::String("日本".into()),
            Bson::String("😀".into()),
            Bson::String("\u{FFFF}".into()),
        ])
    );
}

/// NaN equals NaN in Mongo, and nothing else. A NaN can't be an index key, so
/// the indexed plan must fall back rather than fail or miss the row.
fn check_nan<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    {
        let docs = vec![
            doc! { "_id": "nan", "v": f64::NAN, "g": 1 },
            doc! { "_id": "one", "v": 1, "g": 1 },
        ];
        let (store, _dir) = make();
        let baseline = seed(store, Setup::None, true, docs.clone());
        for setup in INDEXED {
            let (store, _dir) = make();
            let db = seed(store, setup, true, docs.clone());
            for filter in [
                doc! { "v": f64::NAN },
                doc! { "v": { "$gt": 0 } },
                doc! { "v": { "$lt": 2 } },
                doc! { "v": { "$in": [f64::NAN, 1] } },
            ] {
                assert_eq!(
                    select(&db, &filter),
                    select(&baseline, &filter),
                    "{setup:?}: {filter:?}"
                );
            }
        }
    }
}

#[test]
fn nan_matches_with_and_without_index_memory() {
    check_nan(memory);
}

#[test]
fn nan_matches_with_and_without_index_redb() {
    check_nan(redb);
}

// ── _id edge cases ──────────────────────────────────────────────

fn awkward_ids() -> Vec<Bson> {
    vec![
        Bson::String(String::new()),
        Bson::String("\0".into()),
        Bson::String("a\0b".into()),
        Bson::String("\x01".into()),
        Bson::String("a\x01b".into()),
        Bson::String("a".into()),
        Bson::String("日本😀".into()),
        Bson::String("x".repeat(10_000)),
        Bson::Int32(-1),
        Bson::Int32(7),
        Bson::Int64(7_000_000_000),
        Bson::Int64(-7_000_000_000),
        Bson::ObjectId(bson::oid::ObjectId::from_bytes([0; 12])),
        Bson::ObjectId(bson::oid::ObjectId::from_bytes([0xff; 12])),
    ]
}

/// Each `_id` is found by `_id`, by an indexed field, updated through the
/// index and deleted, with nothing left behind.
fn check_ids<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    for setup in [Setup::None, Setup::Single, Setup::VThenG] {
        let ids = awkward_ids();
        let docs: Vec<Document> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| doc! { "_id": id.clone(), "v": (i % 3) as i32, "g": "same" })
            .collect();
        let (store, _dir) = make();
        let db = seed(store, setup, true, docs);
        let all: Vec<String> = {
            let mut v: Vec<String> = ids.iter().map(|id| format!("{id:?}")).collect();
            v.sort();
            v
        };
        assert_eq!(select(&db, &doc! {}).unwrap(), all, "{setup:?}");

        for (i, id) in ids.iter().enumerate() {
            let one = vec![format!("{id:?}")];
            assert_eq!(select(&db, &doc! { "_id": id.clone() }).unwrap(), one);
            assert_eq!(
                select(&db, &doc! { "_id": { "$in": [id.clone()] } }).unwrap(),
                one
            );
            let by_v = select(&db, &doc! { "v": (i % 3) as i32, "g": "same" }).unwrap();
            assert!(by_v.contains(&one[0]), "{setup:?}: {id:?} not in {by_v:?}");
        }

        // Move every doc to a new `v` through the index, then delete them.
        let txn = db.begin(false).unwrap();
        for id in &ids {
            let r = db
                .collection("t")
                .find(doc! { "_id": id.clone() })
                .update(doc! { "$set": { "v": 99 } })
                .execute(&txn)
                .unwrap();
            assert_eq!(r.affected, 1, "{setup:?}: update {id:?}");
        }
        txn.commit().unwrap();
        assert_eq!(select(&db, &doc! { "v": 99, "g": "same" }).unwrap(), all);
        for v in 0..3 {
            assert_eq!(
                select(&db, &doc! { "v": v, "g": "same" }).unwrap(),
                Vec::<String>::new()
            );
        }

        let txn = db.begin(false).unwrap();
        for id in &ids {
            let r = db
                .collection("t")
                .find(doc! { "_id": id.clone() })
                .delete()
                .execute(&txn)
                .unwrap();
            assert_eq!(r.affected, 1, "{setup:?}: delete {id:?}");
        }
        txn.commit().unwrap();
        assert_eq!(select(&db, &doc! {}).unwrap(), Vec::<String>::new());
        assert_eq!(
            select(&db, &doc! { "v": 99, "g": "same" }).unwrap(),
            Vec::<String>::new()
        );
    }
}

#[test]
fn awkward_ids_round_trip_memory() {
    check_ids(memory);
}

#[test]
fn awkward_ids_round_trip_redb() {
    check_ids(redb);
}

/// Distinct ids of different types or numeric widths stay distinct documents
/// (`_id` 7 and 7_i64 are not the same key unless the engine says so; either
/// way, the second insert must not corrupt the first).
#[test]
fn numeric_id_widths_do_not_corrupt() {
    let (store, _dir) = memory();
    let db = seed(store, Setup::Single, true, vec![doc! { "_id": 7, "v": 1 }]);
    let txn = db.begin(false).unwrap();
    let second = db
        .collection("t")
        .insert_one(doc! { "_id": 7_i64, "v": 2 })
        .execute(&txn);
    match second {
        Ok(_) => {
            txn.commit().unwrap();
            assert_eq!(select(&db, &doc! {}).unwrap().len(), 2);
        }
        Err(DbError::DuplicateKey(_)) => {
            txn.rollback().unwrap();
            assert_eq!(select(&db, &doc! { "v": 1 }).unwrap().len(), 1);
        }
        Err(other) => panic!("unexpected error: {other:?}"),
    }
}

/// An `_id` longer than the 16-bit length its key prefix holds must be
/// rejected with a typed error, or stored and read back intact — never
/// truncated into a different key.
fn check_long_id<S: Store + Send + Sync + 'static>(make: fn() -> (S, Option<TempDir>)) {
    for setup in [Setup::None, Setup::Single] {
        let (store, _dir) = make();
        let db = seed(store, setup, true, vec![]);
        let long = "k".repeat(70_000);
        let truncated_twin = "k".repeat(70_000 - 65_536);
        let txn = db.begin(false).unwrap();
        let first = db
            .collection("t")
            .insert_one(doc! { "_id": long.clone(), "v": 1 })
            .execute(&txn);
        match first {
            Err(DbError::InvalidKey(_)) | Err(DbError::InvalidDocument(_)) => {
                txn.rollback().unwrap();
                continue;
            }
            Err(other) => panic!("{setup:?}: unexpected error {other:?}"),
            Ok(_) => {}
        }
        db.collection("t")
            .insert_one(doc! { "_id": truncated_twin.clone(), "v": 2 })
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
        assert_eq!(
            select(&db, &doc! { "_id": long.clone() }).unwrap(),
            vec![format!("{:?}", Bson::String(long.clone()))],
            "{setup:?}"
        );
        assert_eq!(select(&db, &doc! { "v": 1 }).unwrap().len(), 1, "{setup:?}");
        assert_eq!(select(&db, &doc! {}).unwrap().len(), 2, "{setup:?}");
    }
}

#[test]
fn over_long_id_is_rejected_or_intact_memory() {
    check_long_id(memory);
}

#[test]
fn over_long_id_is_rejected_or_intact_redb() {
    check_long_id(redb);
}

// ── Compound indexes and documents missing a component ───────────

/// The planner serves a query that leaves a component unconstrained from a
/// compound index (leftmost prefix, or a range on the leading field), so the
/// index must hold an entry for a document whose component is missing, null, an
/// array or a sub-document. Before issue #18 it held none, and such documents
/// silently dropped out of the result.
#[test]
fn compound_index_keeps_docs_missing_a_component() {
    let docs = vec![
        doc! { "_id": "no_g", "v": 1 },
        doc! { "_id": "null_g", "v": 2, "g": Bson::Null },
        doc! { "_id": "array_g", "v": 3, "g": [5] },
        doc! { "_id": "array_v", "v": [4], "g": 5 },
        doc! { "_id": "doc_g", "v": 6, "g": { "x": 1 } },
        doc! { "_id": "full", "v": 7, "g": 5 },
    ];
    let baseline = seed(MemoryStore::new(), Setup::None, true, docs.clone());
    let mut failures = Vec::new();
    for setup in [Setup::VThenG, Setup::GThenV] {
        let db = seed(MemoryStore::new(), setup, true, docs.clone());
        for f in [doc! { "v": { "$gt": 0 } }, doc! { "g": { "$gt": 0 } }] {
            let (got, want) = (select(&db, &f), select(&baseline, &f));
            if got != want {
                failures.push(format!("{setup:?} {f:?}: indexed {got:?}, scan {want:?}"));
            }
        }
        for q in [
            "SELECT VALUE c._id FROM c WHERE c.v = 1",
            "SELECT VALUE c._id FROM c WHERE c.v > 0",
            "SELECT VALUE c._id FROM c WHERE c.g = 5",
            "SELECT VALUE c._id FROM c WHERE c.g > 0",
        ] {
            let (got, want) = (select_sql(&db, q), select_sql(&baseline, q));
            if got != want {
                failures.push(format!("{setup:?} {q}: indexed {got:?}, scan {want:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The states a compound component takes in [`gap_docs`]: missing, null, an
/// array (holding a value other states also use), an empty array, a
/// sub-document, and plain numbers and a string.
fn gap_states() -> Vec<Option<Bson>> {
    vec![
        None,
        Some(Bson::Null),
        Some(Bson::Array(vec![Bson::Int32(5)])),
        Some(Bson::Array(Vec::new())),
        Some(Bson::Document(doc! { "x": 1 })),
        Some(Bson::Int32(1)),
        Some(Bson::Int32(5)),
        Some(Bson::Double(-1.5)),
        Some(Bson::String("a".into())),
    ]
}

/// Every pair of [`gap_states`] for `v` and `g`, one document each.
fn gap_docs() -> Vec<Document> {
    let states = gap_states();
    let mut out = Vec::new();
    for (i, v) in states.iter().enumerate() {
        for (j, g) in states.iter().enumerate() {
            let mut d = doc! { "_id": format!("v{i}g{j}") };
            if let Some(v) = v {
                d.insert("v", v.clone());
            }
            if let Some(g) = g {
                d.insert("g", g.clone());
            }
            out.push(d);
        }
    }
    out
}

/// SQL and Mongo filters over a compound index's leading component, each in
/// both component positions: equalities, ranges whose bounds sit next to where
/// null and undefined entries sort, and a constrained second component.
fn gap_queries() -> (Vec<String>, Vec<Document>) {
    let mut sqls = Vec::new();
    let mut finds = Vec::new();
    let sql = |w: String| format!("SELECT VALUE c._id FROM c WHERE {w}");
    for (f, o) in [("v", "g"), ("g", "v")] {
        for w in [
            format!("c.{f} = 1"),
            format!("c.{f} = 5"),
            format!("c.{f} = 'a'"),
            format!("c.{f} > 1"),
            format!("c.{f} >= -Infinity"),
            format!("c.{f} < 5"),
            format!("c.{f} <= -1.5"),
            format!("c.{f} < 0"),
            format!("c.{f} >= 0 AND c.{f} <= 10"),
            format!("c.{f} >= ''"),
            format!("c.{f} < 'b'"),
            format!("c.{f} > 'a'"),
            format!("c.{f} = 1 AND c.{o} = 5"),
            format!("c.{f} = 5 AND c.{o} > 0"),
            format!("c.{f} = 5 AND c.{o} < 10"),
            format!("c.{f} = 1 AND c.{o} <= -1.5"),
            format!("c.{f} = 'a' AND c.{o} >= 'a'"),
            format!("c.{f} = 1 AND c.{o} < 'z'"),
        ] {
            sqls.push(sql(w));
        }
        // A Mongo equality also matches an array holding the value, which no
        // compound entry records: it must still find `[5]`.
        finds.push(doc! { f: 5 });
        finds.push(doc! { f: 5, o: 5 });
        finds.push(doc! { f: 1, o: 5 });
        finds.push(doc! { f: { "$gt": 0 } });
        finds.push(doc! { f: { "$lt": 5 } });
        finds.push(doc! { f: 1, o: { "$gte": 1 } });
    }
    (sqls, finds)
}

/// The differences between `db` and `baseline` over [`gap_queries`].
fn gap_mismatches<S: Store, B: Store>(db: &Database<S>, baseline: &Database<B>) -> Vec<String> {
    let (sqls, finds) = gap_queries();
    let mut out = Vec::new();
    for q in &sqls {
        let (got, want) = (select_sql(db, q), select_sql(baseline, q));
        if got != want {
            out.push(format!("{q}\n  indexed: {got:?}\n  scan:    {want:?}"));
        }
    }
    for f in &finds {
        let (got, want) = (select(db, f), select(baseline, f));
        if got != want {
            out.push(format!("{f:?}\n  indexed: {got:?}\n  scan:    {want:?}"));
        }
    }
    out
}

/// Every document has an entry in every compound index, so a query served from
/// it returns what a scan does, whichever component is missing, null, an array
/// or a sub-document, in either position, whether the index was built before
/// the insert (write path) or after it (backfill).
#[test]
fn compound_index_with_missing_null_and_nonscalar_components_matches_scan() {
    let baseline = seed(MemoryStore::new(), Setup::None, true, gap_docs());
    let mut failures = Vec::new();
    for setup in [Setup::VThenG, Setup::GThenV] {
        for index_first in [true, false] {
            let db = seed(MemoryStore::new(), setup, index_first, gap_docs());
            // The compound index must serve a leading-component query, or the
            // comparison is vacuous.
            let lead = if setup == Setup::VThenG { "v" } else { "g" };
            let txn = db.begin(true).unwrap();
            let plan = db
                .collection("t")
                .query(&format!("SELECT VALUE c._id FROM c WHERE c.{lead} > 1"))
                .explain(&txn)
                .unwrap();
            txn.rollback().unwrap();
            assert!(plan.contains("CompoundIndexScan"), "{setup:?}:\n{plan}");
            let report = db.verify(slate_db::DEFAULT_CF, "t").unwrap();
            assert!(
                report.ok(),
                "{setup:?} index_first={index_first}: {report:?}"
            );
            for m in gap_mismatches(&db, &baseline) {
                failures.push(format!("{setup:?} index_first={index_first}: {m}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Index maintenance keeps the compound entry right as an update moves a
/// component between present, missing, null, an array and a sub-document, and
/// back to present.
#[test]
fn compound_index_follows_updates_through_missing_and_null() {
    let updates: Vec<Document> = vec![
        doc! { "$unset": { "g": "" } },
        doc! { "$set": { "g": Bson::Null } },
        doc! { "$set": { "g": [5] } },
        doc! { "$set": { "g": { "x": 1 } } },
        doc! { "$set": { "g": 5 } },
        doc! { "$unset": { "v": "" } },
        doc! { "$set": { "v": Bson::Null } },
        doc! { "$set": { "v": [1] } },
        doc! { "$set": { "v": 1 } },
        doc! { "$unset": { "v": "", "g": "" } },
        doc! { "$set": { "v": 5, "g": 1 } },
    ];
    let start = || {
        vec![
            doc! { "_id": "x", "v": 1, "g": 5 },
            doc! { "_id": "y", "v": 1, "g": 1 },
            doc! { "_id": "z", "v": 5, "g": 5 },
        ]
    };
    let apply = |db: &Database<MemoryStore>, update: &Document| {
        let txn = db.begin(false).unwrap();
        db.collection("t")
            .find(doc! { "_id": "x" })
            .update(update.clone())
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
    };
    let baseline = seed(MemoryStore::new(), Setup::None, true, start());
    let indexed: Vec<(Setup, Database<MemoryStore>)> = [Setup::VThenG, Setup::GThenV]
        .into_iter()
        .map(|s| (s, seed(MemoryStore::new(), s, true, start())))
        .collect();
    let mut failures = Vec::new();
    for update in &updates {
        apply(&baseline, update);
        for (setup, db) in &indexed {
            apply(db, update);
            let report = db.verify(slate_db::DEFAULT_CF, "t").unwrap();
            assert!(report.ok(), "{setup:?} after {update:?}: {report:?}");
            for m in gap_mismatches(db, &baseline) {
                failures.push(format!("{setup:?} after {update:?}: {m}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
