//! A query can't overflow the stack, which would abort the whole process: a
//! long list or `AND`/`OR` chain runs whatever its length, and nesting beyond
//! `slate_ast::MAX_QUERY_DEPTH` is a normal error.
//!
//! Each test runs on a thread with a 2 MB stack, the default for Rust threads
//! and tokio's blocking pool. A regression aborts the test process instead of
//! failing one test.

use bson::{Bson, Document, RawDocumentBuf, doc, rawdoc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, DbError, SortDirection};
use slate_store::MemoryStore;

/// Values per list, and links per chain.
const LONG: usize = 20_000;

fn on_small_stack(test: impl FnOnce() + Send + 'static) {
    let run = std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(test)
        .unwrap()
        .join();
    if let Err(panic) = run {
        std::panic::resume_unwind(panic);
    }
}

/// `one` holds a scalar, `many` an array, `null` a null and `none` no `f`.
/// `n` is unique per document.
fn seed(indexes: &[&str]) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    for field in indexes {
        db.collection("t")
            .indexes()
            .create(*field, IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    db.collection("t")
        .insert_many(vec![
            doc! { "_id": "one", "f": "v7", "n": 1 },
            doc! { "_id": "many", "f": ["x", "v9"], "n": 2 },
            doc! { "_id": "null", "f": Bson::Null, "n": 3 },
            doc! { "_id": "none", "n": 4 },
            doc! { "_id": "other", "f": "x", "n": 5 },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

/// `v0`, `v1`, … : `LONG` values, of which the seed holds `v7` and `v9`.
fn values() -> Vec<Bson> {
    (0..LONG).map(|i| Bson::String(format!("v{i}"))).collect()
}

fn find(db: &Database<MemoryStore>, filter: Document) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    let mut ids: Vec<String> = db
        .collection("t")
        .find(filter)
        .iter::<Document>(&txn)
        .unwrap()
        .map(|d| d.unwrap().get_str("_id").unwrap().to_string())
        .collect();
    ids.sort();
    ids
}

fn sql(db: &Database<MemoryStore>, predicate: &str) -> Result<Vec<String>, DbError> {
    let txn = db.begin(true).unwrap();
    let query = format!("SELECT VALUE c._id FROM c WHERE {predicate}");
    let mut ids = Vec::new();
    for id in db.collection("t").query(&query).iter_raw(&txn)? {
        match id? {
            bson::RawBson::String(id) => ids.push(id),
            other => panic!("expected a string id, got {other:?}"),
        }
    }
    ids.sort();
    Ok(ids)
}

fn join(sep: &str, part: impl Fn(usize) -> String) -> String {
    (0..LONG).map(part).collect::<Vec<_>>().join(sep)
}

// ── Long lists and chains ───────────────────────────────────────

#[test]
fn long_in_list_on_the_primary_key() {
    on_small_stack(|| {
        let mut ids = values();
        ids.push("one".into());
        ids.insert(0, "none".into());
        assert_eq!(
            find(&seed(&[]), doc! { "_id": { "$in": ids } }),
            ["none", "one"]
        );
    });
}

#[test]
fn long_in_and_nin_lists_split_the_collection() {
    // Without an index, and with a scalar and an element index: the same rows.
    for indexes in [&[][..], &["f"], &["f", "f.[]"]] {
        on_small_stack(move || {
            let db = seed(indexes);
            let mut list = values();
            assert_eq!(find(&db, doc! { "f": { "$in": &list } }), ["many", "one"]);
            assert_eq!(
                find(&db, doc! { "f": { "$nin": &list } }),
                ["none", "null", "other"]
            );
            // A null in the list also matches the missing field.
            list.push(Bson::Null);
            assert_eq!(
                find(&db, doc! { "f": { "$in": &list } }),
                ["many", "none", "null", "one"]
            );
            assert_eq!(find(&db, doc! { "f": { "$nin": &list } }), ["other"]);
        });
    }
}

#[test]
fn empty_lists() {
    let db = seed(&[]);
    assert!(find(&db, doc! { "f": { "$in": [] } }).is_empty());
    assert_eq!(find(&db, doc! { "f": { "$nin": [] } }).len(), 5);
}

#[test]
fn long_in_list_on_an_indexed_field_uses_the_index() {
    on_small_stack(|| {
        let db = seed(&["n"]);
        let filter = |len: usize| doc! { "n": { "$in": (2..2 + len as i32).collect::<Vec<_>>() } };
        assert_eq!(find(&db, filter(LONG)), ["many", "none", "null", "other"]);

        let txn = db.begin(true).unwrap();
        let t = db.collection("t");
        for len in [2, 3, 4, 5, LONG] {
            let plan = t.find(filter(len)).explain(&txn).unwrap();
            assert_eq!(plan.matches("IndexMerge OR").count(), len - 1, "{len}");
            assert_eq!(plan.matches("IndexScan").count(), len, "{len}");
        }
        let long = t.find(filter(LONG));
        assert!(long.analyze(&txn).unwrap().contains("IndexMerge OR"));
    });
}

#[test]
fn long_in_list_selects_the_documents_to_write() {
    on_small_stack(|| {
        let db = seed(&[]);
        let txn = db.begin(false).unwrap();
        let t = db.collection("t");
        let matching = || t.find(doc! { "f": { "$in": values() } });
        let updated = matching().update(doc! { "$set": { "hit": true } });
        assert_eq!(updated.execute(&txn).unwrap().affected, 2);
        assert_eq!(matching().delete().execute(&txn).unwrap().affected, 2);
        txn.commit().unwrap();
        assert_eq!(find(&db, doc! {}), ["none", "null", "other"]);
    });
}

#[test]
fn long_in_list_in_distinct_and_logical_filters() {
    on_small_stack(|| {
        let db = seed(&[]);
        let txn = db.begin(true).unwrap();
        let distinct = db
            .collection("t")
            .find(doc! { "f": { "$in": values() } })
            .distinct("n")
            .iter_raw(&txn)
            .unwrap()
            .count();
        assert_eq!(distinct, 2);

        let each = |op: &str| -> Vec<Document> {
            values()
                .into_iter()
                .map(|v| doc! { "f": { op: v } })
                .collect()
        };
        assert_eq!(find(&db, doc! { "$or": each("$eq") }), ["many", "one"]);
        assert_eq!(
            find(&db, doc! { "$and": each("$ne") }),
            ["none", "null", "other"]
        );
    });
}

#[test]
fn long_sql_in_or_and_chains() {
    for indexes in [&[][..], &["f"]] {
        on_small_stack(move || {
            let db = seed(indexes);
            let list = join(", ", |i| format!("'v{i}'"));
            assert_eq!(sql(&db, &format!("c.f IN ({list})")).unwrap(), ["one"]);
            // `=` with a missing field is undefined, and so is its negation.
            assert_eq!(
                sql(&db, &format!("c.f NOT IN ({list})")).unwrap(),
                ["many", "null", "other"]
            );
            let any = join(" OR ", |i| format!("c.f = 'v{i}'"));
            assert_eq!(sql(&db, &any).unwrap(), ["one"]);
            let all = join(" AND ", |i| format!("c.f != 'v{i}'"));
            assert_eq!(sql(&db, &all).unwrap(), ["many", "null", "other"]);
            // Every conjunct is sargable, so index selection sees them all.
            let bounds = join(" AND ", |i| format!("c.f > 'a{i}'"));
            assert_eq!(sql(&db, &bounds).unwrap(), ["one", "other"]);
        });
    }
}

// ── Nesting ─────────────────────────────────────────────────────

fn assert_too_deep<T: std::fmt::Debug>(result: Result<T, DbError>, what: &str) {
    match result {
        Err(DbError::InvalidQuery(message)) => {
            assert!(message.contains("levels deep"), "{what}: {message}")
        }
        other => panic!("{what}: expected a nesting error, got {other:?}"),
    }
}

/// Every way SQL text nests: accepted at the deepest level the limit allows and
/// rejected beyond it, never overflowing.
#[test]
fn nested_sql_is_limited() {
    // (name, opening text, innermost expression, closing text)
    let forms = [
        ("parentheses", "(", "c.n = 1", ")"),
        ("NOT", "NOT ", "(c.n = 1)", ""),
        ("negation", "- ", "c.n", ""),
        ("addition", "0 + ", "c.n", ""),
        ("multiplication", "1 * ", "c.n", ""),
        ("member access", "", "c", ".n"),
        ("index", "", "c", "[0]"),
        ("nested index", "c.n[", "0", "]"),
        ("coalesce", "c.z ?? ", "true", ""),
        ("function", "ABS(", "c.n", ")"),
        ("array", "[", "1", "]"),
        ("object", "{a: ", "1", "}"),
        ("IN operand", "1 IN (", "1", ")"),
        ("BETWEEN bound", "1 BETWEEN (", "1", ") AND 2"),
        ("comparison", "true = (", "true", ")"),
        ("AND in OR", "false OR (true AND (", "true", "))"),
        ("scalar subquery", "(SELECT VALUE ", "1", " FROM c)"),
        ("EXISTS", "EXISTS(SELECT VALUE c FROM c WHERE ", "true", ")"),
        (
            "FROM subquery",
            "EXISTS(SELECT VALUE t FROM t IN ARRAY(SELECT VALUE ",
            "1",
            " FROM c))",
        ),
    ];
    for (name, open, inner, close) in forms {
        on_small_stack(move || {
            let db = seed(&["n"]);
            let nest = |n: usize| format!("{}{inner}{}", open.repeat(n), close.repeat(n));
            let accepted = (1..=64)
                .take_while(|n| {
                    slate_sql::parse(&format!("SELECT VALUE 1 FROM c WHERE {}", nest(*n))).is_ok()
                })
                .count();
            assert!(accepted >= 10, "{name}: only {accepted} levels accepted");
            sql(&db, &nest(accepted)).unwrap_or_else(|e| panic!("{name}: {e}"));
            let txn = db.begin(true).unwrap();
            let query = format!("SELECT VALUE c FROM c WHERE {}", nest(accepted));
            let t = db.collection("t");
            t.query(&query).explain(&txn).unwrap();
            t.query(&query).analyze(&txn).unwrap();
            for n in [accepted + 1, 100, LONG] {
                assert_too_deep(sql(&db, &nest(n)), name);
            }
        });
    }
}

/// Joins, sibling subqueries and a `FROM` path nest plan nodes, not expressions.
#[test]
fn stacked_plan_operators_are_limited() {
    on_small_stack(|| {
        let db = seed(&[]);
        let txn = db.begin(true).unwrap();
        let run = |query: String| {
            let rows = db.collection("t").query(&query).iter_raw(&txn)?;
            rows.map(|r| r.map(drop)).collect::<Result<Vec<_>, _>>()
        };
        let joins = |n: usize| {
            let joins: String = (0..n).map(|i| format!(" JOIN j{i} IN [1]")).collect();
            format!("SELECT VALUE c.n FROM c{joins}")
        };
        assert_eq!(run(joins(60)).unwrap().len(), 5);
        assert_too_deep(run(joins(LONG)), "joins");

        let exists = |n: usize| {
            let term = "EXISTS(SELECT VALUE t FROM t IN c.f)";
            format!(
                "SELECT VALUE c.n FROM c WHERE {}",
                vec![term; n].join(" OR ")
            )
        };
        assert_eq!(run(exists(50)).unwrap().len(), 1);
        assert_too_deep(run(exists(LONG)), "sibling subqueries");

        let subroot = |n: usize| format!("SELECT VALUE e FROM c{} e", ".n".repeat(n));
        assert_eq!(run(subroot(1)).unwrap().len(), 5);
        assert_too_deep(run(subroot(LONG)), "FROM path");
    });
}

/// `??`, `BETWEEN` and `IN` repeat their left operand, so nesting them on that
/// side doubles the query at every level: a short text would exhaust memory.
#[test]
fn nested_operand_duplication_is_limited() {
    on_small_stack(|| {
        let db = seed(&[]);
        for suffix in [" ?? 1)", " BETWEEN 0 AND 1)", " IN (1, 2))"] {
            let nest = |n: usize| format!("{}c.n{}", "(".repeat(n), suffix.repeat(n));
            sql(&db, &nest(8)).unwrap();
            let err = sql(&db, &nest(30)).unwrap_err().to_string();
            assert!(err.contains("too complex"), "{suffix}: {err}");
        }
    });
}

#[test]
fn nested_find_requests_are_limited() {
    on_small_stack(|| {
        let db = seed(&[]);
        let txn = db.begin(false).unwrap();
        let t = db.collection("t");
        let run = |filter: RawDocumentBuf| t.find(filter).iter_raw(&txn).map(|rows| rows.count());

        let logical = |n: usize| {
            (0..n).fold(rawdoc! { "n": 1 }, |inner, i| {
                let op = if i % 2 == 0 { "$and" } else { "$or" };
                let mut filter = RawDocumentBuf::new();
                let operands = bson::rawbson!([inner, { "f": "v7" }]);
                filter.append(bson::raw::CString::try_from(op).unwrap(), operands);
                filter
            })
        };
        assert_eq!(run(logical(50)).unwrap(), 1);
        for n in [64, 100, 2_000] {
            assert_too_deep(run(logical(n)), "$and/$or");
        }

        let path = |n: usize| vec!["n"; n].join(".");
        let by_path = |n: usize| doc! { path(n): 1 };
        assert_eq!(t.find(by_path(60)).iter_raw(&txn).unwrap().count(), 0);
        let deep = path(LONG);
        assert_too_deep(
            t.find(by_path(LONG)).iter_raw(&txn).map(drop),
            "filter path",
        );
        let sorted = t.find(doc! {}).sort(&deep, SortDirection::Asc);
        assert_too_deep(sorted.iter_raw(&txn).map(drop), "sort path");
        let projected = t.find(doc! {}).project([deep.clone()]);
        assert_too_deep(projected.iter_raw(&txn).map(drop), "projected path");

        for update in [
            doc! { &deep: 1 },
            doc! { "$set": { &deep: 1 } },
            doc! { "$unset": { &deep: 1 } },
            doc! { "$inc": { &deep: 1 } },
            doc! { "$push": { &deep: 1 } },
            doc! { "$rename": { &deep: "a" } },
            doc! { "$rename": { "a": &deep } },
        ] {
            assert_too_deep(t.find(doc! {}).update(update).execute(&txn), "update path");
        }
        // The deepest accepted projection, sort and update still run.
        assert_eq!(
            t.find(doc! {})
                .project([path(30)])
                .iter_raw(&txn)
                .unwrap()
                .count(),
            5
        );
        let sorted = t.find(doc! {}).sort(&path(60), SortDirection::Asc);
        assert_eq!(sorted.iter_raw(&txn).unwrap().count(), 5);
        let update = doc! { "$inc": { format!("deep.{}", path(63)): 1 } };
        assert_eq!(
            t.find(doc! {})
                .update(update)
                .execute(&txn)
                .unwrap()
                .affected,
            5
        );
    });
}
