//! User-defined functions in the positions that used to interpret instead of
//! compiling: `ORDER BY` keys, `GROUP BY` keys, aggregate arguments and the
//! `JOIN … IN` (unwind) source. Each now compiles its expressions once per
//! node execution, exactly like `WHERE` / `SELECT`, so a bound UDF works there
//! and the error behaviour matches `WHERE`:
//!
//! - an unbound `udf.NAME` is a plan error (so `EXPLAIN` fails too);
//! - a bound name whose native function is not registered errors only when a
//!   row is evaluated (an empty collection succeeds);
//! - a panicking UDF fails the query with an error.

use std::collections::BTreeMap;

use bson::{Bson, Document, doc};
use serde::de::DeserializeOwned;
use slate_db::v2::UdfFunction;
use slate_db::{Database, DatabaseBuilder, DbError, UdfError, Value};
use slate_store::MemoryStore;

const PEOPLE: &str = "people";
const EMPTY: &str = "empty";

fn number(name: &str, args: &[Value]) -> Result<f64, UdfError> {
    match args.first().and_then(Value::as_bson) {
        Some(Bson::Int32(i)) => Ok(f64::from(*i)),
        Some(Bson::Int64(i)) => Ok(*i as f64),
        Some(Bson::Double(d)) => Ok(*d),
        _ => Err(UdfError::InvalidArgument {
            name: name.to_string(),
            message: "expected a number".to_string(),
        }),
    }
}

/// `neg(x)` = `-x`, as a double.
fn neg(args: &[Value]) -> Result<Value, UdfError> {
    Ok(Value::defined(-number("neg", args)?))
}

/// `bucket(x)` = `"young"` below 40, else `"old"`.
fn bucket(args: &[Value]) -> Result<Value, UdfError> {
    let label = if number("bucket", args)? < 40.0 {
        "young"
    } else {
        "old"
    };
    Ok(Value::defined(label))
}

/// `pair(x)` = `[x, 2x]`, as doubles.
fn pair(args: &[Value]) -> Result<Value, UdfError> {
    let n = number("pair", args)?;
    Ok(Value::defined(vec![Bson::Double(n), Bson::Double(n * 2.0)]))
}

/// `ident(x)` = `x`, unchanged.
fn ident(args: &[Value]) -> Result<Value, UdfError> {
    Ok(args.first().cloned().unwrap_or(Value::Undefined))
}

/// Always panics; the call boundary must turn that into an error.
fn boom(_: &[Value]) -> Result<Value, UdfError> {
    panic!("kaboom")
}

/// A database with `neg`, `bucket`, `pair`, `ident` and `boom` registered and bound on
/// both collections, plus `ghost` bound to a native function that is never
/// registered. `people` holds four documents; `empty` holds none.
fn seeded() -> Database<MemoryStore> {
    let db = DatabaseBuilder::new()
        .with_udf("neg", neg)
        .with_udf("bucket", bucket)
        .with_udf("pair", pair)
        .with_udf("ident", ident)
        .with_udf("boom", boom)
        .open(MemoryStore::new())
        .unwrap();
    let txn = db.begin(false).unwrap();
    for collection in [PEOPLE, EMPTY] {
        db.collections().create(collection).execute(&txn).unwrap();
        let handle = db.collection(collection);
        let functions = handle.functions();
        for name in ["neg", "bucket", "pair", "ident", "boom"] {
            functions
                .create(name, UdfFunction::from_name(name))
                .execute(&txn)
                .unwrap();
        }
        functions
            .create("ghost", UdfFunction::from_name("not_registered"))
            .execute(&txn)
            .unwrap();
    }
    db.collection(PEOPLE)
        .insert_many(vec![
            doc! { "_id": "1", "name": "ada", "age": 36, "tags": ["x", "y"] },
            doc! { "_id": "2", "name": "alan", "age": 41, "tags": ["z"] },
            doc! { "_id": "3", "name": "grace", "age": 44, "tags": [] },
            doc! { "_id": "4", "name": "edsger", "age": 29, "tags": ["w"] },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn try_query<T: DeserializeOwned>(
    db: &Database<MemoryStore>,
    collection: &str,
    sql: &str,
) -> Result<Vec<T>, DbError> {
    let txn = db.begin(true).unwrap();
    let out = db
        .collection(collection)
        .query(sql)
        .iter::<T>(&txn)?
        .collect::<Result<Vec<T>, _>>();
    txn.rollback().unwrap();
    out
}

fn query<T: DeserializeOwned>(db: &Database<MemoryStore>, sql: &str) -> Vec<T> {
    try_query(db, PEOPLE, sql).unwrap()
}

fn query_err(db: &Database<MemoryStore>, collection: &str, sql: &str) -> String {
    match try_query::<Bson>(db, collection, sql) {
        Ok(rows) => panic!("expected `{sql}` to fail, got {rows:?}"),
        Err(e) => e.to_string(),
    }
}

fn explain(db: &Database<MemoryStore>, sql: &str) -> Result<String, DbError> {
    let txn = db.begin(true).unwrap();
    let out = db.collection(PEOPLE).query(sql).explain(&txn);
    txn.rollback().unwrap();
    out
}

// ── A bound, registered UDF works in each position ──────────────

#[test]
fn order_by_udf_matches_sorting_on_the_selected_value() {
    let db = seeded();
    let sorted: Vec<String> = query(&db, "SELECT VALUE c.name FROM c ORDER BY udf.neg(c.age)");

    // The same key computed in SELECT, then sorted here.
    let mut keyed: Vec<Document> = query(&db, "SELECT c.name, udf.neg(c.age) AS k FROM c");
    keyed.sort_by(|a, b| {
        a.get_f64("k")
            .unwrap()
            .partial_cmp(&b.get_f64("k").unwrap())
            .unwrap()
    });
    let expected: Vec<String> = keyed
        .iter()
        .map(|d| d.get_str("name").unwrap().to_string())
        .collect();

    assert_eq!(sorted, expected);
    assert_eq!(sorted, vec!["grace", "alan", "ada", "edsger"]);
}

#[test]
fn order_by_udf_descending_and_over_a_join_environment() {
    let db = seeded();
    assert_eq!(
        query::<String>(
            &db,
            "SELECT VALUE c.name FROM c ORDER BY udf.neg(c.age) DESC"
        ),
        vec!["edsger", "ada", "alan", "grace"]
    );
    // Over a JOIN the sort reads multi-binding environment rows (`c` and `t`).
    assert_eq!(
        query::<String>(
            &db,
            "SELECT VALUE t FROM c JOIN t IN c.tags ORDER BY udf.neg(c.age), t"
        ),
        vec!["z", "x", "y", "w"]
    );
}

#[test]
fn group_by_udf_matches_grouping_on_the_selected_value() {
    let db = seeded();
    let mut grouped: Vec<Document> = query(
        &db,
        "SELECT udf.bucket(c.age) AS b, COUNT(1) AS n FROM c GROUP BY udf.bucket(c.age)",
    );
    grouped.sort_by(|a, b| a.get_str("b").unwrap().cmp(b.get_str("b").unwrap()));

    // The same key computed in SELECT, then counted here.
    let mut expected: BTreeMap<String, i64> = BTreeMap::new();
    for b in query::<String>(&db, "SELECT VALUE udf.bucket(c.age) FROM c") {
        *expected.entry(b).or_default() += 1;
    }
    let expected: Vec<Document> = expected
        .into_iter()
        .map(|(b, n)| doc! { "b": b, "n": n })
        .collect();

    assert_eq!(grouped, expected);
    assert_eq!(
        grouped,
        vec![
            doc! { "b": "old", "n": 2_i64 },
            doc! { "b": "young", "n": 2_i64 }
        ]
    );
}

#[test]
fn aggregate_argument_udf_matches_aggregating_the_selected_value() {
    let db = seeded();
    let total: Vec<f64> = query(&db, "SELECT VALUE SUM(udf.neg(c.age)) FROM c");
    let selected: Vec<f64> = query(&db, "SELECT VALUE udf.neg(c.age) FROM c");
    assert_eq!(total, vec![selected.iter().sum::<f64>()]);
    assert_eq!(total, vec![-150.0]);

    // A UDF argument inside a grouped aggregate, keyed by a UDF too.
    let mut grouped: Vec<Document> = query(
        &db,
        "SELECT udf.bucket(c.age) AS b, MIN(udf.neg(c.age)) AS m FROM c \
         GROUP BY udf.bucket(c.age)",
    );
    grouped.sort_by(|a, b| a.get_str("b").unwrap().cmp(b.get_str("b").unwrap()));
    assert_eq!(
        grouped,
        vec![
            doc! { "b": "old", "m": -44.0 },
            doc! { "b": "young", "m": -36.0 },
        ]
    );
}

#[test]
fn unwind_udf_matches_unwinding_the_selected_value() {
    let db = seeded();
    let mut unwound: Vec<f64> = query(&db, "SELECT VALUE t FROM c JOIN t IN udf.pair(c.age)");

    // The same array computed in SELECT, then flattened here.
    let mut expected: Vec<f64> = query::<Vec<f64>>(&db, "SELECT VALUE udf.pair(c.age) FROM c")
        .into_iter()
        .flatten()
        .collect();

    unwound.sort_by(|a, b| a.partial_cmp(b).unwrap());
    expected.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(unwound, expected);
    assert_eq!(unwound.len(), 8);
}

// ── Unbound: a plan error, and EXPLAIN fails ────────────────────

const UNBOUND: [&str; 4] = [
    "SELECT VALUE c.name FROM c ORDER BY udf.nope(c.age)",
    "SELECT COUNT(1) AS n FROM c GROUP BY udf.nope(c.age)",
    "SELECT VALUE SUM(udf.nope(c.age)) FROM c",
    "SELECT VALUE t FROM c JOIN t IN udf.nope(c.age)",
];

#[test]
fn unbound_udf_is_a_plan_error_in_every_position() {
    let db = seeded();
    for sql in UNBOUND {
        let err = query_err(&db, PEOPLE, sql);
        assert!(err.contains("not bound"), "{sql}: {err}");
        // Plan-time, so even an empty collection rejects it.
        let err = query_err(&db, EMPTY, sql);
        assert!(err.contains("not bound"), "{sql} (empty): {err}");
        let err = explain(&db, sql).expect_err(sql).to_string();
        assert!(err.contains("not bound"), "{sql} (explain): {err}");
    }
}

// ── Bound but unregistered: a per-row error, as in WHERE ────────

const UNREGISTERED: [&str; 5] = [
    "SELECT VALUE c.name FROM c WHERE udf.ghost(c.age) > 0",
    "SELECT VALUE c.name FROM c ORDER BY udf.ghost(c.age)",
    "SELECT COUNT(1) AS n FROM c GROUP BY udf.ghost(c.age)",
    "SELECT VALUE SUM(udf.ghost(c.age)) FROM c",
    "SELECT VALUE t FROM c JOIN t IN udf.ghost(c.age)",
];

#[test]
fn unregistered_udf_errors_only_when_a_row_is_evaluated() {
    let db = seeded();
    for sql in UNREGISTERED {
        let err = query_err(&db, PEOPLE, sql);
        assert!(
            err.contains("not registered") && err.contains("not_registered"),
            "{sql}: {err}"
        );
        // No rows → nothing evaluated → no error, exactly as in WHERE.
        assert!(
            try_query::<Bson>(&db, EMPTY, sql).is_ok(),
            "{sql} should succeed on an empty collection"
        );
        // Planning (and so EXPLAIN) doesn't check registration.
        assert!(explain(&db, sql).is_ok(), "{sql}: EXPLAIN should succeed");
    }
}

// ── A panicking UDF fails the query ─────────────────────────────

#[test]
fn panicking_udf_is_an_error_in_every_position() {
    let db = seeded();
    // The "thread panicked" lines on stderr are expected.
    for sql in [
        "SELECT VALUE c.name FROM c ORDER BY udf.boom(c.age)",
        "SELECT COUNT(1) AS n FROM c GROUP BY udf.boom(c.age)",
        "SELECT VALUE SUM(udf.boom(c.age)) FROM c",
        "SELECT VALUE t FROM c JOIN t IN udf.boom(c.age)",
    ] {
        let err = query_err(&db, PEOPLE, sql);
        assert!(err.contains("udf.boom panicked"), "{sql}: {err}");
    }
}

// ── UDFs over grouped values (aggregates and group keys) ────────

/// Run `udf_sql` and `builtin_sql` and assert they agree. Results are read as
/// `f64` so an integer builtin and a double UDF compare by value.
fn assert_same_f64s(db: &Database<MemoryStore>, udf_sql: &str, builtin_sql: &str) -> Vec<f64> {
    let got: Vec<f64> = query(db, udf_sql);
    let want: Vec<f64> = query(db, builtin_sql);
    assert_eq!(got, want, "`{udf_sql}` vs `{builtin_sql}`");
    got
}

#[test]
fn udf_over_an_aggregate_in_select_having_and_order_by() {
    let db = seeded();
    assert_eq!(
        assert_same_f64s(
            &db,
            "SELECT VALUE udf.neg(COUNT(1)) FROM c",
            "SELECT VALUE -COUNT(1) FROM c",
        ),
        vec![-4.0]
    );
    // Tag counts: 2, 1, 0, 1 → groups {0: 1, 1: 2, 2: 1}.
    assert_eq!(
        assert_same_f64s(
            &db,
            "SELECT VALUE ARRAY_LENGTH(c.tags) FROM c GROUP BY ARRAY_LENGTH(c.tags) \
             HAVING udf.neg(COUNT(1)) < -1",
            "SELECT VALUE ARRAY_LENGTH(c.tags) FROM c GROUP BY ARRAY_LENGTH(c.tags) \
             HAVING -COUNT(1) < -1",
        ),
        vec![1.0]
    );
    assert_eq!(
        assert_same_f64s(
            &db,
            "SELECT VALUE ARRAY_LENGTH(c.tags) FROM c GROUP BY ARRAY_LENGTH(c.tags) \
             ORDER BY udf.neg(COUNT(1)), ARRAY_LENGTH(c.tags)",
            "SELECT VALUE ARRAY_LENGTH(c.tags) FROM c GROUP BY ARRAY_LENGTH(c.tags) \
             ORDER BY -COUNT(1), ARRAY_LENGTH(c.tags)",
        ),
        vec![1.0, 0.0, 2.0]
    );
}

#[test]
fn udf_over_a_group_key_in_select_having_and_order_by() {
    let db = seeded();
    let mut selected = assert_same_f64s(
        &db,
        "SELECT VALUE udf.neg(c.age) FROM c GROUP BY c.age",
        "SELECT VALUE -c.age FROM c GROUP BY c.age",
    );
    selected.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(selected, vec![-44.0, -41.0, -36.0, -29.0]);

    let mut having = assert_same_f64s(
        &db,
        "SELECT VALUE c.age FROM c GROUP BY c.age HAVING udf.neg(c.age) < -40",
        "SELECT VALUE c.age FROM c GROUP BY c.age HAVING -c.age < -40",
    );
    having.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(having, vec![41.0, 44.0]);

    assert_eq!(
        assert_same_f64s(
            &db,
            "SELECT VALUE c.age FROM c GROUP BY c.age ORDER BY udf.neg(c.age)",
            "SELECT VALUE c.age FROM c GROUP BY c.age ORDER BY -c.age",
        ),
        vec![44.0, 41.0, 36.0, 29.0]
    );
}

#[test]
fn group_by_over_a_join_with_udf_key_and_argument() {
    let db = seeded();
    let mut grouped: Vec<Document> = query(
        &db,
        "SELECT udf.bucket(c.age) AS b, COUNT(1) AS n, SUM(udf.neg(c.age)) AS s \
         FROM c JOIN t IN c.tags GROUP BY udf.bucket(c.age)",
    );
    grouped.sort_by(|a, b| a.get_str("b").unwrap().cmp(b.get_str("b").unwrap()));

    // The same key and argument computed per joined row in SELECT, folded here.
    let mut expected: BTreeMap<String, (i64, f64)> = BTreeMap::new();
    for row in query::<Document>(
        &db,
        "SELECT udf.bucket(c.age) AS b, udf.neg(c.age) AS v FROM c JOIN t IN c.tags",
    ) {
        let entry = expected
            .entry(row.get_str("b").unwrap().to_string())
            .or_default();
        entry.0 += 1;
        entry.1 += row.get_f64("v").unwrap();
    }
    let expected: Vec<Document> = expected
        .into_iter()
        .map(|(b, (n, s))| doc! { "b": b, "n": n, "s": s })
        .collect();

    assert_eq!(grouped, expected);
    assert_eq!(
        grouped,
        vec![
            doc! { "b": "old", "n": 1_i64, "s": -41.0 },
            doc! { "b": "young", "n": 3_i64, "s": -101.0 },
        ]
    );
}

#[test]
fn from_in_over_a_udf_array() {
    let db = seeded();
    // `FROM x IN …` iterates an array of the correlated outer row, so it lives
    // in a subquery; unwinding `udf.pair` there matches the array itself.
    let got: Vec<Vec<f64>> = query(
        &db,
        "SELECT VALUE ARRAY(SELECT VALUE x FROM x IN udf.pair(c.age)) FROM c ORDER BY c.age",
    );
    let want: Vec<Vec<f64>> = query(&db, "SELECT VALUE udf.pair(c.age) FROM c ORDER BY c.age");
    assert_eq!(got, want);
    assert_eq!(got.len(), 4);
    assert_same_f64s(
        &db,
        "SELECT VALUE (SELECT VALUE SUM(x) FROM x IN udf.pair(c.age)) FROM c ORDER BY c.age",
        "SELECT VALUE c.age * 3.0 FROM c ORDER BY c.age",
    );
}

#[test]
fn udf_arguments_are_lowered_like_builtin_arguments() {
    let db = seeded();
    // A subquery inside a UDF argument is extracted like any other.
    assert_same_f64s(
        &db,
        "SELECT VALUE udf.neg((SELECT VALUE COUNT(1) FROM t IN c.tags)) FROM c ORDER BY c.age",
        "SELECT VALUE -(SELECT VALUE COUNT(1) FROM t IN c.tags) FROM c ORDER BY c.age",
    );
    // DOCUMENTID inside a UDF argument is desugared to the primary key.
    let mut ids: Vec<String> = query(&db, "SELECT VALUE udf.ident(DOCUMENTID(c)) FROM c");
    ids.sort();
    assert_eq!(ids, vec!["1", "2", "3", "4"]);
}
