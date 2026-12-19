//! `Collection::query` — the CosmosDB-style SQL surface. SQL shares the v2
//! stack with `find` (same AST, planner, executor), so these also pin that the
//! two surfaces agree.

use bson::{Document, doc, rawdoc};
use slate_db::{Database, DatabaseBuilder};
use slate_store::MemoryStore;

fn seeded() -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("people").execute(&txn).unwrap();
    // A string index exercises the sargable string path; numeric cross-type
    // index behaviour is covered by `indexed_numeric_queries_are_correct_across_types`.
    db.collection("people")
        .indexes()
        .create("name", slate_db::v2::IndexOptions::default())
        .execute(&txn)
        .unwrap();
    db.collection("people")
        .insert_many(vec![
            doc! { "_id": "1", "name": "ada", "age": 36, "tags": ["x", "y"], "address": { "city": "austin", "zip": "78701" } },
            doc! { "_id": "2", "name": "alan", "age": 41, "tags": ["y", "z"], "address": { "city": "denver", "zip": "80202" } },
            doc! { "_id": "3", "name": "grace", "age": 44, "tags": [], "address": { "city": "miami", "zip": "33101" } },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn strings(db: &Database<MemoryStore>, sql: &str) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    // `SELECT VALUE c.name` yields bare strings → value iteration, not document
    // iteration.
    db.collection("people")
        .query(sql)
        .iter::<String>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

fn param_strings(db: &Database<MemoryStore>, sql: &str, params: Document) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    db.collection("people")
        .query(sql)
        .params(params)
        .iter::<String>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

#[test]
fn select_value_with_order_by() {
    let db = seeded();
    assert_eq!(
        strings(&db, "SELECT VALUE c.name FROM c ORDER BY c.age ASC"),
        vec!["ada", "alan", "grace"]
    );
}

#[test]
fn where_string_eq_uses_index() {
    // `name` is indexed; `c.name = "alan"` is sargable to an IndexScan.
    let db = seeded();
    assert_eq!(
        strings(&db, r#"SELECT VALUE c.name FROM c WHERE c.name = "alan""#),
        vec!["alan"]
    );
}

#[test]
fn where_numeric_range() {
    let db = seeded();
    assert_eq!(
        strings(
            &db,
            "SELECT VALUE c.name FROM c WHERE c.age > 40 ORDER BY c.age ASC"
        ),
        vec!["alan", "grace"]
    );
}

#[test]
fn where_in_list() {
    // `name` is indexed, so `IN (…)` desugars to an OR of equalities and takes
    // the sargable IndexMerge(Or) path.
    let db = seeded();
    assert_eq!(
        strings(
            &db,
            r#"SELECT VALUE c.name FROM c WHERE c.name IN ("ada", "grace") ORDER BY c.age ASC"#
        ),
        vec!["ada", "grace"]
    );
}

#[test]
fn where_not_in_list() {
    let db = seeded();
    assert_eq!(
        strings(
            &db,
            r#"SELECT VALUE c.name FROM c WHERE c.name NOT IN ("ada") ORDER BY c.age ASC"#
        ),
        vec!["alan", "grace"]
    );
}

#[test]
fn where_between_is_inclusive() {
    let db = seeded();
    // Inclusive on both ends: 41 (alan) and 44 (grace) are both included.
    assert_eq!(
        strings(
            &db,
            "SELECT VALUE c.name FROM c WHERE c.age BETWEEN 41 AND 44 ORDER BY c.age ASC"
        ),
        vec!["alan", "grace"]
    );
    // Inclusive lower bound picks up ada (36); the upper bound 40 excludes alan.
    assert_eq!(
        strings(
            &db,
            "SELECT VALUE c.name FROM c WHERE c.age BETWEEN 36 AND 40 ORDER BY c.age ASC"
        ),
        vec!["ada"]
    );
}

#[test]
fn where_like_wildcards() {
    let db = seeded();
    // `%` = any run, `_` = any single char.
    assert_eq!(
        strings(
            &db,
            r#"SELECT VALUE c.name FROM c WHERE c.name LIKE "a%" ORDER BY c.age ASC"#
        ),
        vec!["ada", "alan"]
    );
    assert_eq!(
        strings(
            &db,
            r#"SELECT VALUE c.name FROM c WHERE c.name LIKE "gr_ce""#
        ),
        vec!["grace"]
    );
    assert_eq!(
        strings(
            &db,
            r#"SELECT VALUE c.name FROM c WHERE c.name NOT LIKE "a%" ORDER BY c.age ASC"#
        ),
        vec!["grace"]
    );
}

#[test]
fn where_like_treats_regex_metacharacters_as_literal() {
    // The `.` in the pattern is literal, so it does NOT match "ada" the way the
    // regex `a.a` would — the translator escapes it. No name is literally "a.a".
    let db = seeded();
    assert_eq!(
        strings(&db, r#"SELECT VALUE c.name FROM c WHERE c.name LIKE "a.a""#),
        Vec::<String>::new()
    );
}

#[test]
fn iif_conditional_projection() {
    let db = seeded();
    assert_eq!(
        strings(
            &db,
            r#"SELECT VALUE IIF(c.age > 40, "old", "young") FROM c ORDER BY c.age ASC"#
        ),
        vec!["young", "old", "old"]
    );
}

#[test]
fn query_with_params_in_where() {
    let db = seeded();
    assert_eq!(
        param_strings(
            &db,
            "SELECT VALUE c.name FROM c WHERE c.age > @minAge ORDER BY c.age ASC",
            doc! { "minAge": 40 }
        ),
        vec!["alan", "grace"]
    );
}

#[test]
fn query_with_params_string_match() {
    let db = seeded();
    assert_eq!(
        param_strings(
            &db,
            "SELECT VALUE c.name FROM c WHERE c.name = @who",
            doc! { "who": "alan" }
        ),
        vec!["alan"]
    );
}

#[test]
fn param_in_projection() {
    // A parameter in the projection (not just the filter) — exercises the
    // Project node's param threading.
    let db = seeded();
    assert_eq!(
        param_strings(
            &db,
            r#"SELECT VALUE IIF(c.age > @cut, "old", "young") FROM c ORDER BY c.age ASC"#,
            doc! { "cut": 40 }
        ),
        vec!["young", "old", "old"]
    );
}

#[test]
fn missing_param_is_an_error() {
    // A referenced `@missing` with no supplied value is rejected (matching
    // Cosmos), not silently undefined.
    let db = seeded();
    let txn = db.begin(true).unwrap();
    assert!(
        db.collection("people")
            .query("SELECT VALUE c.name FROM c WHERE c.age > @missing")
            .params(doc! {})
            .iter_raw(&txn)
            .is_err()
    );
}

#[test]
fn offset_limit() {
    let db = seeded();
    assert_eq!(
        strings(
            &db,
            "SELECT VALUE c.name FROM c ORDER BY c.age ASC OFFSET 1 LIMIT 1"
        ),
        vec!["alan"]
    );
}

#[test]
fn object_projection_deserializes() {
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let docs: Vec<Document> = db
        .collection("people")
        .query(r#"SELECT VALUE { "n": c.name, "a": c.age } FROM c WHERE c.name = "ada""#)
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(docs, vec![doc! { "n": "ada", "a": 36 }]);
}

#[test]
fn join_unwinds_an_array() {
    // SELECT VALUE t FROM c JOIN t IN c.tags — a SQL-only capability (find has
    // no joins). ada has tags ["x", "y"].
    let db = seeded();
    assert_eq!(
        strings(
            &db,
            r#"SELECT VALUE t FROM c JOIN t IN c.tags WHERE c.name = "ada""#
        ),
        vec!["x", "y"]
    );
}

#[test]
fn sql_agrees_with_find() {
    // The same logical query through both surfaces yields identical rows —
    // they share the v2 planner/executor.
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let via_sql: Vec<Document> = db
        .collection("people")
        .query(r#"SELECT VALUE c FROM c WHERE c.name = "alan""#)
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    let via_find: Vec<Document> = db
        .collection("people")
        .find(rawdoc! { "name": "alan" })
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(via_sql, via_find);
    assert_eq!(via_sql.len(), 1);
}

fn docs(db: &Database<MemoryStore>, sql: &str) -> Vec<Document> {
    let txn = db.begin(true).unwrap();
    db.collection("people")
        .query(sql)
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

#[test]
fn select_star_returns_whole_documents() {
    let db = seeded();
    let out = docs(&db, r#"SELECT * FROM c WHERE c.name = "ada""#);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].get_str("name").unwrap(), "ada");
    assert!(out[0].get("_id").is_some()); // whole document, pk included
}

#[test]
fn tabular_projection_has_no_auto_pk() {
    // SELECT c.name, c.age -> { name, age } ONLY — no auto `_id` (Cosmos
    // semantics, unlike Mongo find which auto-includes the pk).
    let db = seeded();
    let out = docs(&db, r#"SELECT c.name, c.age FROM c WHERE c.name = "alan""#);
    assert_eq!(out, vec![doc! { "name": "alan", "age": 41 }]);
}

#[test]
fn select_member_returns_whole_subdocument() {
    // SELECT c.address -> { "address": <whole sub-doc> }, keyed by last segment,
    // untrimmed.
    let db = seeded();
    let out = docs(&db, r#"SELECT c.address FROM c WHERE c.name = "ada""#);
    assert_eq!(
        out,
        vec![doc! { "address": { "city": "austin", "zip": "78701" } }]
    );
}

#[test]
fn select_dotted_member_flattens_to_last_segment() {
    // SELECT c.address.city -> { "city": <scalar> } (flat key, not nested).
    let db = seeded();
    let out = docs(&db, r#"SELECT c.address.city FROM c WHERE c.name = "ada""#);
    assert_eq!(out, vec![doc! { "city": "austin" }]);
}

#[test]
fn as_alias_renames_key() {
    let db = seeded();
    let out = docs(&db, r#"SELECT c.name AS who FROM c WHERE c.name = "grace""#);
    assert_eq!(out, vec![doc! { "who": "grace" }]);
}

#[test]
fn select_explicit_pk_is_included() {
    // The consumer opts into the pk by selecting it.
    let db = seeded();
    let out = docs(&db, r#"SELECT c._id, c.name FROM c WHERE c.name = "ada""#);
    assert_eq!(out, vec![doc! { "_id": "1", "name": "ada" }]);
}

#[test]
fn duplicate_projected_key_is_an_error() {
    let db = seeded();
    let txn = db.begin(true).unwrap();
    // `c.name` and `c.age AS name` both want key "name".
    assert!(
        db.collection("people")
            .query("SELECT c.name, c.age AS name FROM c")
            .iter_raw(&txn)
            .is_err()
    );
}

#[test]
fn indexed_numeric_queries_are_correct_across_types() {
    // Regression: SQL int literals are i64; an *indexed* numeric field stores
    // values of varied types (Int32/Int64/Double). Index scans must compare
    // cross-type, not over/under-return (a typed range scan let age=36 match
    // `age > 40`).
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("n").execute(&txn).unwrap();
    db.collection("n")
        .indexes()
        .create("age", slate_db::v2::IndexOptions::default())
        .execute(&txn)
        .unwrap();
    db.collection("n")
        .insert_many(vec![
            doc! { "_id": "a", "age": 36_i32 },   // Int32
            doc! { "_id": "b", "age": 41_i64 },   // Int64
            doc! { "_id": "c", "age": 44.0_f64 }, // Double
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    let txn = db.begin(true).unwrap();
    let ids = |sql: &str| -> Vec<String> {
        let mut out: Vec<String> = db
            .collection("n")
            .query(sql)
            .iter::<String>(&txn)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        out.sort();
        out
    };
    assert_eq!(
        ids("SELECT VALUE c._id FROM c WHERE c.age > 40"),
        vec!["b", "c"]
    );
    assert_eq!(
        ids("SELECT VALUE c._id FROM c WHERE c.age < 42"),
        vec!["a", "b"]
    );
    assert_eq!(
        ids("SELECT VALUE c._id FROM c WHERE c.age >= 44"),
        vec!["c"]
    );
    assert_eq!(ids("SELECT VALUE c._id FROM c WHERE c.age = 41"), vec!["b"]);
    // a Double bound against Int32/Int64-stored values
    assert_eq!(
        ids("SELECT VALUE c._id FROM c WHERE c.age > 40.5"),
        vec!["b", "c"]
    );
}

#[test]
fn fuzz_indexed_numeric_matches_brute_force() {
    // Property test for the cross-type index fix. The v1↔v2 differential fuzz
    // can't cover this — v1 shares the numeric-range over-return bug, so the two
    // engines would diverge — so this checks v2 against a brute-force reference
    // (the evaluator promotes numerics to f64, so the reference does too).
    use bson::Bson;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    for seed in 0..150u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
        let txn = db.begin(false).unwrap();
        db.collections().create("f").execute(&txn).unwrap();
        db.collection("f")
            .indexes()
            .create("age", slate_db::v2::IndexOptions::default())
            .execute(&txn)
            .unwrap();

        // Each doc's indexed `age` is a random numeric of a random BSON type.
        let mut expected: Vec<(String, f64)> = Vec::new();
        let mut docs = Vec::new();
        for i in 0..8 {
            let id = format!("d{i}");
            let n: i32 = rng.gen_range(-50..50);
            let (age, as_f64) = match rng.gen_range(0..3) {
                0 => (Bson::Int32(n), n as f64),
                1 => (Bson::Int64(n as i64), n as f64),
                _ => (Bson::Double(n as f64 + 0.5), n as f64 + 0.5),
            };
            docs.push(doc! { "_id": id.clone(), "age": age });
            expected.push((id, as_f64));
        }
        db.collection("f").insert_many(docs).execute(&txn).unwrap();
        txn.commit().unwrap();

        // A random comparison against an integer bound (SQL int literal → i64).
        let bound: i32 = rng.gen_range(-50..50);
        let bf = bound as f64;
        let (op, pred): (&str, fn(f64, f64) -> bool) = match rng.gen_range(0..5) {
            0 => (">", |a, b| a > b),
            1 => (">=", |a, b| a >= b),
            2 => ("<", |a, b| a < b),
            3 => ("<=", |a, b| a <= b),
            _ => ("=", |a, b| a == b),
        };
        let sql = format!("SELECT VALUE c._id FROM c WHERE c.age {op} {bound}");

        let txn = db.begin(true).unwrap();
        let mut got: Vec<String> = db
            .collection("f")
            .query(&sql)
            .iter::<String>(&txn)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        got.sort();
        let mut want: Vec<String> = expected
            .iter()
            .filter(|(_, a)| pred(*a, bf))
            .map(|(id, _)| id.clone())
            .collect();
        want.sort();
        assert_eq!(got, want, "seed={seed} sql=`{sql}`");
    }
}

#[test]
fn invalid_sql_is_an_error() {
    let db = seeded();
    let txn = db.begin(true).unwrap();
    assert!(
        db.collection("people")
            .query("SELECT VALUE FROM WHERE")
            .iter_raw(&txn)
            .is_err()
    );
}

#[test]
fn count_via_drain() {
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let n = db
        .collection("people")
        .query("SELECT VALUE c FROM c WHERE c.age > 40")
        .iter_raw(&txn)
        .unwrap()
        .count();
    assert_eq!(n, 2);
}

// ── Aggregates (no GROUP BY) ────────────────────────────────────

/// Run a `SELECT VALUE <aggregate>` and deserialize each bare value into `T`.
fn agg<T: serde::de::DeserializeOwned>(db: &Database<MemoryStore>, sql: &str) -> Vec<T> {
    let txn = db.begin(true).unwrap();
    db.collection("people")
        .query(sql)
        .iter::<T>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

#[test]
fn aggregate_count_and_sum() {
    // people: ada/36, alan/41, grace/44
    let db = seeded();
    assert_eq!(agg::<i64>(&db, "SELECT VALUE COUNT(1) FROM c"), vec![3]);
    assert_eq!(
        agg::<f64>(&db, "SELECT VALUE SUM(c.age) FROM c"),
        vec![121.0]
    );
}

#[test]
fn aggregate_avg_and_extremes() {
    let db = seeded();
    // alan(41) + grace(44) → average 42.5 (divides evenly).
    assert_eq!(
        agg::<f64>(&db, "SELECT VALUE AVG(c.age) FROM c WHERE c.age >= 41"),
        vec![42.5]
    );
    // MIN/MAX preserve the stored Int32 type.
    assert_eq!(agg::<i32>(&db, "SELECT VALUE MIN(c.age) FROM c"), vec![36]);
    assert_eq!(agg::<i32>(&db, "SELECT VALUE MAX(c.age) FROM c"), vec![44]);
}

#[test]
fn aggregate_extremes_over_arrays_or_documents_are_undefined() {
    // Cosmos: an array or document input makes MIN/MAX undefined, so the
    // field is omitted (#72). Undefined inputs are still skipped.
    let db = seeded();
    for sql in [
        "SELECT MIN(c.tags) AS m, COUNT(1) AS n FROM c",
        "SELECT MAX(c.tags) AS m, COUNT(1) AS n FROM c",
        "SELECT MIN(c.address) AS m, COUNT(1) AS n FROM c",
        "SELECT MAX(c.address) AS m, COUNT(1) AS n FROM c",
        // One container among scalars still poisons the result.
        "SELECT MIN(IIF(c.age = 41, c.tags, c.age)) AS m, COUNT(1) AS n FROM c",
        "SELECT MAX(IIF(c.age = 41, c.address, c.age)) AS m, COUNT(1) AS n FROM c",
    ] {
        assert_eq!(docs(&db, sql), vec![doc! { "n": 3_i64 }], "{sql}");
    }
    // A skipped undefined input doesn't poison: MAX over 36 and 44.
    assert_eq!(
        docs(
            &db,
            "SELECT MAX(IIF(c.age = 41, c.missing, c.age)) AS m FROM c"
        ),
        vec![doc! { "m": 44_i32 }]
    );
}

#[test]
fn aggregate_multiple_in_tabular_projection() {
    let db = seeded();
    assert_eq!(
        docs(&db, "SELECT COUNT(1) AS total, MAX(c.age) AS oldest FROM c"),
        vec![doc! { "total": 3_i64, "oldest": 44_i32 }]
    );
}

#[test]
fn aggregate_over_empty_set() {
    let db = seeded();
    // COUNT over no rows is 0 (one row); SUM has no values → undefined → the
    // SELECT VALUE row is omitted (empty result).
    assert_eq!(
        agg::<i64>(&db, "SELECT VALUE COUNT(1) FROM c WHERE c.age > 100"),
        vec![0]
    );
    assert_eq!(
        agg::<f64>(&db, "SELECT VALUE SUM(c.age) FROM c WHERE c.age > 100"),
        Vec::<f64>::new()
    );
}

#[test]
fn aggregate_with_parameter_filter() {
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let n: Vec<i64> = db
        .collection("people")
        .query("SELECT VALUE COUNT(1) FROM c WHERE c.age > @min")
        .params(doc! { "min": 40 })
        .iter::<i64>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(n, vec![2]);
}

// ── Subqueries ──────────────────────────────────────────────────

#[test]
fn scalar_subquery_counts_in_document_array() {
    // Per doc, count its tags via a correlated scalar (aggregate) subquery.
    // ada ["x","y"]→2, alan ["y","z"]→2, grace []→0.
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let counts: Vec<i64> = db
        .collection("people")
        .query("SELECT VALUE (SELECT VALUE COUNT(1) FROM t IN c.tags) FROM c ORDER BY c.age ASC")
        .iter::<i64>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(counts, vec![2, 2, 0]);
}

#[test]
fn scalar_subquery_with_inner_filter_is_correlated() {
    // Count only the "y" tags per doc: ada→1, alan→1, grace→0.
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let counts: Vec<i64> = db
        .collection("people")
        .query(
            r#"SELECT VALUE (SELECT VALUE COUNT(1) FROM t IN c.tags WHERE t = "y") FROM c ORDER BY c.age ASC"#,
        )
        .iter::<i64>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(counts, vec![1, 1, 0]);
}

#[test]
fn exists_subquery_in_where() {
    // Keep docs whose tags contain "z" → only alan ["y","z"].
    let db = seeded();
    assert_eq!(
        strings(
            &db,
            r#"SELECT VALUE c.name FROM c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t = "z") ORDER BY c.age ASC"#
        ),
        vec!["alan"]
    );
}

#[test]
fn uncorrelated_subquery_is_constant_per_row() {
    // The inner array is a literal — independent of the outer row — so every
    // outer doc gets the same value (3).
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let counts: Vec<i64> = db
        .collection("people")
        .query("SELECT VALUE (SELECT VALUE COUNT(1) FROM x IN [10, 20, 30]) FROM c")
        .iter::<i64>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(counts, vec![3, 3, 3]);
}

#[test]
fn nested_subqueries() {
    // Three correlation levels: count each doc's groups whose items contain "x".
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    {
        let txn = db.begin(false).unwrap();
        db.collections().create("nest").execute(&txn).unwrap();
        db.collection("nest")
            .insert_many(vec![
                doc! { "_id": "1", "groups": [ { "items": ["x", "y"] }, { "items": ["z"] } ] },
                doc! { "_id": "2", "groups": [ { "items": ["a"] } ] },
            ])
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
    }
    let txn = db.begin(true).unwrap();
    let out: Vec<i64> = db
        .collection("nest")
        .query(
            r#"SELECT VALUE (
                 SELECT VALUE COUNT(1) FROM g IN c.groups
                 WHERE EXISTS (SELECT VALUE i FROM i IN g.items WHERE i = "x")
               ) FROM c ORDER BY c._id ASC"#,
        )
        .iter::<i64>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(out, vec![1, 0]); // doc 1: one group has "x"; doc 2: none
}

#[test]
fn array_subquery_collects_into_array() {
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let out: Vec<Vec<String>> = db
        .collection("people")
        .query(r#"SELECT VALUE ARRAY(SELECT VALUE t FROM t IN c.tags) FROM c WHERE c.name = "ada""#)
        .iter::<Vec<String>>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(out, vec![vec!["x".to_string(), "y".to_string()]]);
}

// ── GROUP BY ────────────────────────────────────────────────────

#[test]
fn group_by_counts_per_group() {
    // The motivating example: one row per `kind`, with COUNT over a field that
    // is sometimes missing. COUNT(c.tags) counts only rows where tags is defined.
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    {
        let txn = db.begin(false).unwrap();
        db.collections().create("g").execute(&txn).unwrap();
        db.collection("g")
            .insert_many(vec![
                doc! { "_id": "1", "kind": "a", "tags": ["x"] },
                doc! { "_id": "2", "kind": "a", "tags": ["y", "z"] },
                doc! { "_id": "3", "kind": "b", "tags": ["p"] },
                doc! { "_id": "4", "kind": "b" }, // no tags → not counted
                doc! { "_id": "5", "kind": "c", "tags": [] }, // empty but defined → counted
            ])
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
    }

    let txn = db.begin(true).unwrap();
    let mut out: Vec<Document> = db
        .collection("g")
        .query("SELECT c.kind, COUNT(c.tags) AS n FROM c GROUP BY c.kind")
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    // GROUP BY output order is unspecified — sort by kind for a stable assertion.
    out.sort_by(|a, b| a.get_str("kind").unwrap().cmp(b.get_str("kind").unwrap()));
    assert_eq!(
        out,
        vec![
            doc! { "kind": "a", "n": 2_i64 },
            doc! { "kind": "b", "n": 1_i64 },
            doc! { "kind": "c", "n": 1_i64 },
        ]
    );
}

#[test]
fn group_by_with_order_by_sorts_groups() {
    // people: ada/36, alan/41, grace/44. Group by senior-ness, order the two
    // groups by count descending — the larger (41+) group comes first.
    let db = seeded();
    let out = docs(
        &db,
        "SELECT c.age >= 41 AS senior, COUNT(1) AS n FROM c \
         GROUP BY c.age >= 41 ORDER BY COUNT(1) DESC",
    );
    assert_eq!(
        out,
        vec![
            doc! { "senior": true, "n": 2_i64 },
            doc! { "senior": false, "n": 1_i64 },
        ]
    );
}

#[test]
fn group_by_rejects_ungrouped_column() {
    // `c.name` is neither a group key nor inside an aggregate → rejected, as in
    // Cosmos (rather than resolving to undefined).
    let db = seeded();
    let txn = db.begin(true).unwrap();
    assert!(
        db.collection("people")
            .query("SELECT c.name, COUNT(1) FROM c GROUP BY c.age")
            .iter_raw(&txn)
            .is_err()
    );
}

// ── HAVING without GROUP BY or an aggregate (#76) ──────────────────

/// A `people` collection with no documents.
fn empty() -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("people").execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

#[test]
fn having_without_group_by_groups_the_whole_input() {
    // Any HAVING groups the input into one group (standard SQL; Cosmos has no
    // HAVING), so the projection runs at most once — over 3 documents or none.
    for db in [seeded(), empty()] {
        assert_eq!(
            agg::<i64>(&db, "SELECT VALUE 1 FROM c HAVING false"),
            Vec::<i64>::new()
        );
        assert_eq!(
            agg::<i64>(&db, "SELECT VALUE 1 FROM c HAVING true"),
            vec![1]
        );
        assert_eq!(
            agg::<i64>(&db, "SELECT VALUE 1 FROM c HAVING 1 = 1"),
            vec![1]
        );
        assert_eq!(
            agg::<i64>(&db, "SELECT VALUE 1 FROM c HAVING 1 = 0"),
            Vec::<i64>::new()
        );
    }
}

#[test]
fn having_without_group_by_plans_an_aggregate_and_filter() {
    // The HAVING is applied, not dropped: the plan is Project ← Filter ←
    // Aggregate, not the old Project ← Scan.
    for db in [seeded(), empty()] {
        for sql in [
            "SELECT VALUE 1 FROM c HAVING false",
            "SELECT VALUE 1 FROM c HAVING true",
            "SELECT VALUE 1 FROM c HAVING 1 = 1",
        ] {
            let txn = db.begin(true).unwrap();
            let plan = db.collection("people").query(sql).analyze(&txn).unwrap();
            txn.rollback().unwrap();
            let nodes: Vec<&str> = plan
                .lines()
                .filter_map(|l| l.split_whitespace().next())
                .collect();
            assert!(
                nodes.starts_with(&["Project", "Filter", "Aggregate"]),
                "{sql}: {plan}"
            );
        }
    }
}

#[test]
fn having_without_group_by_rejects_an_ungrouped_column() {
    // Regression pin (this already held before #76): grouping is on, so a bare
    // row column in the projection is rejected.
    let db = seeded();
    let txn = db.begin(true).unwrap();
    assert!(
        db.collection("people")
            .query("SELECT VALUE c._id FROM c HAVING 1 = 0")
            .iter_raw(&txn)
            .is_err()
    );
}

/// A `nums` collection whose documents carry numeric `tags`: [1, 2, 3] and [4].
fn nums() -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("nums").execute(&txn).unwrap();
    db.collection("nums")
        .insert_many(vec![
            doc! { "_id": "1", "tags": [1, 2, 3] },
            doc! { "_id": "2", "tags": [4] },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

#[test]
fn subquery_grouping_rule_matches_the_top_level() {
    // A subquery is validated like a top-level query: a bare ungrouped column in
    // a grouping subquery is rejected, not evaluated to undefined.
    let db = nums();
    let txn = db.begin(true).unwrap();
    for sql in [
        "SELECT VALUE ARRAY(SELECT VALUE t FROM t IN c.tags HAVING t > 1) FROM c",
        "SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags HAVING t > 3)",
        "SELECT VALUE ARRAY(SELECT VALUE t FROM t IN c.tags HAVING COUNT(1) > 0) FROM c",
    ] {
        assert!(
            db.collection("nums").query(sql).iter_raw(&txn).is_err(),
            "should be rejected: {sql}"
        );
    }
}

#[test]
fn grouped_subquery_with_having_still_runs() {
    let db = nums();
    let txn = db.begin(true).unwrap();
    let counts: Vec<Vec<i64>> = db
        .collection("nums")
        .query(
            "SELECT VALUE ARRAY(SELECT VALUE COUNT(1) FROM t IN c.tags HAVING COUNT(1) > 0) \
             FROM c",
        )
        .iter::<Vec<i64>>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(counts, vec![vec![3], vec![1]]);
    // HAVING drops the one-element group: the second array is empty.
    let counts: Vec<Vec<i64>> = db
        .collection("nums")
        .query(
            "SELECT VALUE ARRAY(SELECT VALUE COUNT(1) FROM t IN c.tags HAVING COUNT(1) > 1) \
             FROM c",
        )
        .iter::<Vec<i64>>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(counts, vec![vec![3], vec![]]);
}

// ── FROM-less queries (Cosmos: the FROM clause is optional) ──────────

#[test]
fn from_less_value_evaluates_once() {
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let out: Vec<i64> = db
        .collection("people")
        .query("SELECT VALUE 1 + 1")
        .iter::<i64>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(out, vec![2]);
}

#[test]
fn from_less_needs_no_collection() {
    // A FROM-less query reads no container, so the named collection need not
    // even exist — this is what lets the REPL run `SELECT VALUE 1` with nothing
    // selected.
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(true).unwrap();
    let out: Vec<i64> = db
        .collection("does_not_exist")
        .query("SELECT VALUE 7 * 6")
        .iter::<i64>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(out, vec![42]);
}

#[test]
fn from_less_projection_wraps_in_object() {
    // No VALUE → the projection list wraps into a single object row.
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(true).unwrap();
    let out: Vec<Document> = db
        .collection("x")
        .query("SELECT 1 AS a, 2 AS b")
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(out, vec![doc! { "a": 1_i64, "b": 2_i64 }]);
}

#[test]
fn from_less_scalar_subquery() {
    // A FROM-less subquery is valid too, and reduces to its single value.
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(true).unwrap();
    let out: Vec<i64> = db
        .collection("x")
        .query("SELECT VALUE (SELECT VALUE 1)")
        .iter::<i64>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(out, vec![1]);
}

#[test]
fn select_star_without_from_is_rejected() {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(true).unwrap();
    assert!(db.collection("x").query("SELECT *").iter_raw(&txn).is_err());
}

#[test]
fn tostring_renders_values() {
    let db = seeded();
    assert_eq!(strings(&db, "SELECT VALUE TOSTRING(125)"), vec!["125"]);
    assert_eq!(
        strings(&db, "SELECT VALUE TOSTRING([1,2,3])"),
        vec!["[1,2,3]"]
    );
    // `NaN`/`Infinity` parse as numeric literals, so TOSTRING renders them.
    assert_eq!(strings(&db, "SELECT VALUE TOSTRING(NaN)"), vec!["NaN"]);
    assert_eq!(
        strings(&db, "SELECT VALUE TOSTRING(Infinity)"),
        vec!["Infinity"]
    );
}

#[test]
fn stringsplit_and_stringjoin_round_trip() {
    let db = seeded();
    assert_eq!(
        strings(
            &db,
            "SELECT VALUE STRINGJOIN(STRINGSPLIT('a-b-c', '-'), '/')"
        ),
        vec!["a/b/c"]
    );
}

#[test]
fn from_subroot_path_scopes_iteration() {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("emps").execute(&txn).unwrap();
    db.collection("emps")
        .insert_many(vec![
            doc! { "_id": "1", "employment": { "team": "Retail", "hours": 40 } },
            doc! { "_id": "2", "employment": { "team": "Retail" } },
            doc! { "_id": "3", "employment": { "team": "Eng" } },
            doc! { "_id": "4", "name": "no employment" },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    // `e` binds to each document's `employment` sub-object; doc 4 (no path) drops.
    let txn = db.begin(true).unwrap();
    let teams: Vec<String> = db
        .collection("emps")
        .query("SELECT VALUE e.team FROM c.employment e ORDER BY e.team ASC")
        .iter::<String>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(teams, vec!["Eng", "Retail", "Retail"]);

    // WHERE over the rebound alias; SELECT * returns the whole sub-object.
    let txn = db.begin(true).unwrap();
    let docs: Vec<Document> = db
        .collection("emps")
        .query(r#"SELECT * FROM c.employment e WHERE e.team = "Retail" AND IS_DEFINED(e.hours)"#)
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(docs, vec![doc! { "team": "Retail", "hours": 40 }]);
}

#[test]
fn coalesce_operator_falls_back_on_undefined() {
    let db = seeded();
    // Missing field → fall back to the right operand.
    assert_eq!(
        strings(
            &db,
            r#"SELECT VALUE c.missing ?? "fallback" FROM c ORDER BY c.age ASC"#
        ),
        vec!["fallback", "fallback", "fallback"]
    );
    // Present field → keep it.
    assert_eq!(
        strings(
            &db,
            r#"SELECT VALUE c.name ?? "fallback" FROM c ORDER BY c.age ASC"#
        ),
        vec!["ada", "alan", "grace"]
    );
}

#[test]
fn select_top_caps_results() {
    let db = seeded();
    // TOP applies after ORDER BY, like a LIMIT.
    assert_eq!(
        strings(&db, "SELECT VALUE c.name FROM c ORDER BY c.age ASC"),
        vec!["ada", "alan", "grace"]
    );
    assert_eq!(
        strings(&db, "SELECT TOP 2 VALUE c.name FROM c ORDER BY c.age ASC"),
        vec!["ada", "alan"]
    );
    // TOP cannot be combined with OFFSET/LIMIT.
    let txn = db.begin(true).unwrap();
    assert!(
        db.collection("people")
            .query("SELECT TOP 2 VALUE c.name FROM c LIMIT 1")
            .iter_raw(&txn)
            .is_err()
    );
}

#[test]
fn select_distinct_dedups_rows() {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("d").execute(&txn).unwrap();
    db.collection("d")
        .insert_many(vec![
            doc! { "_id": "1", "cat": "A", "tags": ["x", "y"] },
            doc! { "_id": "2", "cat": "B", "tags": ["x", "y"] },
            doc! { "_id": "3", "cat": "A", "tags": ["y", "z"] },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    // Scalar VALUE dedup, in first-occurrence order.
    let txn = db.begin(true).unwrap();
    let cats: Vec<String> = db
        .collection("d")
        .query("SELECT DISTINCT VALUE c.cat FROM c")
        .iter::<String>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(cats, vec!["A", "B"]);

    // Arrays dedup as whole values — no Mongo-style flattening — so the
    // repeated ["x","y"] collapses to one, matching Cosmos.
    let txn = db.begin(true).unwrap();
    let tags: Vec<Vec<String>> = db
        .collection("d")
        .query("SELECT DISTINCT VALUE c.tags FROM c")
        .iter::<Vec<String>>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(tags, vec![vec!["x", "y"], vec!["y", "z"]]);
}

#[test]
fn getcurrent_uses_the_injected_clock() {
    // GETCURRENT* read the engine's injectable clock (the wasm hook) — no
    // syscall — so a fixed clock makes them deterministic.
    let db = DatabaseBuilder::new()
        .with_clock(|| 1000) // 1000ms after the Unix epoch
        .open(MemoryStore::new())
        .unwrap();
    let txn = db.begin(true).unwrap();
    let ts: Vec<i64> = db
        .collection("x")
        .query("SELECT VALUE GETCURRENTTIMESTAMP()")
        .iter::<i64>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(ts, vec![1000]);
    let dt: Vec<String> = db
        .collection("x")
        .query("SELECT VALUE GETCURRENTDATETIME()")
        .iter::<String>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(dt, vec!["1970-01-01T00:00:01.0000000Z"]);
}

#[test]
fn unqualified_identifier_is_rejected() {
    // Cosmos requires bound paths; an unqualified column is an error, not undefined.
    let db = seeded();
    let txn = db.begin(true).unwrap();
    assert!(
        db.collection("people")
            .query("SELECT VALUE name FROM c")
            .iter_raw(&txn)
            .is_err()
    );
    assert!(
        db.collection("people")
            .query("SELECT VALUE d.name FROM c")
            .iter_raw(&txn)
            .is_err()
    );
    // Qualified paths and the special value words are fine.
    assert!(
        db.collection("people")
            .query("SELECT VALUE c.name FROM c")
            .iter_raw(&txn)
            .is_ok()
    );
    assert!(
        db.collection("people")
            .query("SELECT VALUE undefined FROM c")
            .iter_raw(&txn)
            .is_ok()
    );
}

#[test]
fn join_source_subquery() {
    // A multi-value subquery as a JOIN source: `JOIN t IN (SELECT …)` unwinds the
    // correlated subquery's result.
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let mut out: Vec<String> = db
        .collection("people")
        .query("SELECT VALUE t FROM c JOIN t IN (SELECT VALUE s FROM s IN c.tags WHERE s != 'zzz')")
        .iter::<String>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    out.sort();
    // ada: x,y  alan: y,z  grace: (none)
    assert_eq!(out, vec!["x", "y", "y", "z"]);
}

#[test]
fn subquery_from_outer_alias_is_item_scoped() {
    // A subquery whose FROM names a JOIN alias is item-scoped: it counts the
    // single bound element (1), not the whole collection (the bug was a re-scan).
    let db = seeded();
    let txn = db.begin(true).unwrap();
    let out: Vec<i64> = db
        .collection("people")
        .query("SELECT VALUE (SELECT VALUE COUNT(1) FROM t) FROM c JOIN t IN c.tags")
        .iter::<i64>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    // ada has 2 tags, alan 2, grace 0 → 4 join rows, each subquery counts 1.
    assert_eq!(out, vec![1, 1, 1, 1]);
}

#[test]
fn is_null_recognizes_a_null_object_field() {
    // Accessing a null field of a computed object yields a raw null; IS_NULL
    // must recognize it (regression for the OwnedRaw(Null) case).
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(true).unwrap();
    let out: Vec<bool> = db
        .collection("x")
        .query("SELECT VALUE IS_NULL({a: 1, b: null}.b)")
        .iter::<bool>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(out, vec![true]);
}

#[test]
fn from_container_alias_form() {
    // CosmosDB's `FROM <container> [AS] <alias>` — the container name is just a
    // label (the container is chosen out-of-band), so the alias binds to it.
    let db = seeded();
    assert_eq!(
        strings(&db, "SELECT VALUE p.name FROM people p ORDER BY p.name"),
        vec!["ada", "alan", "grace"]
    );
    assert_eq!(
        strings(&db, "SELECT VALUE p.name FROM people AS p WHERE p.age > 40"),
        vec!["alan", "grace"]
    );
}

#[test]
fn implicit_equality_matches_documents_and_arrays_inside_arrays() {
    // `x = v OR ARRAY_CONTAINS(x, v)` (the Mongo implicit-equality idiom) is
    // fused into one compiled node; with a document or array `v` it must still
    // compare array elements deeply, exactly as `ARRAY_CONTAINS` does, and the
    // `=` arm compares a document or array `x` deeply too (#70).
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("m").execute(&txn).unwrap();
    db.collection("m")
        .insert_many(vec![
            doc! { "_id": "1", "a": [{ "x": 1 }], "b": [[1, 2]] },
            doc! { "_id": "2", "a": [{ "x": 2 }], "b": [[3]] },
            doc! { "_id": "3", "a": { "x": 1 } },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    let txn = db.begin(true).unwrap();
    let ids = |sql: &str| -> Vec<String> {
        db.collection("m")
            .query(sql)
            .iter::<String>(&txn)
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        ids(r#"SELECT VALUE c._id FROM c WHERE c.a = {"x": 1} OR ARRAY_CONTAINS(c.a, {"x": 1})"#),
        vec!["1", "3"]
    );
    assert_eq!(
        ids("SELECT VALUE c._id FROM c WHERE c.b = [3] OR ARRAY_CONTAINS(c.b, [3])"),
        vec!["2"]
    );

    // The same predicate as a GROUP BY key: the first document matches through
    // `ARRAY_CONTAINS`, the third through `=`.
    let mut groups: Vec<Document> = db
        .collection("m")
        .query(
            r#"SELECT (c.a = {"x": 1} OR ARRAY_CONTAINS(c.a, {"x": 1})) AS k, COUNT(1) AS n
               FROM c GROUP BY (c.a = {"x": 1} OR ARRAY_CONTAINS(c.a, {"x": 1}))"#,
        )
        .iter::<Document>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    groups.sort_by_key(|d| d.get_bool("k").ok());
    assert_eq!(
        groups,
        vec![
            doc! { "k": false, "n": 1_i64 },
            doc! { "k": true, "n": 2_i64 },
        ]
    );
}

/// `%` and unary minus at `i64::MIN`, from a literal and from a stored value,
/// through the full SQL stack (#86). `i64::MIN % -1` used to panic; it is 0.
/// `-i64::MIN` overflows and is undefined, so `SELECT VALUE` drops the row.
#[test]
fn integer_functions_reject_two_to_the_63() {
    // Regression for #119: the double 2^63 passed the integer range check and
    // saturated to `i64::MAX`, so `INTSUB(c.big, 1)` was 9223372036854775806.
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("nums").execute(&txn).unwrap();
    db.collection("nums")
        .insert_one(doc! {
            "_id": "n",
            "big": 9_223_372_036_854_775_808_f64,
            "dbig": "9223372036854775808".parse::<bson::Decimal128>().unwrap(),
            "min": -9_223_372_036_854_775_808_f64,
            "imin": i64::MIN,
            "below": 9_223_372_036_854_774_784_f64,
        })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    let values = |sql: &str| -> Vec<bson::Bson> {
        let txn = db.begin(true).unwrap();
        db.collection("nums")
            .query(sql)
            .iter::<bson::Bson>(&txn)
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    for field in ["big", "dbig"] {
        for sql in [
            format!("SELECT VALUE IntSub(c.{field}, 1) FROM c"),
            format!("SELECT VALUE IntBitNot(c.{field}) FROM c"),
            format!("SELECT VALUE IntAdd(0, c.{field}) FROM c"),
        ] {
            assert!(values(&sql).is_empty(), "{sql}");
        }
    }
    assert_eq!(
        values("SELECT VALUE IntBitNot(c.min) FROM c"),
        vec![bson::Bson::Int64(i64::MAX)]
    );
    assert_eq!(
        values("SELECT VALUE IntAdd(c.imin, 0) FROM c"),
        vec![bson::Bson::Int64(i64::MIN)]
    );
    assert_eq!(
        values("SELECT VALUE IntSub(c.below, 1) FROM c"),
        vec![bson::Bson::Int64(9_223_372_036_854_774_783)]
    );
    // In a filter too.
    assert!(values("SELECT VALUE c._id FROM c WHERE IntSub(c.big, 1) > 0").is_empty());
}

#[test]
fn integer_mod_and_negation_at_i64_min_do_not_panic() {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("nums").execute(&txn).unwrap();
    db.collection("nums")
        .insert_one(doc! { "_id": "min", "n": i64::MIN })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    let values = |sql: &str| -> Vec<bson::Bson> {
        let txn = db.begin(true).unwrap();
        db.collection("nums")
            .query(sql)
            .iter::<bson::Bson>(&txn)
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    let zero = vec![bson::Bson::Int64(0)];
    assert_eq!(
        values("SELECT VALUE (-9223372036854775807 - 1) % -1 FROM c"),
        zero
    );
    assert_eq!(values("SELECT VALUE c.n % -1 FROM c"), zero);
    assert_eq!(values("SELECT VALUE c.n % 1 FROM c"), zero);
    assert!(values("SELECT VALUE c.n % 0 FROM c").is_empty());
    assert!(values("SELECT VALUE -c.n FROM c").is_empty());
    // In a filter too.
    assert_eq!(
        values("SELECT VALUE c._id FROM c WHERE c.n % -1 = 0"),
        vec![bson::Bson::from("min")]
    );
}
