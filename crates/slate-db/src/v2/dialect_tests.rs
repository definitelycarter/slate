//! The dialect each entry point stamps on its plan: SQL is the Cosmos DB API,
//! every Mongo-style request (`find`, `distinct`, the filtered writes) the
//! Mongo API. One plan has one dialect, so every node that carries one must
//! carry the entry point's.

use bson::doc;
use slate_planner::{Dialect, Plan};
use slate_store::MemoryStore;

use super::IndexOptions;
use crate::{Database, DatabaseBuilder, FindOptions};

const CF: &str = slate_engine::DEFAULT_CF;

/// A `users` collection with a scalar index on `age` and a multikey index on
/// `tags.[]`, so filters can lower to index scans (and the multikey scan's
/// id-dedup `Distinct`).
fn db() -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("users").execute(&txn).unwrap();
    let users = db.collection("users");
    let idx = users.indexes();
    idx.create("age", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    idx.create("tags.[]", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    users
        .insert_many(vec![
            doc! { "_id": 1, "age": 30, "tags": ["a"], "name": "ana" },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

/// Assert every dialect in `plan` is `want`, and that the plan has at least
/// `min` nodes carrying one (so the check can't pass vacuously).
fn assert_dialect(plan: &Plan, want: Dialect, min: usize) {
    let dialects = plan.dialects();
    assert!(
        dialects.len() >= min,
        "expected at least {min} dialect-carrying nodes, got {dialects:?} in\n{}",
        plan.explain()
    );
    assert!(
        dialects.iter().all(|d| *d == want),
        "expected only {want:?}, got {dialects:?} in\n{}",
        plan.explain()
    );
}

#[test]
fn sql_queries_plan_as_cosmos() {
    let db = db();
    let txn = db.begin(true).unwrap();
    for (sql, min) in [
        ("SELECT * FROM c WHERE c.name = 'ana'", 2),
        ("SELECT DISTINCT VALUE c.name FROM c WHERE c.age > 1", 2),
        (
            "SELECT c.age, COUNT(1) AS n FROM c GROUP BY c.age HAVING COUNT(1) > 0 ORDER BY c.age",
            4,
        ),
        // A JOIN (Unwind) and a correlated subquery (its subplan's nodes).
        (
            "SELECT VALUE t FROM c JOIN t IN c.tags WHERE EXISTS(SELECT VALUE x FROM x IN c.tags WHERE x = 'a')",
            4,
        ),
    ] {
        let plan = super::query::query_plan(CF, "users", sql, None, &txn).unwrap();
        assert_dialect(&plan, Dialect::Cosmos, min);
    }
}

#[test]
fn mongo_find_plans_as_mongo() {
    let db = db();
    let txn = db.begin(true).unwrap();
    for filter in [
        doc! {},
        doc! { "name": "ana" },
        doc! { "age": { "$gt": 1 } },
        doc! { "tags": "a" },
    ] {
        let plan =
            super::read::find_plan(CF, "users", &filter, &FindOptions::default(), &txn).unwrap();
        assert_dialect(&plan, Dialect::Mongo, 1);
    }
}

/// The id-dedup `Distinct` a multikey index scan needs (built deep in the
/// sargability pass) carries the query's dialect too.
#[test]
fn multikey_id_dedup_carries_the_dialect() {
    let db = db();
    let txn = db.begin(true).unwrap();
    let sql = "SELECT * FROM c WHERE ARRAY_CONTAINS(c.tags, 'a')";
    let plan = super::query::query_plan(CF, "users", sql, None, &txn).unwrap();
    assert!(
        plan.explain().contains("Distinct dialect=cosmos"),
        "{}",
        plan.explain()
    );
    assert_dialect(&plan, Dialect::Cosmos, 2);
}

#[test]
fn mongo_distinct_plans_as_mongo() {
    let db = db();
    let txn = db.begin(true).unwrap();
    let plan = super::distinct::distinct_plan(
        CF,
        "users",
        "tags",
        &doc! { "age": 30 },
        Some(slate_ast::SortDirection::Asc),
        None,
        None,
        &txn,
    )
    .unwrap();
    // Filter, Project, Distinct, Sort.
    assert_dialect(&plan, Dialect::Mongo, 4);
    assert!(
        plan.explain().contains("Distinct (flatten) dialect=mongo"),
        "{}",
        plan.explain()
    );
}

#[test]
fn mongo_writes_plan_as_mongo() {
    let db = db();
    let txn = db.begin(false).unwrap();
    let filter = doc! { "name": "ana" };
    let update = doc! { "$set": { "age": 31 } };
    for one in [false, true] {
        let plan = super::write::update_plan(CF, "users", &filter, &update, one, &txn).unwrap();
        // The Update itself (its assignments) plus the source's nodes.
        assert!(
            matches!(
                plan,
                Plan::Update {
                    dialect: Dialect::Mongo,
                    ..
                }
            ),
            "{plan:?}"
        );
        assert_dialect(&plan, Dialect::Mongo, 2);
        let plan = super::write::delete_plan(CF, "users", &filter, one, &txn).unwrap();
        assert_dialect(&plan, Dialect::Mongo, 1);
    }
    let plan =
        super::write::replace_plan(CF, "users", &filter, &doc! { "name": "bo" }, &txn).unwrap();
    assert_dialect(&plan, Dialect::Mongo, 1);
}

#[test]
fn sql_explain_names_the_dialect_on_distinct_and_aggregate() {
    let db = db();
    let txn = db.begin(true).unwrap();
    let explain = |sql: &str| {
        super::query::query_plan(CF, "users", sql, None, &txn)
            .unwrap()
            .explain()
    };
    let distinct = explain("SELECT DISTINCT VALUE c.name FROM c");
    assert!(distinct.contains("Distinct dialect=cosmos"), "{distinct}");
    let grouped = explain("SELECT VALUE COUNT(1) FROM c");
    assert!(grouped.contains("dialect=cosmos"), "{grouped}");
}
