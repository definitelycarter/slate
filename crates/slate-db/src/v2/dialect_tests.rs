//! The comparison dialect each API path executes under: SQL is the Cosmos DB
//! API; every Mongo-style request (`find`, `distinct`, the filter writes, and
//! their EXPLAIN ANALYZE) is the Mongo API. The dialect lives on the
//! execution env, not the plan, so these tests check the env each path builds
//! (both dialects still compare alike, so results can't tell them apart).

use bson::{Bson, doc, rawdoc};
use slate_ast::Dialect;
use slate_engine::{Catalog, EngineTransaction};
use slate_store::MemoryStore;

use super::IndexOptions;
use crate::database::test_support::take_dialects;
use crate::{Database, DatabaseBuilder};

/// A `users` collection with a scalar index on `age` and a multikey index on
/// `tags.[]`, so filters can lower to index scans.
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

/// Assert the path run by `run` built exactly one execution env, under `want`.
fn assert_runs_as(want: Dialect, what: &str, run: impl FnOnce()) {
    take_dialects();
    run();
    assert_eq!(take_dialects(), vec![want], "{what}");
}

#[test]
fn sql_runs_as_cosmos() {
    let db = db();
    let users = db.collection("users");
    let txn = db.begin(true).unwrap();
    for sql in [
        "SELECT * FROM c WHERE c.name = 'ana'",
        "SELECT DISTINCT VALUE c.name FROM c WHERE c.age > 1",
        "SELECT c.age, COUNT(1) AS n FROM c GROUP BY c.age HAVING COUNT(1) > 0",
        "SELECT * FROM c WHERE ARRAY_CONTAINS(c.tags, 'a')",
        "SELECT VALUE t FROM c JOIN t IN c.tags WHERE EXISTS(SELECT VALUE x FROM x IN c.tags WHERE x = 'a')",
    ] {
        assert_runs_as(Dialect::Cosmos, sql, || {
            let rows = users
                .query(sql)
                .iter_raw(&txn)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert!(!rows.is_empty(), "{sql}");
        });
        assert_runs_as(Dialect::Cosmos, sql, || {
            users.query(sql).analyze(&txn).unwrap();
        });
    }
}

#[test]
fn find_runs_as_mongo() {
    let db = db();
    let users = db.collection("users");
    let txn = db.begin(true).unwrap();
    for filter in [
        rawdoc! {},
        rawdoc! { "name": "ana" },
        rawdoc! { "age": { "$gt": 1 } },
        rawdoc! { "tags": "a" },
    ] {
        let what = format!("{filter:?}");
        assert_runs_as(Dialect::Mongo, &what, || {
            let rows = users
                .find(&filter)
                .iter_raw(&txn)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(rows.len(), 1, "{what}");
        });
        assert_runs_as(Dialect::Mongo, &what, || {
            users.find(&filter).analyze(&txn).unwrap();
        });
    }
}

#[test]
fn mongo_distinct_runs_as_mongo() {
    let db = db();
    let users = db.collection("users");
    let txn = db.begin(true).unwrap();
    assert_runs_as(Dialect::Mongo, "distinct", || {
        let values = users
            .find(rawdoc! { "age": 30 })
            .distinct("tags")
            .iter_raw(&txn)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(values.len(), 1);
    });
}

#[test]
fn mongo_writes_run_as_mongo() {
    let db = db();
    let users = db.collection("users");
    let txn = db.begin(false).unwrap();
    let filter = rawdoc! { "name": "ana" };
    assert_runs_as(Dialect::Mongo, "update one", || {
        let n = users
            .find(&filter)
            .update(doc! { "$set": { "age": 31 } })
            .one()
            .execute(&txn)
            .unwrap()
            .affected;
        assert_eq!(n, 1);
    });
    assert_runs_as(Dialect::Mongo, "update many", || {
        users
            .find(&filter)
            .update(doc! { "$set": { "age": 32 } })
            .execute(&txn)
            .unwrap();
    });
    assert_runs_as(Dialect::Mongo, "update analyze", || {
        users
            .find(&filter)
            .update(doc! { "$set": { "age": 33 } })
            .analyze(&txn)
            .unwrap();
    });
    assert_runs_as(Dialect::Mongo, "replace", || {
        users
            .find(&filter)
            .replace(doc! { "name": "ana", "age": 34 })
            .execute(&txn)
            .unwrap();
    });
    assert_runs_as(Dialect::Mongo, "delete", || {
        let n = users.find(&filter).delete().execute(&txn).unwrap().affected;
        assert_eq!(n, 1);
    });
}

/// A multikey index scan dedups the document ids it yields byte for byte, not
/// by value: two documents whose ids are equal as numbers (`1` and `1.0`) but
/// stored as different BSON types both come back, as from a full scan.
#[test]
fn multikey_id_dedup_keeps_ids_equal_only_by_value() {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("docs").execute(&txn).unwrap();
    let docs = db.collection("docs");
    docs.indexes()
        .create("tags.[]", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    // An insert refuses the second id (#144), but older stores can hold both.
    let engine = txn.engine_txn();
    let handle = engine.collection(slate_engine::DEFAULT_CF, "docs").unwrap();
    for doc in [
        rawdoc! { "_id": 1, "tags": ["a", "a"] },
        rawdoc! { "_id": 1.0, "tags": ["a"] },
    ] {
        engine.put(&handle, &doc).unwrap();
    }
    txn.commit().unwrap();

    let txn = db.begin(true).unwrap();
    let ids = |sql: &str| -> Vec<Bson> {
        docs.query(sql)
            .iter::<Bson>(&txn)
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    let scanned = ids("SELECT VALUE c._id FROM c WHERE IS_DEFINED(c.tags)");
    assert_eq!(scanned.len(), 2, "{scanned:?}");
    let indexed_sql = "SELECT VALUE c._id FROM c WHERE ARRAY_CONTAINS(c.tags, 'a')";
    let plan = super::query::query_plan(slate_engine::DEFAULT_CF, "docs", indexed_sql, None, &txn)
        .unwrap();
    assert!(
        plan.explain().contains("Distinct (ids)"),
        "{}",
        plan.explain()
    );
    let indexed = ids(indexed_sql);
    assert_eq!(indexed.len(), 2, "{indexed:?}");
    assert!(indexed.contains(&Bson::Int32(1)), "{indexed:?}");
    assert!(indexed.contains(&Bson::Double(1.0)), "{indexed:?}");
}
