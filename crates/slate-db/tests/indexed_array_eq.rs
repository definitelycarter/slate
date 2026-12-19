//! Mongo equality (`{f: v}`, `$eq`, each `$in` value) and its SQL form
//! `c.f = v OR ARRAY_CONTAINS(c.f, v)` over a field that is sometimes an array.
//!
//! A scalar index on `f` holds no entry for a document whose `f` is an array,
//! so an index lookup alone can never find it. Every query here must give the
//! same result with and without an index on `f` — scalar, unique, compound
//! (leading `f`), and scalar plus the `f.[]` element index — on both the memory
//! and the redb store, for reads and for `update_many`/`delete_many` filters.
//! Collections whose `f` is never an array keep the plain index plan.

use bson::{Bson, Document, RawDocumentBuf, doc, rawdoc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, ExportOptions, ImportOptions};
use slate_store::{MemoryStore, RedbStore, Store};

/// How `f` is indexed.
#[derive(Clone, Copy, Debug)]
enum Setup {
    None,
    Scalar,
    Unique,
    /// Compound index on `["f", "g"]`.
    Compound,
    /// A scalar index on `f` and the element index `f.[]`.
    ScalarAndMultikey,
}

const SETUPS: [Setup; 5] = [
    Setup::None,
    Setup::Scalar,
    Setup::Unique,
    Setup::Compound,
    Setup::ScalarAndMultikey,
];

/// One document per shape `f` can take. Scalar values are distinct so the
/// unique index accepts them.
fn docs() -> Vec<Document> {
    vec![
        doc! { "_id": "scalar", "f": "v", "g": 1 },
        doc! { "_id": "arr_v", "f": ["v", "w"], "g": 2 },
        doc! { "_id": "arr_other", "f": ["x", "y"], "g": 3 },
        doc! { "_id": "missing", "g": 4 },
        doc! { "_id": "null", "f": Bson::Null, "g": 5 },
        doc! { "_id": "scalar_w", "f": "w", "g": 6 },
        doc! { "_id": "num", "f": 7, "g": 7 },
        doc! { "_id": "arr_num", "f": [7.0, 8], "g": 8 },
        doc! { "_id": "empty_arr", "f": [], "g": 9 },
    ]
}

fn create_indexes<S: Store>(
    db: &Database<S>,
    txn: &slate_db::DatabaseTransaction<'_, S>,
    setup: Setup,
) {
    let coll = db.collection("t");
    let idx = coll.indexes();
    match setup {
        Setup::None => {}
        Setup::Scalar => idx
            .create("f", IndexOptions::default())
            .execute(txn)
            .unwrap(),
        // Sparse, so `missing` and `null` don't share the null slot.
        Setup::Unique => idx
            .create("f", IndexOptions::unique().sparse())
            .execute(txn)
            .unwrap(),
        Setup::Compound => idx
            .create(["f", "g"], IndexOptions::default())
            .execute(txn)
            .unwrap(),
        Setup::ScalarAndMultikey => {
            idx.create("f", IndexOptions::default())
                .execute(txn)
                .unwrap();
            idx.create("f.[]", IndexOptions::default())
                .execute(txn)
                .unwrap();
        }
    }
}

/// Seed `t` with [`docs`]. `index_first` creates the indexes before inserting
/// (maintenance path) rather than after (backfill path).
fn seed_into<S: Store + Send + Sync + 'static>(
    store: S,
    setup: Setup,
    index_first: bool,
) -> Database<S> {
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    if index_first {
        create_indexes(&db, &txn, setup);
    }
    db.collection("t")
        .insert_many(docs())
        .execute(&txn)
        .unwrap();
    if !index_first {
        create_indexes(&db, &txn, setup);
    }
    txn.commit().unwrap();
    db
}

fn ids_from<S: Store>(db: &Database<S>, filter: RawDocumentBuf) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    let mut ids: Vec<String> = db
        .collection("t")
        .find(filter)
        .iter_raw(&txn)
        .unwrap()
        .map(|r| r.unwrap().get_str("_id").unwrap().to_string())
        .collect();
    txn.rollback().unwrap();
    ids.sort();
    ids
}

fn sql_ids<S: Store>(db: &Database<S>, sql: &str) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    let mut ids: Vec<String> = db
        .collection("t")
        .query(sql)
        .iter::<String>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    txn.rollback().unwrap();
    ids.sort();
    ids
}

fn explain_find<S: Store>(db: &Database<S>, filter: RawDocumentBuf) -> String {
    let txn = db.begin(true).unwrap();
    let plan = db.collection("t").find(filter).explain(&txn).unwrap();
    txn.rollback().unwrap();
    plan
}

fn all_ids<S: Store>(db: &Database<S>) -> Vec<String> {
    ids_from(db, rawdoc! {})
}

/// `update_many` with `filter`, marking each matched document; returns the
/// affected count and the ids that were marked.
fn update_marked<S: Store>(db: &Database<S>, filter: RawDocumentBuf) -> (u64, Vec<String>) {
    let txn = db.begin(false).unwrap();
    let affected = db
        .collection("t")
        .find(&filter)
        .update(doc! { "$set": { "touched": true } })
        .execute(&txn)
        .unwrap()
        .affected;
    txn.commit().unwrap();
    (affected, ids_from(db, rawdoc! { "touched": true }))
}

/// `delete_many` with `filter`; returns the affected count and the survivors.
fn delete_survivors<S: Store>(db: &Database<S>, filter: RawDocumentBuf) -> (u64, Vec<String>) {
    let txn = db.begin(false).unwrap();
    let affected = db
        .collection("t")
        .find(&filter)
        .delete()
        .execute(&txn)
        .unwrap()
        .affected;
    txn.commit().unwrap();
    (affected, all_ids(db))
}

fn ids(list: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = list.iter().map(|s| s.to_string()).collect();
    v.sort();
    v
}

/// Mongo filters and what each must select (the unindexed answer).
fn find_cases() -> Vec<(RawDocumentBuf, Vec<String>)> {
    vec![
        (rawdoc! { "f": "v" }, ids(&["scalar", "arr_v"])),
        (rawdoc! { "f": { "$eq": "w" } }, ids(&["arr_v", "scalar_w"])),
        (
            rawdoc! { "f": { "$in": ["v", "x"] } },
            ids(&["scalar", "arr_v", "arr_other"]),
        ),
        (rawdoc! { "f": { "$in": ["y"] } }, ids(&["arr_other"])),
        // Numeric coercion across scalar and element.
        (rawdoc! { "f": 7 }, ids(&["num", "arr_num"])),
        (rawdoc! { "f": 8.0 }, ids(&["arr_num"])),
        // Combined with a predicate on another field.
        (rawdoc! { "f": "v", "g": 2 }, ids(&["arr_v"])),
        (rawdoc! { "f": "nope" }, ids(&[])),
    ]
}

/// SQL predicates whose result must not depend on the index.
const SQL_CASES: &[&str] = &[
    r#"c.f = "v" OR ARRAY_CONTAINS(c.f, "v")"#,
    r#"c.f = 7 OR ARRAY_CONTAINS(c.f, 7)"#,
    // Plain equality and ranges never match an array (no Mongo element
    // semantics), so a sparse index is a correct superset for them.
    r#"c.f = "v""#,
    r#"c.f > "a""#,
    r#"c.f >= 7"#,
    r#"c.f < 100"#,
    r#"c.f IN ("v", "w")"#,
    r#"ARRAY_CONTAINS(c.f, "v")"#,
];

fn check_reads<S: Store + Send + Sync + 'static>(make: &dyn Fn() -> S) {
    let baseline = seed_into(make(), Setup::None, true);
    let mut failures = Vec::new();
    for setup in SETUPS {
        for index_first in [true, false] {
            let db = seed_into(make(), setup, index_first);
            for (filter, want) in find_cases() {
                let got = ids_from(&db, filter.clone());
                if got != want {
                    failures.push(format!(
                        "find {filter:?} with {setup:?} (index_first={index_first}): got {got:?}, want {want:?}"
                    ));
                }
            }
            for pred in SQL_CASES {
                let sql = format!("SELECT VALUE c._id FROM c WHERE {pred}");
                let (got, want) = (sql_ids(&db, &sql), sql_ids(&baseline, &sql));
                if got != want {
                    failures.push(format!(
                        "SQL `{pred}` with {setup:?} (index_first={index_first}): got {got:?}, want {want:?}"
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn check_writes<S: Store + Send + Sync + 'static>(make: &dyn Fn() -> S) {
    let everything = all_ids(&seed_into(make(), Setup::None, true));
    let mut failures = Vec::new();
    for setup in SETUPS {
        for (filter, want) in find_cases() {
            let db = seed_into(make(), setup, true);
            let (affected, marked) = update_marked(&db, filter.clone());
            if marked != want || affected != want.len() as u64 {
                failures.push(format!(
                    "update_many {filter:?} with {setup:?}: marked {marked:?} ({affected}), want {want:?}"
                ));
            }

            let db = seed_into(make(), setup, true);
            let (affected, survivors) = delete_survivors(&db, filter.clone());
            let mut expected = everything.clone();
            expected.retain(|id| !want.contains(id));
            if survivors != expected || affected != want.len() as u64 {
                failures.push(format!(
                    "delete_many {filter:?} with {setup:?}: kept {survivors:?} ({affected} deleted), want {expected:?}"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn redb_store() -> (RedbStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = RedbStore::open(&dir.path().join("db.redb")).unwrap();
    (store, dir)
}

/// Keeps every redb temp dir alive until the test ends.
fn with_redb(f: impl FnOnce(&dyn Fn() -> RedbStore)) {
    let dirs = std::cell::RefCell::new(Vec::new());
    let make = || {
        let (store, dir) = redb_store();
        dirs.borrow_mut().push(dir);
        store
    };
    f(&make);
}

#[test]
fn reads_agree_with_and_without_index_memory() {
    check_reads(&MemoryStore::new);
}

#[test]
fn reads_agree_with_and_without_index_redb() {
    with_redb(|make| check_reads(make));
}

#[test]
fn write_filters_agree_with_and_without_index_memory() {
    check_writes(&MemoryStore::new);
}

#[test]
fn write_filters_agree_with_and_without_index_redb() {
    with_redb(|make| check_writes(make));
}

// ── Plans ───────────────────────────────────────────────────────

fn is_full_scan(plan: &str) -> bool {
    plan.lines().any(|l| l.trim_start().starts_with("Scan"))
}

/// A collection whose `f` has never been an array keeps the consumed index
/// equality: an `IndexScan`, no full scan and no recheck `Filter`.
#[test]
fn scalar_only_data_keeps_the_index_plan() {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    create_indexes(&db, &txn, Setup::Scalar);
    db.collection("t")
        .insert_many(vec![
            doc! { "_id": "a", "f": "v" },
            doc! { "_id": "b", "f": "w" },
            doc! { "_id": "c" },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    let plan = explain_find(&db, rawdoc! { "f": "v" });
    assert!(plan.contains("IndexScan"), "{plan}");
    assert!(!is_full_scan(&plan), "{plan}");
    assert!(
        !plan.contains("Filter"),
        "consumed eq keeps no recheck: {plan}"
    );
    assert_eq!(ids_from(&db, rawdoc! { "f": "v" }), ids(&["a"]));
}

/// Once `f` holds an array, a scalar index alone can't serve the equality —
/// the plan falls back to a filtered scan.
#[test]
fn array_valued_field_without_element_index_scans() {
    let db = seed_into(MemoryStore::new(), Setup::Scalar, true);
    let plan = explain_find(&db, rawdoc! { "f": "v" });
    assert!(is_full_scan(&plan), "{plan}");
    let plan = explain_find(&db, rawdoc! { "f": { "$in": ["v", "x"] } });
    assert!(is_full_scan(&plan), "{plan}");
}

/// With the `f.[]` element index too, the equality is the union of the scalar
/// and the element lookups, rechecked.
#[test]
fn array_valued_field_with_element_index_unions_both() {
    let db = seed_into(MemoryStore::new(), Setup::ScalarAndMultikey, true);
    let plan = explain_find(&db, rawdoc! { "f": "v" });
    assert!(!is_full_scan(&plan), "{plan}");
    assert!(plan.contains("IndexMerge"), "{plan}");
    assert!(plan.contains("f.[]"), "{plan}");
    assert!(plan.contains("Filter"), "union is rechecked: {plan}");
}

/// The fallback follows the data: once no document's `f` is an array any more
/// (updated or deleted), the plain index plan comes back.
#[test]
fn index_plan_returns_once_no_array_remains() {
    let db = seed_into(MemoryStore::new(), Setup::Scalar, true);
    assert!(is_full_scan(&explain_find(&db, rawdoc! { "f": "v" })));

    let txn = db.begin(false).unwrap();
    db.collection("t")
        .find(rawdoc! { "_id": "arr_v" })
        .update(doc! { "$set": { "f": "v2" } })
        .execute(&txn)
        .unwrap();
    db.collection("t")
        .find(rawdoc! { "_id": { "$in": ["arr_other", "arr_num"] } })
        .delete()
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    // `empty_arr` is still an array.
    assert!(is_full_scan(&explain_find(&db, rawdoc! { "f": "v" })));

    let txn = db.begin(false).unwrap();
    db.collection("t")
        .find(rawdoc! { "_id": "empty_arr" })
        .update(doc! { "$unset": { "f": "" } })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    let plan = explain_find(&db, rawdoc! { "f": "v" });
    assert!(!is_full_scan(&plan), "{plan}");
    assert!(plan.contains("IndexScan"), "{plan}");
    assert_eq!(ids_from(&db, rawdoc! { "f": "v" }), ids(&["scalar"]));

    // Writing an array again flips it back.
    let txn = db.begin(false).unwrap();
    db.collection("t")
        .insert_many(vec![doc! { "_id": "late", "f": ["v"] }])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    assert!(is_full_scan(&explain_find(&db, rawdoc! { "f": "v" })));
    assert_eq!(
        ids_from(&db, rawdoc! { "f": "v" }),
        ids(&["late", "scalar"])
    );
}

/// Dropping the index drops its array records: arrays removed while the field
/// is unindexed leave nothing stale behind for a re-created index.
#[test]
fn drop_index_clears_array_records() {
    let db = seed_into(MemoryStore::new(), Setup::Scalar, true);
    let txn = db.begin(false).unwrap();
    db.collection("t")
        .indexes()
        .remove("f")
        .execute(&txn)
        .unwrap();
    db.collection("t")
        .find(rawdoc! { "_id": { "$in": ["arr_v", "arr_other", "arr_num", "empty_arr"] } })
        .delete()
        .execute(&txn)
        .unwrap();
    db.collection("t")
        .indexes()
        .create("f", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    let plan = explain_find(&db, rawdoc! { "f": "v" });
    assert!(!is_full_scan(&plan), "{plan}");
    assert_eq!(ids_from(&db, rawdoc! { "f": "v" }), ids(&["scalar"]));
}

// ── Persistence ─────────────────────────────────────────────────

/// The array records live in the store: a reopened redb database, a backup of
/// it, and an export imported into a fresh database all still find the
/// array-valued documents through an index on `f`.
#[test]
fn survives_reopen_backup_and_export_import() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.redb");
    let want = ids(&["scalar", "arr_v"]);
    {
        let db = seed_into(RedbStore::open(&path).unwrap(), Setup::Scalar, true);
        db.backup(dir.path().join("backup.redb")).unwrap();
        db.export(dir.path().join("dump"), ExportOptions::default())
            .unwrap();
    }

    let reopened = DatabaseBuilder::new()
        .open(RedbStore::open(&path).unwrap())
        .unwrap();
    assert_eq!(ids_from(&reopened, rawdoc! { "f": "v" }), want);
    assert!(is_full_scan(&explain_find(&reopened, rawdoc! { "f": "v" })));

    let restored = DatabaseBuilder::new()
        .open(RedbStore::open(&dir.path().join("backup.redb")).unwrap())
        .unwrap();
    assert_eq!(ids_from(&restored, rawdoc! { "f": "v" }), want);

    let imported = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    imported
        .import(dir.path().join("dump"), ImportOptions::default())
        .unwrap();
    assert_eq!(ids_from(&imported, rawdoc! { "f": "v" }), want);
    assert!(is_full_scan(&explain_find(&imported, rawdoc! { "f": "v" })));
}

// ── Queries with no Mongo equality on an indexed field ──────────

/// Indexes `f` and `g`, with an array in `f`.
fn seed_fg() -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let coll = db.collection("t");
    for f in ["f", "g"] {
        coll.indexes()
            .create(f, IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    coll.insert_many(vec![
        doc! { "_id": "a", "f": "v", "g": 1 },
        doc! { "_id": "b", "f": ["v", "w"], "g": 2 },
        doc! { "_id": "c", "f": Bson::Null, "g": 3 },
    ])
    .execute(&txn)
    .unwrap();
    txn.commit().unwrap();
    db
}

/// The planner meta's index list for `seed_fg`, for `mongo_eq_fields`.
fn fg_meta() -> slate_planner::CollectionMeta {
    slate_planner::CollectionMeta {
        indexes: vec!["f".into(), "g".into()],
        pk_path: "_id".into(),
        ..Default::default()
    }
}

/// An `_id` lookup, sorts and plain SQL name no field to check for arrays —
/// so planning them does no array-marker seek — and plan exactly as before the
/// array-marker fix, even though `f` holds an array. (The expected plans were
/// recorded on `main` before the fix.) A `find` range is the exception since
/// #93: it matches array elements, so it names its field like an equality —
/// `g` is array-free and keeps its range scan, `f` is not and scans.
#[test]
fn queries_without_mongo_eq_check_nothing_and_plan_as_before() {
    let db = seed_fg();
    let txn = db.begin(true).unwrap();
    let coll = db.collection("t");
    let meta = fg_meta();

    let ranges: [(RawDocumentBuf, &str, &str); 2] = [
        (
            rawdoc! { "g": { "$gt": 1 } },
            "g",
            "Project c\n  KeyLookup default_cf.t\n    IndexScan default_cf.t.g > 1 forward",
        ),
        (
            rawdoc! { "f": { "$gte": "a", "$lt": "z" } },
            "f",
            "Project c\n  Filter ((c.f >= \"a\") OR ARRAY_ANY_GTE(c.f, \"a\")) AND ((c.f < \"z\") OR ARRAY_ANY_LT(c.f, \"z\"))\n    Scan default_cf.t",
        ),
    ];
    for (filter, field, want) in ranges {
        let query = slate_query::find_to_query(&filter, &slate_db::FindOptions::default()).unwrap();
        assert_eq!(
            slate_planner::mongo_eq_fields(&query, &meta),
            vec![field],
            "{filter:?}"
        );
        assert_eq!(
            coll.find(&filter).explain(&txn).unwrap().trim_end(),
            want,
            "{filter:?}"
        );
    }
    // The array-valued `b` (`f: ["v", "w"]`) is no longer dropped.
    let mut got: Vec<String> = coll
        .find(rawdoc! { "f": { "$gte": "a", "$lt": "z" } })
        .iter_raw(&txn)
        .unwrap()
        .map(|r| r.unwrap().get_str("_id").unwrap().to_string())
        .collect();
    got.sort();
    assert_eq!(got, vec!["a", "b"]);

    let finds: [(RawDocumentBuf, &str); 3] = [
        (
            rawdoc! { "_id": "a" },
            "Project c\n  KeyLookup default_cf.t\n    Values (1 rows)",
        ),
        (
            rawdoc! { "_id": { "$in": ["a", "b"] } },
            "Project c\n  Filter ((c._id = \"a\") OR ARRAY_CONTAINS(c._id, \"a\")) OR ((c._id = \"b\") OR ARRAY_CONTAINS(c._id, \"b\"))\n    Scan default_cf.t",
        ),
        (rawdoc! {}, "Project c\n  Scan default_cf.t"),
    ];
    for (filter, want) in finds {
        let query = slate_query::find_to_query(&filter, &slate_db::FindOptions::default()).unwrap();
        assert!(
            slate_planner::mongo_eq_fields(&query, &meta).is_empty(),
            "{filter:?} should check no field"
        );
        assert_eq!(
            coll.find(&filter).explain(&txn).unwrap().trim_end(),
            want,
            "{filter:?}"
        );
    }

    assert_eq!(
        coll.find(rawdoc! { "g": { "$gt": 0 } })
            .sort("g", slate_db::SortDirection::Asc)
            .explain(&txn)
            .unwrap()
            .trim_end(),
        "Project c\n  Sort c.g ASC\n    KeyLookup default_cf.t\n      IndexScan default_cf.t.g > 0 forward"
    );
    assert_eq!(
        coll.find(rawdoc! { "_id": "a" })
            .delete()
            .explain(&txn)
            .unwrap()
            .trim_end(),
        "Delete default_cf.t\n  Project c\n    KeyLookup default_cf.t\n      Values (1 rows)"
    );

    let sqls = [
        (
            r#"SELECT VALUE c._id FROM c WHERE c._id = "a""#,
            "Project c._id\n  KeyLookup default_cf.t\n    Values (1 rows)",
        ),
        (
            "SELECT VALUE c._id FROM c WHERE c.g > 1",
            "Project c._id\n  IndexScan default_cf.t.g > 1 forward covering",
        ),
        (
            r#"SELECT VALUE c._id FROM c WHERE c.f = "v""#,
            "Project c._id\n  IndexScan default_cf.t.f = \"v\" forward covering",
        ),
        (
            "SELECT VALUE c._id FROM c ORDER BY c.g",
            "Project c._id\n  Sort c.g ASC\n    Scan default_cf.t",
        ),
    ];
    for (sql, want) in sqls {
        let query = slate_sql::parse(sql).unwrap();
        assert!(
            slate_planner::mongo_eq_fields(&query, &meta).is_empty(),
            "{sql} should check no field"
        );
        assert_eq!(
            coll.query(sql).explain(&txn).unwrap().trim_end(),
            want,
            "{sql}"
        );
    }
    txn.rollback().unwrap();
}

/// A Mongo equality or range names exactly its indexed fields — not the pk,
/// not an unindexed field — once each, through `$and`/`$or`/`$in`.
#[test]
fn mongo_eq_fields_names_only_indexed_equalities() {
    let meta = fg_meta();
    let fields = |filter: RawDocumentBuf| {
        let query = slate_query::find_to_query(&filter, &slate_db::FindOptions::default()).unwrap();
        slate_planner::mongo_eq_fields(&query, &meta)
    };
    assert_eq!(fields(rawdoc! { "f": "v" }), vec!["f"]);
    assert_eq!(
        fields(rawdoc! { "f": "v", "g": 2, "_id": "a", "h": 1 }),
        vec!["f", "g"]
    );
    assert_eq!(
        fields(rawdoc! { "$or": [{ "g": 1 }, { "f": { "$in": ["v", "w"] } }] }),
        vec!["g", "f"]
    );
    // A range names its field too (#93), in filter order.
    assert_eq!(
        fields(rawdoc! { "g": { "$gt": 1 }, "f": { "$eq": "v" } }),
        vec!["g", "f"]
    );
    assert!(fields(rawdoc! { "h": "v" }).is_empty());
    assert!(fields(rawdoc! { "h": { "$gt": 1 } }).is_empty());
    assert!(fields(rawdoc! { "_id": { "$gt": "a" } }).is_empty());
    let sql =
        slate_sql::parse(r#"SELECT * FROM c WHERE c.f = "v" OR ARRAY_CONTAINS(c.f, "v")"#).unwrap();
    assert_eq!(slate_planner::mongo_eq_fields(&sql, &meta), vec!["f"]);
}
