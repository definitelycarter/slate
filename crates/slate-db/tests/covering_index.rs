//! Covering index scans (RFC: Covering Index Scans, Part B).
//!
//! When a query reads only an indexed path (and the pk), the scan serves it from
//! index entries and the planner drops the document fetch. The optimization must
//! be **invisible to results**: a covered query returns exactly what the
//! materialized (unindexed → full-scan) plan returns. And it must **not** fire
//! when the query reads anything the entry can't serve — the whole row, an
//! unindexed field, or (for a dotted index like `meta.note`) a parent, extension,
//! or sibling of the indexed path — those keep the `KeyLookup`.
//!
//! These pin both halves: a differential (`indexed == unindexed`) for the value
//! invariant, and `EXPLAIN` assertions that the covering scan actually replaces
//! the `KeyLookup` (so the differential can't pass vacuously by never covering).

use bson::doc;
use bson::raw::RawDocumentBuf;
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder};
use slate_store::MemoryStore;

/// Seed `people` with a scalar `status`, indexed only when `indexed`. The other
/// fields are deliberately present so a covered projection must avoid reading
/// them: `name` (an unindexed sibling), `meta.note` (the deeper-path tripwire),
/// and the `Active` row (case-sensitivity). Row 4 omits `meta` entirely.
fn seed(indexed: bool) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("people").execute(&txn).unwrap();
    if indexed {
        db.collection("people")
            .indexes()
            .create("status", IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    db.collection("people")
        .insert_many(vec![
            doc! { "_id": "1", "status": "active", "name": "ada", "meta": { "note": "x" } },
            doc! { "_id": "2", "status": "inactive", "name": "bob", "meta": { "note": "y" } },
            doc! { "_id": "3", "status": "active", "name": "cy", "meta": { "note": "z" } },
            doc! { "_id": "4", "status": "Active", "name": "dee" },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

/// Run `find(filter, columns)` and return the result documents sorted by `_id`
/// (the two plans stream rows in different orders, so sort before comparing).
fn find_sorted(
    db: &Database<MemoryStore>,
    filter: bson::Document,
    columns: Option<Vec<String>>,
) -> Vec<RawDocumentBuf> {
    let txn = db.begin(true).unwrap();
    let coll = db.collection("people");
    let mut builder = coll.find(filter);
    if let Some(columns) = columns {
        builder = builder.project(columns);
    }
    let mut docs = builder
        .iter_raw(&txn)
        .unwrap()
        .collect::<Result<Vec<RawDocumentBuf>, _>>()
        .unwrap();
    docs.sort_by_key(id_of);
    docs
}

/// The `_id` string of a result document (empty when absent).
fn id_of(doc: &RawDocumentBuf) -> String {
    doc.get_str("_id").unwrap_or_default().to_string()
}

/// Run SQL and return result values sorted by their debug form (heterogeneous
/// values across queries — documents, strings — so a canonical string sort).
fn query_sorted(db: &Database<MemoryStore>, sql: &str) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    let mut out = db
        .collection("people")
        .query(sql)
        .iter::<bson::Bson>(&txn)
        .unwrap()
        .map(|r| format!("{:?}", r.unwrap()))
        .collect::<Vec<_>>();
    out.sort();
    out
}

fn explain(db: &Database<MemoryStore>, sql: &str) -> String {
    let txn = db.begin(true).unwrap();
    db.collection("people").query(sql).explain(&txn).unwrap()
}

// ── The value invariant: covered == materialized ────────────────────────────

#[test]
fn covered_projection_matches_materialized() {
    let filter = doc! { "status": "active" };
    let columns = Some(vec!["status".to_string()]);
    let covered = find_sorted(&seed(true), filter.clone(), columns.clone());
    let materialized = find_sorted(&seed(false), filter, columns);

    // Same rows, byte-for-byte (the projection rebuilds `{_id, status}` in both
    // plans; the synthesized row is only the Project's input).
    assert_eq!(covered, materialized);
    // Sanity: the two `active` rows, projected to just `_id` + `status`.
    assert_eq!(covered.len(), 2);
    for d in &covered {
        assert_eq!(d.iter().count(), 2, "projected only _id + status: {d:?}");
        assert!(d.get_str("_id").is_ok(), "carries the pk: {d:?}");
        assert!(
            d.get_str("status").is_ok(),
            "carries the indexed field: {d:?}"
        );
    }
}

#[test]
fn covered_range_projection_matches_materialized() {
    // A range predicate on the indexed field is still covered (the synthesized
    // value passes the executor's in-scan post-filter, and the projection reads
    // only `status`).
    let filter = doc! { "status": { "$gte": "a" } };
    let columns = Some(vec!["status".to_string()]);
    assert_eq!(
        find_sorted(&seed(true), filter.clone(), columns.clone()),
        find_sorted(&seed(false), filter, columns),
    );
}

#[test]
fn bail_cases_match_materialized() {
    // Whole row, an unindexed field, and a deeper path: each must return the same
    // values with or without the index (the pass bails, keeping the fetch).
    for sql in [
        "SELECT VALUE c FROM c WHERE c.status = 'active'",
        "SELECT VALUE c.name FROM c WHERE c.status = 'active'",
        "SELECT VALUE c.meta.note FROM c WHERE c.status = 'active'",
    ] {
        assert_eq!(
            query_sorted(&seed(true), sql),
            query_sorted(&seed(false), sql),
            "indexed/unindexed mismatch for `{sql}`",
        );
    }
}

// ── The plan actually changes: covering replaces the KeyLookup ───────────────

#[test]
fn covered_query_plan_drops_key_lookup() {
    let plan = explain(
        &seed(true),
        "SELECT VALUE c.status FROM c WHERE c.status = 'active'",
    );
    assert!(
        plan.contains("covering"),
        "expected a covering scan:\n{plan}"
    );
    assert!(
        !plan.contains("KeyLookup"),
        "a covered plan must drop the KeyLookup:\n{plan}"
    );
}

#[test]
fn covered_plan_keeps_a_retained_residual_filter() {
    // STARTSWITH keeps a residual Filter on the indexed field; covering still
    // applies (the Filter reads `status` from the synthesized row).
    let plan = explain(
        &seed(true),
        "SELECT VALUE c.status FROM c WHERE STARTSWITH(c.status, 'a')",
    );
    assert!(
        plan.contains("covering"),
        "expected a covering scan:\n{plan}"
    );
    assert!(
        plan.contains("Filter"),
        "expected the retained residual:\n{plan}"
    );
    assert!(!plan.contains("KeyLookup"), "covered, no fetch:\n{plan}");
}

#[test]
fn whole_row_query_keeps_key_lookup() {
    let plan = explain(
        &seed(true),
        "SELECT VALUE c FROM c WHERE c.status = 'active'",
    );
    assert!(
        !plan.contains("covering"),
        "whole-row read must not cover:\n{plan}"
    );
    assert!(
        plan.contains("KeyLookup"),
        "whole-row read needs the fetch:\n{plan}"
    );
}

#[test]
fn unindexed_field_query_keeps_key_lookup() {
    let plan = explain(
        &seed(true),
        "SELECT VALUE c.name FROM c WHERE c.status = 'active'",
    );
    assert!(
        !plan.contains("covering"),
        "reading `name` can't cover:\n{plan}"
    );
    assert!(
        plan.contains("KeyLookup"),
        "must fetch to read `name`:\n{plan}"
    );
}

// ── Dotted-path covering: nested synthesis, exact-path match ─────────────────

/// Seed `people` with a nested `meta.{note,tag}`, indexed at `meta.note` only
/// when `indexed`. Two rows share note `x`; row 4 omits `meta` entirely (a
/// missing indexed path). The sibling `meta.tag` and the parent `meta` exercise
/// the not-covered dotted shapes; `name` is an unindexed top-level sibling.
fn seed_dotted(indexed: bool) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("people").execute(&txn).unwrap();
    if indexed {
        db.collection("people")
            .indexes()
            .create("meta.note", IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    db.collection("people")
        .insert_many(vec![
            doc! { "_id": "1", "meta": { "note": "x", "tag": "t1" }, "name": "ada" },
            doc! { "_id": "2", "meta": { "note": "y", "tag": "t2" }, "name": "bob" },
            doc! { "_id": "3", "meta": { "note": "x", "tag": "t3" }, "name": "cy" },
            doc! { "_id": "4", "name": "dee" },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

#[test]
fn covered_dotted_projection_matches_materialized() {
    // Index on `meta.note`; reading only `c.meta.note` covers and synthesizes
    // `{meta: {note}}`. The covered values must match the materialized plan.
    let sql = "SELECT VALUE c.meta.note FROM c WHERE c.meta.note = 'x'";
    let covered = query_sorted(&seed_dotted(true), sql);
    assert_eq!(covered, query_sorted(&seed_dotted(false), sql));
    // Sanity: the two `x` rows (1 and 3).
    assert_eq!(covered.len(), 2, "two rows share note `x`: {covered:?}");
}

#[test]
fn covered_dotted_query_plan_drops_key_lookup() {
    let plan = explain(
        &seed_dotted(true),
        "SELECT VALUE c.meta.note FROM c WHERE c.meta.note = 'x'",
    );
    assert!(
        plan.contains("covering"),
        "expected a covering scan:\n{plan}"
    );
    assert!(!plan.contains("KeyLookup"), "covered, no fetch:\n{plan}");
}

#[test]
fn dotted_bail_cases_match_materialized() {
    // Parent subdoc, an extension past the scalar, and a sibling path: each must
    // bail (keep the fetch) and return identical values indexed vs unindexed.
    for sql in [
        "SELECT VALUE c.meta FROM c WHERE c.meta.note = 'x'",
        "SELECT VALUE c.meta.note.deeper FROM c WHERE c.meta.note = 'x'",
        "SELECT VALUE c.meta.tag FROM c WHERE c.meta.note = 'x'",
    ] {
        assert_eq!(
            query_sorted(&seed_dotted(true), sql),
            query_sorted(&seed_dotted(false), sql),
            "indexed/unindexed mismatch for `{sql}`",
        );
    }
}

#[test]
fn dotted_parent_subdoc_keeps_key_lookup() {
    // Projecting the whole `c.meta` subdoc needs more than `meta.note` carries.
    let plan = explain(
        &seed_dotted(true),
        "SELECT VALUE c.meta FROM c WHERE c.meta.note = 'x'",
    );
    assert!(
        !plan.contains("covering"),
        "parent subdoc must not cover:\n{plan}"
    );
    assert!(
        plan.contains("KeyLookup"),
        "needs the fetch for the whole subdoc:\n{plan}"
    );
}

#[test]
fn dotted_sibling_keeps_key_lookup() {
    // `c.meta.tag` is a sibling of the indexed `meta.note` — not covered.
    let plan = explain(
        &seed_dotted(true),
        "SELECT VALUE c.meta.tag FROM c WHERE c.meta.note = 'x'",
    );
    assert!(
        !plan.contains("covering"),
        "sibling path must not cover:\n{plan}"
    );
    assert!(
        plan.contains("KeyLookup"),
        "needs the fetch for `meta.tag`:\n{plan}"
    );
}

// ── Compound: null and undefined components ─────────────────────────────────

/// Seed `people` with a compound index on `["status", "rank"]` (when `indexed`)
/// over rows whose `rank` is a number, null, missing, an array or a
/// sub-document, plus rows whose `status` is null or missing. A covered scan
/// rebuilds a null component from the entry; it can't rebuild an undefined one
/// (missing / array / sub-document), so it must fetch those rows.
fn seed_compound(indexed: bool) -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("people").execute(&txn).unwrap();
    if indexed {
        db.collection("people")
            .indexes()
            .create(["status", "rank"], IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    db.collection("people")
        .insert_many(vec![
            doc! { "_id": "1", "status": "active", "rank": 3, "name": "ada" },
            doc! { "_id": "2", "status": "active", "rank": bson::Bson::Null },
            doc! { "_id": "3", "status": "active", "name": "cy" },
            doc! { "_id": "4", "status": "active", "rank": [1, 2] },
            doc! { "_id": "5", "status": "active", "rank": { "tier": 1 } },
            doc! { "_id": "6", "status": bson::Bson::Null, "rank": 3 },
            doc! { "_id": "7", "rank": 3 },
            doc! { "_id": "8", "status": "inactive", "rank": 1 },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

/// Queries that read only `status`, `rank` and the pk — so they are covered —
/// over rows with null and undefined components.
const COMPOUND_COVERED: [&str; 6] = [
    "SELECT c.status, c.rank FROM c WHERE c.status = 'active'",
    "SELECT c._id, c.rank FROM c WHERE c.status = 'active'",
    "SELECT VALUE c.rank FROM c WHERE c.status = 'active'",
    "SELECT VALUE c.rank FROM c WHERE c.status >= 'a'",
    "SELECT c.status, c.rank FROM c WHERE c.status = 'active' AND c.rank > 0",
    "SELECT c.status, c.rank FROM c WHERE c.status = 'active' ORDER BY c.rank",
];

#[test]
fn covered_compound_with_null_and_undefined_components_matches_materialized() {
    for sql in COMPOUND_COVERED {
        assert_eq!(
            query_sorted(&seed_compound(true), sql),
            query_sorted(&seed_compound(false), sql),
            "covered/materialized mismatch for `{sql}`",
        );
    }
    // Sanity: the null and undefined rows are in the result, not dropped.
    let rows = query_sorted(
        &seed_compound(true),
        "SELECT c._id, c.rank FROM c WHERE c.status = 'active'",
    );
    assert_eq!(rows.len(), 5, "{rows:?}");
}

#[test]
fn compound_queries_over_null_and_undefined_components_are_covered() {
    // The differential above would pass vacuously if these never covered.
    for sql in COMPOUND_COVERED {
        let plan = explain(&seed_compound(true), sql);
        assert!(
            plan.contains("CompoundIndexScan") && plan.contains("covering"),
            "expected a covering compound scan for `{sql}`:\n{plan}"
        );
        assert!(!plan.contains("KeyLookup"), "`{sql}`:\n{plan}");
    }
}
