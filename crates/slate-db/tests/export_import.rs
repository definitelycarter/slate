//! Cross-backend logical export / import (the Logical Export / Import RFC's
//! headline payoff), exercised through the public `slate-db` API.
//!
//! Physical backup can only restore by the same backend; a logical dump is
//! backend-neutral. The tests here export a populated **redb** database and import
//! it into a fresh database on a different backend, asserting that both documents
//! and catalog survive — the migration path physical backup can't serve. The
//! in-memory destination always runs; the flagship **RocksDB** one needs the
//! `rocksdb` feature.

use bson::{Decimal128, doc, oid::ObjectId};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, ExportOptions, ImportOptions};
#[cfg(feature = "rocksdb")]
use slate_store::RocksStore;
use slate_store::{MemoryStore, RedbStore, Store};
use std::str::FromStr;

/// Populate a database with two collections, indexes (one unique), custom
/// pk/ttl paths, and BSON-specific types whose lossless survival is the point of
/// the BSON canonical format.
fn populate<S: Store + Send + Sync + 'static>(db: &Database<S>) {
    let txn = db.begin(false).unwrap();

    db.collections().create("users").execute(&txn).unwrap();
    let users = db.collection("users");
    users
        .indexes()
        .create("city", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    users
        .indexes()
        .create("email", IndexOptions::unique())
        .execute(&txn)
        .unwrap();
    users
        .insert_many(vec![
            doc! { "_id": "1", "name": "ada", "city": "London", "email": "ada@x.io",
            "joined": bson::DateTime::from_millis(1_700_000_000_000),
            "oid": ObjectId::from_str("64a9c0ffee0000000000beef").unwrap(),
            "balance": Decimal128::from_str("9999.99").unwrap() },
            doc! { "_id": "2", "name": "alan", "city": "London", "email": "alan@x.io" },
            doc! { "_id": "3", "name": "grace", "city": "York", "email": "grace@x.io" },
        ])
        .execute(&txn)
        .unwrap();

    db.collections()
        .create("events")
        .pk_path("key")
        .ttl_path("expires")
        .execute(&txn)
        .unwrap();
    db.collection("events")
        .insert_many(vec![
            doc! { "key": "e1", "kind": "click" },
            doc! { "key": "e2", "kind": "view" },
        ])
        .execute(&txn)
        .unwrap();

    txn.commit().unwrap();
}

/// Sorted-by-pk documents of one collection, for order-independent comparison.
fn docs<S: Store>(db: &Database<S>, collection: &str, pk: &str) -> Vec<bson::Document> {
    let txn = db.begin(true).unwrap();
    let mut out: Vec<bson::Document> = db
        .collection(collection)
        .find(doc! {})
        .iter::<bson::Document>(&txn)
        .unwrap()
        .map(|d| d.unwrap())
        .collect();
    txn.rollback().unwrap();
    out.sort_by(|a, b| {
        let ka = a.get(pk).and_then(|v| v.as_str()).unwrap_or("");
        let kb = b.get(pk).and_then(|v| v.as_str()).unwrap_or("");
        ka.cmp(kb)
    });
    out
}

/// Export a populated redb database, import it into `dst_store`, and assert that
/// documents, catalog, and index-driven queries all survive the move.
fn assert_round_trip_from_redb<S: Store + Send + Sync + 'static>(dst_store: S) {
    let src_dir = tempfile::tempdir().unwrap();
    let dump_dir = tempfile::tempdir().unwrap();

    // Source: a populated redb database.
    let src = DatabaseBuilder::new()
        .open(RedbStore::open(&src_dir.path().join("src.redb")).unwrap())
        .unwrap();
    populate(&src);

    // Export to a backend-neutral logical dump.
    let report = src
        .export(dump_dir.path(), ExportOptions::default())
        .unwrap();
    assert_eq!(report.total_documents(), 5);

    // Destination: a fresh database on a different backend entirely.
    let dst = DatabaseBuilder::new().open(dst_store).unwrap();
    let imported = dst
        .import(dump_dir.path(), ImportOptions::default())
        .unwrap();
    assert_eq!(imported.total_documents(), 5);

    // Documents are identical across backends, BSON-specific types included.
    assert_eq!(docs(&src, "users", "_id"), docs(&dst, "users", "_id"));
    assert_eq!(docs(&src, "events", "key"), docs(&dst, "events", "key"));

    // Catalog is identical — the manifest carried the full definition.
    for (collection, _pk) in [("users", "_id"), ("events", "key")] {
        let src_txn = src.begin(true).unwrap();
        let s = src.collection(collection).schema(&src_txn).unwrap();
        let dst_txn = dst.begin(true).unwrap();
        let d = dst.collection(collection).schema(&dst_txn).unwrap();
        assert_eq!(s, d, "schema mismatch for {collection}");
    }

    // The rebuilt `city` index drives a query on the destination side.
    let txn = dst.begin(true).unwrap();
    let names: Vec<String> = dst
        .collection("users")
        .query("SELECT VALUE c.name FROM c WHERE c.city = 'London' ORDER BY c.name")
        .iter::<String>(&txn)
        .unwrap()
        .map(|n| n.unwrap())
        .collect();
    txn.rollback().unwrap();
    assert_eq!(names, vec!["ada".to_string(), "alan".to_string()]);
}

#[test]
fn redb_to_memory_round_trip() {
    assert_round_trip_from_redb(MemoryStore::new());
}

#[cfg(feature = "rocksdb")]
#[test]
fn redb_to_rocksdb_round_trip() {
    let dst_dir = tempfile::tempdir().unwrap();
    assert_round_trip_from_redb(RocksStore::open(dst_dir.path()).unwrap());
}

// ── Full-schema round trip: compound / vector indexes and bindings ──────────
//
// The catalog is more than key paths and single-field indexes: a collection can
// carry compound indexes, vector indexes (with dims / metric / element width),
// and validator / trigger / UDF bindings. A logical dump must carry all of it,
// or an imported database silently answers differently — a compound query
// returns nothing, a kNN query falls back to a full scan, and a validator stops
// guarding writes with no error.

mod full_schema {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bson::{Bson, doc};
    use slate_db::v2::{
        IndexOptions, TriggerFunction, UdfFunction, ValidatorFunction, VectorIndexOptions,
    };
    use slate_db::{
        BindingKind, Database, DatabaseBuilder, DbError, ExportOptions, ImportOptions, Manifest,
        TriggerCtx, UdfError, ValidatorCtx, Value, VectorMetric, Verdict,
    };
    use slate_store::{MemoryStore, RedbStore, Store};

    const ITEMS: &str = "items";

    /// A native UDF: double arg 0.
    fn double(args: &[Value]) -> Result<Value, UdfError> {
        match args.first().and_then(Value::as_bson) {
            Some(Bson::Int32(i)) => Ok(Value::defined(f64::from(*i) * 2.0)),
            Some(Bson::Int64(i)) => Ok(Value::defined(*i as f64 * 2.0)),
            Some(Bson::Double(d)) => Ok(Value::defined(d * 2.0)),
            _ => Err(UdfError::InvalidArgument {
                name: "double".to_string(),
                message: "expected a number".to_string(),
            }),
        }
    }

    /// A builder with the same native code registered on both sides of the
    /// round trip: a `non_negative_qty` validator, a write-counting trigger, and
    /// the `double` UDF. Returns the trigger's counter so a test can observe it.
    fn builder() -> (DatabaseBuilder, Arc<AtomicUsize>) {
        let fired = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&fired);
        let builder = DatabaseBuilder::new()
            .with_validator("non_negative_qty", |ctx: &ValidatorCtx<'_>| {
                match ctx.doc().get_i32("qty") {
                    Ok(q) if q < 0 => Ok(Verdict::reject("qty must be >= 0")),
                    _ => Ok(Verdict::Accept),
                }
            })
            .with_trigger("count_writes", move |_: &TriggerCtx<'_>| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .with_udf("double", double);
        (builder, fired)
    }

    /// Define the full schema on `ITEMS` and load a few documents.
    fn populate<S: Store + Send + Sync + 'static>(db: &Database<S>) {
        let txn = db.begin(false).unwrap();
        db.collections().create(ITEMS).execute(&txn).unwrap();
        let items = db.collection(ITEMS);
        let indexes = items.indexes();
        indexes
            .create(["city", "age"], IndexOptions::default())
            .execute(&txn)
            .unwrap();
        indexes
            .create(["org", "handle"], IndexOptions::unique())
            .execute(&txn)
            .unwrap();
        indexes
            .create("sku", IndexOptions::unique())
            .execute(&txn)
            .unwrap();
        // No document has a `nick`: only a sparse index lets them coexist.
        indexes
            .create("nick", IndexOptions::unique().sparse())
            .execute(&txn)
            .unwrap();
        indexes
            .create(
                "embedding",
                VectorIndexOptions::float32(3, VectorMetric::Cosine),
            )
            .execute(&txn)
            .unwrap();
        indexes
            .create(
                "thumb",
                VectorIndexOptions::int8(3, VectorMetric::Euclidean),
            )
            .execute(&txn)
            .unwrap();
        items
            .validators()
            .create(
                "qty_check",
                ValidatorFunction::from_name("non_negative_qty"),
            )
            .execute(&txn)
            .unwrap();
        items
            .triggers()
            .create("audit", TriggerFunction::from_name("count_writes"))
            .execute(&txn)
            .unwrap();
        items
            .functions()
            .create("double", UdfFunction::from_name("double"))
            .execute(&txn)
            .unwrap();
        items
            .insert_many(vec![
                doc! { "_id": "a", "city": "London", "age": 30, "org": "o1", "handle": "ada",
                "sku": "s1", "qty": 1, "embedding": [1.0, 0.0, 0.0], "thumb": [1.0, 0.0, 0.0] },
                doc! { "_id": "b", "city": "London", "age": 40, "org": "o1", "handle": "alan",
                "sku": "s2", "qty": 2, "embedding": [0.0, 1.0, 0.0], "thumb": [0.0, 1.0, 0.0] },
                doc! { "_id": "c", "city": "York", "age": 30, "org": "o2", "handle": "ada",
                "sku": "s3", "qty": 3, "embedding": [0.0, 0.0, 1.0], "thumb": [0.0, 0.0, 1.0] },
            ])
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
    }

    fn read_manifest(dir: &std::path::Path) -> Manifest {
        let bytes = std::fs::read(dir.join("manifest.bson")).unwrap();
        bson::deserialize_from_slice(&bytes).unwrap()
    }

    fn query_strings<S: Store>(db: &Database<S>, sql: &str) -> Vec<String> {
        let txn = db.begin(true).unwrap();
        let out = db
            .collection(ITEMS)
            .query(sql)
            .iter::<String>(&txn)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        txn.rollback().unwrap();
        out
    }

    fn explain<S: Store>(db: &Database<S>, sql: &str) -> String {
        let txn = db.begin(true).unwrap();
        let plan = db.collection(ITEMS).query(sql).explain(&txn).unwrap();
        txn.rollback().unwrap();
        plan
    }

    /// Export `src`, import into a fresh memory database with the same native
    /// code, and return it with its trigger counter.
    fn export_import<S: Store + Send + Sync + 'static>(
        src: &Database<S>,
    ) -> (Database<MemoryStore>, Arc<AtomicUsize>, tempfile::TempDir) {
        let dump = tempfile::tempdir().unwrap();
        src.export(dump.path(), ExportOptions::default()).unwrap();
        let (b, fired) = builder();
        let dst = b.open(MemoryStore::new()).unwrap();
        dst.import(dump.path(), ImportOptions::default()).unwrap();
        (dst, fired, dump)
    }

    fn memory_source() -> Database<MemoryStore> {
        let (b, _) = builder();
        let db = b.open(MemoryStore::new()).unwrap();
        populate(&db);
        db
    }

    #[test]
    fn schema_round_trips_through_a_second_export() {
        // Export → import → export again: the two manifests must be identical,
        // so nothing in the catalog was dropped or reshaped on the way through.
        let src = memory_source();
        let (dst, _, first) = export_import(&src);
        let second = tempfile::tempdir().unwrap();
        dst.export(second.path(), ExportOptions::default()).unwrap();
        assert_eq!(read_manifest(first.path()), read_manifest(second.path()));

        // And the catalog read straight off each side agrees, bindings included.
        let s = src.begin(true).unwrap();
        let d = dst.begin(true).unwrap();
        assert_eq!(
            src.collection(ITEMS).schema(&s).unwrap(),
            dst.collection(ITEMS).schema(&d).unwrap()
        );
        assert_eq!(
            src.collection(ITEMS).validators().list(&s).unwrap(),
            dst.collection(ITEMS).validators().list(&d).unwrap()
        );
        assert_eq!(
            src.collection(ITEMS).triggers().list(&s).unwrap(),
            dst.collection(ITEMS).triggers().list(&d).unwrap()
        );
        assert_eq!(
            src.collection(ITEMS).functions().list(&s).unwrap(),
            dst.collection(ITEMS).functions().list(&d).unwrap()
        );
        assert_eq!(
            dst.collection(ITEMS).validators().list(&d).unwrap(),
            vec![("qty_check".to_string(), "non_negative_qty".to_string())]
        );
    }

    #[test]
    fn compound_index_is_rebuilt_as_compound() {
        let src = memory_source();
        let (dst, _, _dump) = export_import(&src);
        let sql = "SELECT VALUE c._id FROM c WHERE c.city = 'London' AND c.age = 30";
        let plan = explain(&dst, sql);
        assert!(
            plan.contains("CompoundIndexScan"),
            "expected the compound index to drive the query: {plan}"
        );
        assert_eq!(query_strings(&dst, sql), vec!["a".to_string()]);
    }

    #[test]
    fn unique_compound_index_is_enforced() {
        let src = memory_source();
        let (dst, _, _dump) = export_import(&src);
        let txn = dst.begin(false).unwrap();
        let err = dst
            .collection(ITEMS)
            .insert_one(doc! { "_id": "z", "org": "o1", "handle": "ada", "sku": "s9" })
            .execute(&txn);
        assert!(
            matches!(err, Err(DbError::UniqueViolation { .. })),
            "expected a compound unique violation, got {err:?}"
        );
        // Same handle in a different org is fine.
        dst.collection(ITEMS)
            .insert_one(doc! { "_id": "y", "org": "o3", "handle": "ada", "sku": "s8" })
            .execute(&txn)
            .unwrap();
        txn.rollback().unwrap();
    }

    #[test]
    fn sparse_unique_index_round_trips() {
        let src = memory_source();
        let (dst, _, dump) = export_import(&src);
        let manifest = read_manifest(dump.path());
        let nick = manifest.collections[0]
            .indexes
            .iter()
            .find(|index| index.fields == ["nick"])
            .unwrap();
        assert!(nick.unique && nick.sparse);
        assert!(
            manifest.collections[0]
                .indexes
                .iter()
                .filter(|index| index.fields != ["nick"])
                .all(|index| !index.sparse)
        );

        let txn = dst.begin(false).unwrap();
        let schema = dst.collection(ITEMS).schema(&txn).unwrap();
        assert_eq!(schema.sparse_indexes, vec!["nick".to_string()]);
        // Still sparse: missing is skipped, but null claims the null slot.
        let items = dst.collection(ITEMS);
        items
            .insert_one(doc! { "_id": "y", "org": "o3", "handle": "y", "sku": "s8", "nick": null })
            .execute(&txn)
            .unwrap();
        let err = items
            .insert_one(doc! { "_id": "z", "org": "o3", "handle": "z", "sku": "s9", "nick": null })
            .execute(&txn);
        assert!(
            matches!(err, Err(DbError::UniqueViolation { .. })),
            "expected a null-slot violation, got {err:?}"
        );
        txn.rollback().unwrap();
    }

    #[test]
    fn vector_indexes_are_rebuilt_with_their_options() {
        let src = memory_source();
        let (dst, _, _dump) = export_import(&src);

        // float32 / cosine on `embedding`.
        let sql = "SELECT VALUE c._id FROM c \
                   ORDER BY VECTORDISTANCE(c.embedding, [0.0, 1.0, 0.0]) DESC LIMIT 1";
        let plan = explain(&dst, sql);
        assert!(
            plan.contains("VectorTopK") && plan.contains("embedding cosine"),
            "expected the float32 vector index to drive the kNN: {plan}"
        );
        assert_eq!(query_strings(&dst, sql), vec!["b".to_string()]);

        // int8 / euclidean on `thumb` — the quantized kind and the metric survive.
        let sql = "SELECT VALUE c._id FROM c \
                   ORDER BY VECTORDISTANCE(c.thumb, [0.0, 0.0, 1.0]) LIMIT 1";
        let plan = explain(&dst, sql);
        assert!(
            plan.contains("VectorTopK") && plan.contains("thumb euclidean"),
            "expected the int8 vector index to drive the kNN: {plan}"
        );
        assert_eq!(query_strings(&dst, sql), vec!["c".to_string()]);

        // The declared dimensionality is enforced again on the destination.
        let txn = dst.begin(false).unwrap();
        let err = dst
            .collection(ITEMS)
            .insert_one(doc! { "_id": "w", "sku": "s7", "embedding": [1.0, 2.0] })
            .execute(&txn);
        assert!(
            err.is_err(),
            "a 2-dim vector must be rejected by the 3-dim index"
        );
        txn.rollback().unwrap();
    }

    #[test]
    fn validator_trigger_and_udf_bindings_survive() {
        let src = memory_source();
        let (dst, fired, _dump) = export_import(&src);
        assert!(dst.dangling_bindings().is_empty());

        // The UDF binding resolves.
        let txn = dst.begin(true).unwrap();
        let mut doubled: Vec<f64> = dst
            .collection(ITEMS)
            .query("SELECT VALUE udf.double(c.qty) FROM c")
            .iter::<f64>(&txn)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        txn.rollback().unwrap();
        doubled.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(doubled, vec![2.0, 4.0, 6.0]);

        // The validator still guards writes, and the trigger still fires.
        let before = fired.load(Ordering::SeqCst);
        let txn = dst.begin(false).unwrap();
        let rejected = dst
            .collection(ITEMS)
            .insert_one(doc! { "_id": "neg", "sku": "s-neg", "qty": -1 })
            .execute(&txn);
        assert!(
            rejected.is_err(),
            "the imported validator must reject a negative qty"
        );
        dst.collection(ITEMS)
            .insert_one(doc! { "_id": "ok", "sku": "s-ok", "qty": 5 })
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
        assert!(
            fired.load(Ordering::SeqCst) > before,
            "the imported trigger must fire on a write"
        );
    }

    #[test]
    fn unregistered_binding_target_is_reported_as_dangling() {
        // Import into a database that registers none of the native code: the
        // bindings are recreated anyway (bindings are lazy), surface through
        // `dangling_bindings()`, and the validator blocks writes fail-safe —
        // the existing behaviour for any unresolved binding.
        let src = memory_source();
        let dump = tempfile::tempdir().unwrap();
        src.export(dump.path(), ExportOptions::default()).unwrap();
        let dst = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
        dst.import(dump.path(), ImportOptions::default()).unwrap();

        let kinds: Vec<(BindingKind, String)> = dst
            .dangling_bindings()
            .into_iter()
            .map(|d| (d.kind, d.func))
            .collect();
        assert_eq!(
            kinds,
            vec![
                (BindingKind::Udf, "double".to_string()),
                (BindingKind::Validator, "non_negative_qty".to_string()),
                (BindingKind::Trigger, "count_writes".to_string()),
            ]
        );

        let txn = dst.begin(false).unwrap();
        let blocked = dst
            .collection(ITEMS)
            .insert_one(doc! { "_id": "x", "sku": "s-x", "qty": 1 })
            .execute(&txn);
        assert!(blocked.is_err(), "a dangling validator must block writes");
        txn.rollback().unwrap();
    }

    #[test]
    fn redb_source_round_trips_full_schema() {
        let dir = tempfile::tempdir().unwrap();
        let (b, _) = builder();
        let src = b
            .open(RedbStore::open(&dir.path().join("src.redb")).unwrap())
            .unwrap();
        populate(&src);
        let (dst, _, first) = export_import(&src);
        let second = tempfile::tempdir().unwrap();
        dst.export(second.path(), ExportOptions::default()).unwrap();
        assert_eq!(read_manifest(first.path()), read_manifest(second.path()));
        assert!(
            explain(
                &dst,
                "SELECT VALUE c._id FROM c WHERE c.city = 'London' AND c.age = 30"
            )
            .contains("CompoundIndexScan")
        );
    }
}
