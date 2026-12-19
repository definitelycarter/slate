#![allow(dead_code)]

use bson::raw::RawDocumentBuf;
use bson::rawdoc;
use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;
use slate_db::DatabaseBuilder;
use slate_db::bench::Database;
use slate_db::v2::{IndexOptions, TriggerFunction, UdfFunction, ValidatorFunction};
use slate_db::{TriggerCtx, TriggerError, UdfError, ValidatorCtx, ValidatorError, Value, Verdict};
use slate_store::{MemoryStore, RedbStore, Store};

// ── Constants ───────────────────────────────────────────────

pub const STATUSES: &[&str] = &["active", "rejected"];
pub const REC1: &[&str] = &["ProductA", "ProductB", "ProductC"];
pub const REC2: &[&str] = &["ProductX", "ProductY", "ProductZ"];
pub const REC3: &[&str] = &["Widget1", "Widget2", "Widget3"];
pub const TAGS: &[&str] = &[
    "renewal_due",
    "high_value",
    "churning",
    "new_customer",
    "enterprise",
];

// ── Helpers ─────────────────────────────────────────────────

pub fn generate_docs(n: usize) -> Vec<RawDocumentBuf> {
    (0..n)
        .map(|i| {
            rawdoc! {
                "_id": format!("rec-{i}"),
                "name": format!("User {i}"),
                "status": if i % 2 == 0 { "active" } else { "rejected" },
                "contacts_count": (i % 100) as i32,
                "product_recommendation1": "ProductA",
            }
        })
        .collect()
}

pub fn db_builder() -> DatabaseBuilder {
    DatabaseBuilder::new()
}

/// Create a seeded MemoryStore-backed Engine with `n` documents and indexes
/// on `status` and `contacts_count`.
pub fn seeded_engine(n: usize) -> Database<MemoryStore> {
    let engine = db_builder().open(MemoryStore::new()).unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("test").execute(&txn).unwrap();
    engine
        .collection("test")
        .indexes()
        .create("status", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    engine
        .collection("test")
        .indexes()
        .create("contacts_count", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    let docs: Vec<bson::Document> = (0..n)
        .map(|i| {
            bson::doc! {
                "_id": format!("rec-{i}"),
                "name": format!("User {i}"),
                "status": if i % 2 == 0 { "active" } else { "rejected" },
                "contacts_count": (i % 100) as i32,
                "product_recommendation1": "ProductA",
            }
        })
        .collect();
    engine
        .collection("test")
        .insert_many(docs)
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    engine
}

/// A native UDF `double(x) = x * 2` — the same argument shape as a built-in
/// scalar function, so the bench's `udf` vs `builtin` cases differ only in the
/// per-row call.
fn double_udf(args: &[Value]) -> Result<Value, UdfError> {
    let x = args
        .first()
        .and_then(Value::as_bson)
        .and_then(|b| match b {
            bson::Bson::Int32(i) => Some(i64::from(*i)),
            bson::Bson::Int64(i) => Some(*i),
            _ => None,
        })
        .unwrap_or(0);
    Ok(Value::defined(x * 2))
}

/// An engine with `n` docs (numeric field `x`), the native UDF `double`
/// registered in the bag, and a binding `udf.double -> double` on the
/// collection — for the UDF query scenario (`SELECT VALUE udf.double(c.x)`).
pub fn udf_engine(n: usize) -> Database<MemoryStore> {
    let engine = db_builder()
        .with_udf("double", double_udf)
        .open(MemoryStore::new())
        .unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("test").execute(&txn).unwrap();
    engine
        .collection("test")
        .functions()
        .create("double", UdfFunction::from_name("double"))
        .execute(&txn)
        .unwrap();
    let docs: Vec<bson::Document> = (0..n)
        .map(|i| bson::doc! { "_id": format!("rec-{i}"), "x": (i % 100) as i32 })
        .collect();
    engine
        .collection("test")
        .insert_many(docs)
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    engine
}

/// A pass-through native validator — accepts every document. Lets the write
/// bench isolate the per-write validator dispatch cost (building the ctx, the
/// `catch_unwind`, the trait call) from any real validation logic.
fn accept_all(_: &ValidatorCtx<'_>) -> Result<Verdict, ValidatorError> {
    Ok(Verdict::Accept)
}

/// An engine with the collection `bench`, optionally guarded by one bound
/// pass-through native validator (`accept_all`). `validated == true` is the
/// `native` arm of the insert-validator bench; `false` is the `none` baseline —
/// the same inserts with no validators to run.
pub fn insert_validator_engine(validated: bool) -> Database<MemoryStore> {
    let mut builder = db_builder();
    if validated {
        builder = builder.with_validator("accept_all", accept_all);
    }
    let engine = builder.open(MemoryStore::new()).unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("bench").execute(&txn).unwrap();
    if validated {
        engine
            .collection("bench")
            .validators()
            .create("accept_all", ValidatorFunction::from_name("accept_all"))
            .execute(&txn)
            .unwrap();
    }
    txn.commit().unwrap();
    engine
}

/// A pass-through native trigger — a no-op side effect. Lets the write bench
/// isolate the per-write trigger dispatch cost (resolving once, building the ctx
/// + `CfScopedTxn`, the `catch_unwind`, the trait call) from any real work.
fn noop_trigger(_: &TriggerCtx<'_>) -> Result<(), TriggerError> {
    Ok(())
}

/// An engine with the collection `bench`, optionally firing one bound
/// pass-through native trigger (`noop_trigger`) on writes. `triggered == true` is
/// the `native` arm of the insert-trigger bench; `false` is the `none` baseline —
/// the same inserts with no trigger wrappers. (An insert fires the trigger twice,
/// `inserting` + `inserted`.)
pub fn insert_trigger_engine(triggered: bool) -> Database<MemoryStore> {
    let mut builder = db_builder();
    if triggered {
        builder = builder.with_trigger("noop", noop_trigger);
    }
    let engine = builder.open(MemoryStore::new()).unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("bench").execute(&txn).unwrap();
    if triggered {
        engine
            .collection("bench")
            .triggers()
            .create("noop", TriggerFunction::from_name("noop"))
            .execute(&txn)
            .unwrap();
    }
    txn.commit().unwrap();
    engine
}

pub fn generate_realistic_doc(rng: &mut StdRng, seq: usize) -> bson::Document {
    let mut doc = bson::doc! {
        "_id": format!("rec-{seq}"),
        "name": format!("Company-{seq}"),
        "status": STATUSES[rng.gen_range(0..STATUSES.len())],
        "contacts_count": rng.gen_range(0_i32..100),
        "product_recommendation1": REC1[rng.gen_range(0..REC1.len())],
        "product_recommendation2": REC2[rng.gen_range(0..REC2.len())],
        "product_recommendation3": REC3[rng.gen_range(0..REC3.len())],
    };

    let tag_count = rng.gen_range(2..=4);
    let tags: Vec<&str> = (0..tag_count)
        .map(|_| TAGS[rng.gen_range(0..TAGS.len())])
        .collect();
    doc.insert("tags", tags);

    if rng.gen_ratio(7, 10) {
        let epoch_secs = rng.gen_range(1_700_000_000_i64..1_740_000_000);
        doc.insert(
            "last_contacted_at",
            bson::Bson::DateTime(bson::DateTime::from_millis(epoch_secs * 1000)),
        );
    }

    if rng.gen_bool(0.5) {
        doc.insert("notes", format!("Note for {seq}"));
    }

    doc
}

pub fn generate_realistic_batch(count: usize) -> Vec<bson::Document> {
    let mut rng = StdRng::seed_from_u64(42);
    (0..count)
        .map(|i| generate_realistic_doc(&mut rng, i))
        .collect()
}

/// Seed an array-valued `tags` corpus for the multikey-containment benchmark.
/// Each doc carries 2–4 common tags plus a selective `"rare"` tag on ~1% of
/// documents. With `indexed`, a `tags.[]` multikey index is created so
/// `ARRAY_CONTAINS(c.tags, "rare")` plans as a multikey `IndexScan`; without it
/// the same query full-scans — the before/after the bench contrasts.
pub fn array_tags_engine(n: usize, indexed: bool) -> Database<MemoryStore> {
    let engine = db_builder().open(MemoryStore::new()).unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("bench").execute(&txn).unwrap();
    if indexed {
        engine
            .collection("bench")
            .indexes()
            .create("tags.[]", IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    let mut rng = StdRng::seed_from_u64(7);
    let docs: Vec<bson::Document> = (0..n)
        .map(|i| {
            let tag_count = rng.gen_range(2..=4);
            let mut tags: Vec<&str> = (0..tag_count)
                .map(|_| TAGS[rng.gen_range(0..TAGS.len())])
                .collect();
            if rng.gen_ratio(1, 100) {
                tags.push("rare");
            }
            bson::doc! {
                "_id": format!("rec-{i}"),
                "name": format!("Company-{i}"),
                "tags": tags,
            }
        })
        .collect();
    for chunk in docs.chunks(1000) {
        engine
            .collection("bench")
            .insert_many(chunk.to_vec())
            .execute(&txn)
            .unwrap();
    }
    txn.commit().unwrap();
    engine
}

/// Seed a corpus with a high-cardinality string field `name` (`"Company-{i}"`)
/// for the string-pushdown benchmarks (sargability increments B/C). With
/// `indexed`, a scalar index on `name` is created so `STRINGEQUALS` (Eq seek) and
/// `STARTSWITH` / `LIKE 'pre%'` (prefix range) plan as an `IndexScan`; without it
/// the same query full-scans — the before/after the bench contrasts.
pub fn string_index_engine(n: usize, indexed: bool) -> Database<MemoryStore> {
    let engine = db_builder().open(MemoryStore::new()).unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("bench").execute(&txn).unwrap();
    if indexed {
        engine
            .collection("bench")
            .indexes()
            .create("name", IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    let docs: Vec<bson::Document> = (0..n)
        .map(|i| {
            bson::doc! {
                "_id": format!("rec-{i}"),
                "name": format!("Company-{i}"),
            }
        })
        .collect();
    for chunk in docs.chunks(1000) {
        engine
            .collection("bench")
            .insert_many(chunk.to_vec())
            .execute(&txn)
            .unwrap();
    }
    txn.commit().unwrap();
    engine
}

/// Seed a *realistic* (heavy) corpus with a `meta.note` field nested inside each
/// document, and a single-field index on the dotted path `meta.note`. The body is
/// the same heavy doc as `realistic_seeded_engine` (so the covered dotted
/// projection is directly comparable to the top-level `query_indexed_eq_proj`, and
/// covering's win — skipping the heavy fetch — is exercised, not masked by tiny
/// docs); half the rows are `"active"` (the matched set). Always indexed: the
/// covering before/after is `main` (a dotted field bails → `IndexScan →
/// KeyLookup`) vs the branch (covers, synthesizing `{meta: {note}}`).
pub fn nested_indexed_engine(n: usize) -> Database<MemoryStore> {
    let engine = db_builder().open(MemoryStore::new()).unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("bench").execute(&txn).unwrap();
    engine
        .collection("bench")
        .indexes()
        .create("meta.note", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    let mut rng = StdRng::seed_from_u64(42);
    let docs: Vec<bson::Document> = (0..n)
        .map(|i| {
            let mut doc = generate_realistic_doc(&mut rng, i);
            doc.insert(
                "meta",
                bson::doc! {
                    "note": if i % 2 == 0 { "active" } else { "rejected" },
                    "tag": format!("t{i}"),
                },
            );
            doc
        })
        .collect();
    for chunk in docs.chunks(1000) {
        engine
            .collection("bench")
            .insert_many(chunk.to_vec())
            .execute(&txn)
            .unwrap();
    }
    txn.commit().unwrap();
    engine
}

/// Seed a corpus with a *compound* index on `["status", "contacts_count"]` and
/// no single-field `status` index, so a leading-equality query
/// (`WHERE c.status = "active"`) plans as a `CompoundIndexScan` on the leftmost
/// prefix. Used to measure Part A of the covering-index RFC: dropping the
/// redundant residual `Filter` the planner used to keep above the `KeyLookup`
/// (the compound scan node already rechecks the equality against the entry).
pub fn compound_indexed_engine(n: usize) -> Database<MemoryStore> {
    let engine = db_builder().open(MemoryStore::new()).unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("bench").execute(&txn).unwrap();
    engine
        .collection("bench")
        .indexes()
        .create(["status", "contacts_count"], IndexOptions::default())
        .execute(&txn)
        .unwrap();
    let docs = generate_realistic_batch(n);
    for chunk in docs.chunks(1000) {
        engine
            .collection("bench")
            .insert_many(chunk.to_vec())
            .execute(&txn)
            .unwrap();
    }
    txn.commit().unwrap();
    engine
}

pub fn realistic_seeded_engine(n: usize) -> Database<MemoryStore> {
    let engine = db_builder().open(MemoryStore::new()).unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("bench").execute(&txn).unwrap();
    engine
        .collection("bench")
        .indexes()
        .create("status", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    engine
        .collection("bench")
        .indexes()
        .create("contacts_count", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    let docs = generate_realistic_batch(n);
    for chunk in docs.chunks(1000) {
        engine
            .collection("bench")
            .insert_many(chunk.to_vec())
            .execute(&txn)
            .unwrap();
    }
    txn.commit().unwrap();
    engine
}

// ── Write-path fixtures (update / replace / upsert / merge / delete) ─

/// Open `builder` over `store`, create the collection `bench` with indexes on
/// `status` and `contacts_count`, optionally bind the pass-through validator
/// and/or trigger, and commit `n` realistic documents (`rec-0` … `rec-{n-1}`).
///
/// The write bench runs each mutation in a transaction it never commits, so one
/// seeded database serves every iteration. Bind a hook only if `builder`
/// registered it (see [`hooked_builder`]).
pub fn seeded_write_engine<S: Store + Send + Sync + 'static>(
    builder: DatabaseBuilder,
    store: S,
    n: usize,
    validated: bool,
    triggered: bool,
) -> Database<S> {
    let engine = builder.open(store).unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("bench").execute(&txn).unwrap();
    let coll = engine.collection("bench");
    for field in ["status", "contacts_count"] {
        coll.indexes()
            .create(field, IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    if validated {
        coll.validators()
            .create("accept_all", ValidatorFunction::from_name("accept_all"))
            .execute(&txn)
            .unwrap();
    }
    if triggered {
        coll.triggers()
            .create("noop", TriggerFunction::from_name("noop"))
            .execute(&txn)
            .unwrap();
    }
    for chunk in generate_realistic_batch(n).chunks(1000) {
        coll.insert_many(chunk.to_vec()).execute(&txn).unwrap();
    }
    txn.commit().unwrap();
    engine
}

/// A builder registering the pass-through validator and/or trigger that
/// [`seeded_write_engine`] binds.
pub fn hooked_builder(validated: bool, triggered: bool) -> DatabaseBuilder {
    let mut builder = db_builder();
    if validated {
        builder = builder.with_validator("accept_all", accept_all);
    }
    if triggered {
        builder = builder.with_trigger("noop", noop_trigger);
    }
    builder
}

/// A seeded memory-backed write engine with no hooks.
pub fn memory_write_engine(n: usize) -> Database<MemoryStore> {
    seeded_write_engine(db_builder(), MemoryStore::new(), n, false, false)
}

/// A seeded redb-backed write engine with no hooks. Keep the returned
/// [`TempDir`](tempfile::TempDir) alive as long as the database.
pub fn redb_write_engine(n: usize) -> (Database<RedbStore>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = RedbStore::open(&dir.path().join("bench.redb")).unwrap();
    (
        seeded_write_engine(db_builder(), store, n, false, false),
        dir,
    )
}

/// `{"_id": "rec-{i}"}` for each seeded document: the per-statement filters of
/// the `*_one` benches, built once outside the timed region.
pub fn id_filters(n: usize) -> Vec<bson::Document> {
    (0..n)
        .map(|i| bson::doc! { "_id": format!("rec-{i}") })
        .collect()
}

/// Realistic documents for `rec-{start}` … `rec-{start+n-1}`, each with
/// `status` set to `"archived"` so a write over a seeded document always
/// changes it (and moves its `status` index entry).
pub fn archived_batch(start: usize, n: usize) -> Vec<bson::Document> {
    let mut rng = StdRng::seed_from_u64(43);
    (start..start + n)
        .map(|i| {
            let mut doc = generate_realistic_doc(&mut rng, i);
            doc.insert("status", "archived");
            doc
        })
        .collect()
}

// ── Distinct-value fixtures ─────────────────────────────────

/// `n` realistic documents plus two fields whose distinct values `GROUP BY`
/// equality has to look inside, for the distinct-by-value benchmarks:
///
/// - `addr`: a small sub-document, one of 64 addresses (`(i / 4) % 64`) written
///   one of four ways that are one value: `{city, zip, floor: 1}` as written,
///   with its keys reordered, with `zip`/`floor` as `Int64`, and with `floor` as
///   a `Double` and `zip` as a `Decimal128`.
/// - `qty`: `v = (i / 5) % 100` as `Int32`, `Int64`, `Double` or `Decimal128`
///   (one value), or `v + 0.5` as a `Double` (another): 200 distinct values.
///
/// Neither field is indexed, so both distincts scan every document.
pub fn distinct_values_engine(n: usize) -> Database<MemoryStore> {
    const CITIES: &[&str] = &["Austin", "Boston", "Chicago", "Denver"];
    let engine = db_builder().open(MemoryStore::new()).unwrap();
    let txn = engine.begin(false).unwrap();
    engine.collections().create("bench").execute(&txn).unwrap();
    let decimal = |v: i32| bson::Bson::Decimal128(v.to_string().parse().unwrap());
    let mut rng = StdRng::seed_from_u64(42);
    let docs: Vec<bson::Document> = (0..n)
        .map(|i| {
            let mut doc = generate_realistic_doc(&mut rng, i);
            let k = (i / 4) % 64;
            let city = CITIES[k % CITIES.len()];
            let zip = 78_700 + k as i32;
            let addr = match i % 4 {
                0 => bson::doc! { "city": city, "zip": zip, "floor": 1_i32 },
                1 => bson::doc! { "floor": 1_i32, "zip": zip, "city": city },
                2 => bson::doc! { "city": city, "zip": i64::from(zip), "floor": 1_i64 },
                _ => bson::doc! { "zip": decimal(zip), "city": city, "floor": 1.0 },
            };
            doc.insert("addr", addr);
            let v = ((i / 5) % 100) as i32;
            let qty = match i % 5 {
                0 => bson::Bson::Int32(v),
                1 => bson::Bson::Int64(i64::from(v)),
                2 => bson::Bson::Double(f64::from(v)),
                3 => decimal(v),
                _ => bson::Bson::Double(f64::from(v) + 0.5),
            };
            doc.insert("qty", qty);
            doc
        })
        .collect();
    for chunk in docs.chunks(1000) {
        engine
            .collection("bench")
            .insert_many(chunk.to_vec())
            .execute(&txn)
            .unwrap();
    }
    txn.commit().unwrap();
    engine
}
