mod common;
use common::*;

use std::time::Duration;

use criterion::measurement::WallTime;
use criterion::{
    BatchSize, BenchmarkGroup, BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group,
    criterion_main,
};
use slate_db::bench::Database;
use slate_db::v2::IndexOptions;
use slate_db::{DatabaseBuilder, DatabaseTransaction};
use slate_store::{MemoryStore, Store};

// ── Bulk Insert ─────────────────────────────────────────────

fn bench_bulk_insert(c: &mut Criterion) {
    let mut group = c.benchmark_group("bulk_insert");
    for n in [1_000, 10_000] {
        let engine = {
            let engine = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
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
            txn.commit().unwrap();
            engine
        };
        let docs = generate_realistic_batch(n);

        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter_batched(
                || {
                    let txn = engine.begin(false).unwrap();
                    (txn, docs.clone())
                },
                |(txn, docs)| {
                    engine
                        .collection("bench")
                        .insert_many(docs)
                        .execute(&txn)
                        .unwrap();
                    // Don't commit — let txn drop so engine stays empty for next iteration
                },
                BatchSize::PerIteration,
            )
        });
    }
    group.finish();
}

// ── Insert with a native validator ──────────────────────────

fn bench_insert_validated(c: &mut Criterion) {
    let mut group = c.benchmark_group("insert_validated");
    let n = 1_000;
    let docs = generate_realistic_batch(n);
    // `none` = inserts with no validator (the untouched write path); `native` =
    // the same inserts behind one bound pass-through validator. The delta is the
    // per-write native-validator overhead (resolve once, then per-row
    // ctx + catch_unwind + trait call).
    for (label, validated) in [("none", false), ("native", true)] {
        let engine = insert_validator_engine(validated);
        group.bench_function(label, |b| {
            b.iter_batched(
                || (engine.begin(false).unwrap(), docs.clone()),
                |(txn, docs)| {
                    engine
                        .collection("bench")
                        .insert_many(docs)
                        .execute(&txn)
                        .unwrap();
                    // Don't commit — let txn drop so the engine stays empty.
                },
                BatchSize::PerIteration,
            )
        });
    }
    group.finish();
}

// ── Insert with a native trigger ────────────────────────────

fn bench_insert_triggered(c: &mut Criterion) {
    let mut group = c.benchmark_group("insert_triggered");
    let n = 1_000;
    let docs = generate_realistic_batch(n);
    // `none` = inserts with no trigger (the untouched write path); `native` = the
    // same inserts firing one bound pass-through trigger (twice per insert:
    // `inserting` + `inserted`). The delta is the per-write native-trigger
    // overhead (resolve once, then per-fire ctx + CfScopedTxn + catch_unwind +
    // trait call).
    for (label, triggered) in [("none", false), ("native", true)] {
        let engine = insert_trigger_engine(triggered);
        group.bench_function(label, |b| {
            b.iter_batched(
                || (engine.begin(false).unwrap(), docs.clone()),
                |(txn, docs)| {
                    engine
                        .collection("bench")
                        .insert_many(docs)
                        .execute(&txn)
                        .unwrap();
                    // Don't commit — let txn drop so the engine stays empty.
                },
                BatchSize::PerIteration,
            )
        });
    }
    group.finish();
}

// ── Update / replace / upsert / merge / delete ──────────────
//
// Every write below runs against a database seeded once with `n` committed
// realistic documents (indexes on `status` and `contacts_count`). Each
// iteration begins a transaction (untimed), runs the write (timed), and hands
// the transaction back to criterion, which drops it, rolling the write back,
// after the timer stops. So the numbers measure the write alone: no seeding, no
// rollback.
//
// `*_many` is one statement over all `n` documents; `*_one` is `n` statements,
// each matching one document by `_id`. Comparing the two shows the per-statement
// cost (lowering, planning, resolving the write's hooks).

const SIZES: [usize; 2] = [1_000, 10_000];

/// One write the bench measures. Its benchmark ID is `<group>/<label>/<store>/<n>`.
#[derive(Clone, Copy)]
enum Op {
    UpdateMany(Spec),
    UpdateOne(Spec),
    ReplaceOne,
    UpsertExisting,
    UpsertNew,
    MergeExisting,
    DeleteMany,
    DeleteOne,
}

/// The update document of an update benchmark. Both touch an indexed field, so
/// index maintenance is part of the cost.
#[derive(Clone, Copy)]
enum Spec {
    /// `{"$set": {"status": "archived"}}`
    Set,
    /// `{"$inc": {"contacts_count": 1}}`
    Inc,
}

impl Spec {
    fn label(self) -> &'static str {
        match self {
            Spec::Set => "set",
            Spec::Inc => "inc",
        }
    }

    fn doc(self) -> bson::Document {
        match self {
            Spec::Set => bson::doc! { "$set": { "status": "archived" } },
            Spec::Inc => bson::doc! { "$inc": { "contacts_count": 1 } },
        }
    }
}

impl Op {
    const ALL: [Op; 10] = [
        Op::UpdateMany(Spec::Set),
        Op::UpdateMany(Spec::Inc),
        Op::UpdateOne(Spec::Set),
        Op::UpdateOne(Spec::Inc),
        Op::ReplaceOne,
        Op::UpsertExisting,
        Op::UpsertNew,
        Op::MergeExisting,
        Op::DeleteMany,
        Op::DeleteOne,
    ];

    fn group(self) -> &'static str {
        match self {
            Op::UpdateMany(_) => "update_many",
            Op::UpdateOne(_) => "update_one",
            Op::ReplaceOne => "replace_one",
            Op::UpsertExisting | Op::UpsertNew => "upsert",
            Op::MergeExisting => "merge",
            Op::DeleteMany => "delete_many",
            Op::DeleteOne => "delete_one",
        }
    }

    /// The part of the ID that tells apart the benches of one group, if any.
    fn label(self) -> Option<&'static str> {
        match self {
            Op::UpdateMany(spec) | Op::UpdateOne(spec) => Some(spec.label()),
            Op::UpsertExisting | Op::MergeExisting => Some("existing"),
            Op::UpsertNew => Some("new"),
            Op::ReplaceOne | Op::DeleteMany | Op::DeleteOne => None,
        }
    }
}

/// The inputs of every write at one size, built once outside the timed region.
struct Fixture {
    n: usize,
    /// `{"_id": "rec-{i}"}` per seeded document, for the `*_one` writes.
    ids: Vec<bson::Document>,
    /// Full documents for `rec-0` … `rec-{n-1}` with a changed `status`: the
    /// upsert-over-existing input.
    existing: Vec<bson::Document>,
    /// The same documents without `_id`: the replacement per `replace_one`.
    replacements: Vec<bson::Document>,
    /// Documents for `rec-{n}` … `rec-{2n-1}`, none seeded: the upsert-insert input.
    new: Vec<bson::Document>,
    /// `{"_id", "status", "notes"}` patches over every seeded document.
    patches: Vec<bson::Document>,
}

impl Fixture {
    fn new(n: usize) -> Self {
        let existing = archived_batch(0, n);
        let replacements = existing
            .iter()
            .map(|doc| {
                doc.iter()
                    .filter(|(k, _)| k.as_str() != "_id")
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
                    .collect()
            })
            .collect();
        let patches = (0..n)
            .map(|i| {
                bson::doc! {
                    "_id": format!("rec-{i}"),
                    "status": "archived",
                    "notes": format!("Merged {i}"),
                }
            })
            .collect();
        Self {
            n,
            ids: id_filters(n),
            existing,
            replacements,
            new: archived_batch(n, n),
            patches,
        }
    }
}

/// Run `op` against `engine` in `txn` and check it touched every document.
fn run_op<S: Store>(op: Op, engine: &Database<S>, fx: &Fixture, txn: &DatabaseTransaction<'_, S>) {
    let coll = engine.collection("bench");
    let all = bson::doc! {};
    let affected = match op {
        Op::UpdateMany(spec) => {
            coll.find(&all)
                .update(spec.doc())
                .execute(txn)
                .unwrap()
                .affected
        }
        Op::UpdateOne(spec) => {
            let update = spec.doc();
            fx.ids
                .iter()
                .map(|id| {
                    coll.find(id)
                        .update(&update)
                        .one()
                        .execute(txn)
                        .unwrap()
                        .affected
                })
                .sum()
        }
        Op::ReplaceOne => fx
            .ids
            .iter()
            .zip(&fx.replacements)
            .map(|(id, doc)| coll.find(id).replace(doc).execute(txn).unwrap().affected)
            .sum(),
        Op::UpsertExisting => {
            coll.upsert_many(&fx.existing)
                .execute(txn)
                .unwrap()
                .affected
        }
        Op::UpsertNew => coll.upsert_many(&fx.new).execute(txn).unwrap().affected,
        Op::MergeExisting => coll.merge_many(&fx.patches).execute(txn).unwrap().affected,
        Op::DeleteMany => coll.find(&all).delete().execute(txn).unwrap().affected,
        Op::DeleteOne => fx
            .ids
            .iter()
            .map(|id| coll.find(id).delete().one().execute(txn).unwrap().affected)
            .sum(),
    };
    assert_eq!(affected, fx.n as u64);
}

/// Time `op` on `engine`, rolling back after each iteration outside the timer.
fn bench_op<S: Store>(
    group: &mut BenchmarkGroup<'_, WallTime>,
    id: BenchmarkId,
    op: Op,
    engine: &Database<S>,
    fx: &Fixture,
) {
    group.throughput(Throughput::Elements(fx.n as u64));
    group.bench_function(id, |b| {
        b.iter_batched(
            || engine.begin(false).unwrap(),
            |txn| {
                run_op(op, engine, fx, &txn);
                // Returned, so criterion drops (rolls back) it untimed.
                txn
            },
            BatchSize::PerIteration,
        )
    });
}

/// Few, flat samples: an iteration here is a whole batch of writes (up to
/// ~0.4 s on the Pi), and criterion's default linear sampling needs at least
/// 55 iterations for 10 samples — a minute per benchmark. Flat sampling needs
/// 10, and these benches vary by well under 1% between samples.
fn configure(group: &mut BenchmarkGroup<'_, WallTime>) {
    group
        .sampling_mode(SamplingMode::Flat)
        .sample_size(10)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(2));
}

fn bench_write_paths(c: &mut Criterion) {
    let fixtures = SIZES.map(Fixture::new);
    let memory = SIZES.map(memory_write_engine);
    let redb = SIZES.map(redb_write_engine);

    let mut groups: Vec<&str> = Op::ALL.iter().map(|op| op.group()).collect();
    groups.dedup();
    for name in groups {
        let mut group = c.benchmark_group(name);
        configure(&mut group);
        for op in Op::ALL.into_iter().filter(|op| op.group() == name) {
            let prefix = op.label().map_or(String::new(), |l| format!("{l}/"));
            for i in 0..SIZES.len() {
                let fx = &fixtures[i];
                let id = |store| BenchmarkId::new(format!("{prefix}{store}"), fx.n);
                bench_op(&mut group, id("memory"), op, &memory[i], fx);
                bench_op(&mut group, id("redb"), op, &redb[i].0, fx);
            }
        }
        group.finish();
    }
}

// ── Update with a native validator / trigger ────────────────

/// `update_many` `$set` with no hook (`none`) and with one bound pass-through
/// hook (`native`), on the memory store. The delta is the update's WriteGate
/// cost: resolving the hook once, then running it per document.
fn bench_update_hooked(c: &mut Criterion, name: &str, validated: bool, triggered: bool) {
    let mut group = c.benchmark_group(name);
    configure(&mut group);
    for n in SIZES {
        let fx = Fixture::new(n);
        for (label, hooked) in [("none", false), ("native", true)] {
            let engine = seeded_write_engine(
                hooked_builder(hooked && validated, hooked && triggered),
                MemoryStore::new(),
                n,
                hooked && validated,
                hooked && triggered,
            );
            let op = Op::UpdateMany(Spec::Set);
            bench_op(&mut group, BenchmarkId::new(label, n), op, &engine, &fx);
        }
    }
    group.finish();
}

fn bench_update_validated(c: &mut Criterion) {
    bench_update_hooked(c, "update_validated", true, false);
}

fn bench_update_triggered(c: &mut Criterion) {
    bench_update_hooked(c, "update_triggered", false, true);
}

criterion_group!(
    benches,
    bench_bulk_insert,
    bench_insert_validated,
    bench_insert_triggered,
    bench_write_paths,
    bench_update_validated,
    bench_update_triggered
);
criterion_main!(benches);
