mod common;
use common::*;

use bson::rawdoc;
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};

// ── Distinct Benchmarks ─────────────────────────────────────

fn bench_distinct_indexed_low(c: &mut Criterion) {
    let mut group = c.benchmark_group("distinct_indexed_low");
    for n in [1_000, 10_000] {
        let engine = realistic_seeded_engine(n);
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter(|| {
                let txn = engine.begin(true).unwrap();
                engine
                    .collection("bench")
                    .find(rawdoc! {})
                    .distinct("status")
                    .iter_raw(&txn)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            })
        });
    }
    group.finish();
}

fn bench_distinct_indexed_high(c: &mut Criterion) {
    let mut group = c.benchmark_group("distinct_indexed_high");
    for n in [1_000, 10_000] {
        let engine = realistic_seeded_engine(n);
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter(|| {
                let txn = engine.begin(true).unwrap();
                engine
                    .collection("bench")
                    .find(rawdoc! {})
                    .distinct("contacts_count")
                    .iter_raw(&txn)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            })
        });
    }
    group.finish();
}

fn bench_distinct_non_indexed(c: &mut Criterion) {
    let mut group = c.benchmark_group("distinct_non_indexed");
    for n in [1_000, 10_000] {
        let engine = realistic_seeded_engine(n);
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter(|| {
                let txn = engine.begin(true).unwrap();
                engine
                    .collection("bench")
                    .find(rawdoc! {})
                    .distinct("product_recommendation1")
                    .iter_raw(&txn)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            })
        });
    }
    group.finish();
}

fn bench_distinct_with_filter(c: &mut Criterion) {
    let mut group = c.benchmark_group("distinct_with_filter");
    for n in [1_000, 10_000] {
        let engine = realistic_seeded_engine(n);
        let filter = rawdoc! { "status": "active" };
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter(|| {
                let txn = engine.begin(true).unwrap();
                engine
                    .collection("bench")
                    .find(filter.clone())
                    .distinct("product_recommendation1")
                    .iter_raw(&txn)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            })
        });
    }
    group.finish();
}

/// Distinct over values `GROUP BY` equality has to look inside: the `addr`
/// sub-documents (decoded per row to hash; one value across key order and
/// numeric width, 64 distinct) and the mixed-width `qty` numbers (200
/// distinct). Each is measured through both front ends — `find().distinct()`
/// and `SELECT DISTINCT VALUE` — over an unindexed field, so every document is
/// read. The asserts check, once and untimed, that the representations really
/// do collapse.
fn bench_distinct_by_value(c: &mut Criterion) {
    for (group_name, field, distinct) in [
        ("distinct_documents", "addr", 64),
        ("distinct_mixed_numeric", "qty", 200),
    ] {
        let mut group = c.benchmark_group(group_name);
        let sql = format!("SELECT DISTINCT VALUE c.{field} FROM c");
        for n in [1_000, 10_000] {
            let engine = distinct_values_engine(n);
            let find = || {
                let txn = engine.begin(true).unwrap();
                engine
                    .collection("bench")
                    .find(rawdoc! {})
                    .distinct(field)
                    .iter_raw(&txn)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            };
            let query = || {
                let txn = engine.begin(true).unwrap();
                engine
                    .collection("bench")
                    .query(&sql)
                    .iter_raw(&txn)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            };
            assert_eq!(find().len(), distinct);
            assert_eq!(query().len(), distinct);
            group.bench_with_input(BenchmarkId::new("find", n), &n, |b, _| b.iter(find));
            group.bench_with_input(BenchmarkId::new("sql", n), &n, |b, _| b.iter(query));
        }
        group.finish();
    }
}

criterion_group!(
    benches,
    bench_distinct_indexed_low,
    bench_distinct_indexed_high,
    bench_distinct_non_indexed,
    bench_distinct_with_filter,
    bench_distinct_by_value,
);
criterion_main!(benches);
