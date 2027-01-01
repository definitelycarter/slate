# Benchmarks

Snapshot from the criterion benchmark suite — run on Apple Silicon (M-series) in release mode. Each record has 9 fields (7 always present, 2 optional). The tables below come from an earlier suite (10k and 100k records); today's `cargo bench -p slate-db --features bench-internals` sweeps 1k and 10k.

The read benchmarks use the **embedded MemoryStore** backend — no persistence layer, no TCP overhead. This isolates query engine performance from storage-specific noise (RocksDB compaction, block cache warmup, etc.), making benchmark-to-benchmark comparisons reliable. The `write` harness's write-path groups run each operation on both MemoryStore and redb (ids `…/memory/<n>` and `…/redb/<n>`); its bulk-insert and hook benches are MemoryStore-only. For raw storage throughput across all three backends (MemoryStore, RocksDB, redb), see the `slate-store` benches (`cargo bench -p slate-store --bench memory`, `--features redb --bench redb`, or `--features rocksdb --bench rocks`, which is slow to build).

> **These numbers predate the current engine.** The 10k, 100k, Scaling and Concurrency tables below were captured on an earlier engine (its `ReadRecord` / `Projection` plan tree, index-ordered sorts and `d:{_id}` record keys are gone). They need a re-run before they describe today's code (the concurrency harness no longer exists). For how queries are planned and executed now, see [Plan Scenarios](./plan-scenarios.md) and [Architecture](./architecture.md).

## Per-node isolation (`slate-executor`)

A separate suite benchmarks each `slate-executor` node executor **in isolation** — off the full `find`/SQL pipeline — so per-node perf work has a stable signal. Run it with:

```bash
cargo bench -p slate-executor --features bench-internals --bench nodes
# single scenario, e.g. just the sorts:
cargo bench -p slate-executor --features bench-internals --bench nodes -- sort
```

It lives behind the `bench-internals` feature, which exposes `slate_executor::bench` — thin `pub` wrappers over the otherwise `pub(crate)` per-node `execute(...)` functions, plus a seeded `KvEngine<MemoryStore>` fixture. The bench file (`crates/slate-executor/benches/nodes.rs`) follows the `slate-eval/benches/apply.rs` template: one `nodes` Criterion group, scenarios named `node_variant/<size>`, sweeping 100 / 1k / 10k rows.

Coverage is one scenario per node:

- **Source / storage:** `scan`, `index_scan` (`eq`, `range_lower`/`range_upper`/`range_both`, `full`), `key_lookup`, `index_merge` (`or`, `and`), `intersect` (`skew`, `balanced`), each paired with a `hashmerge_*` arm. These read a seeded MemoryStore engine (collection `people`, indexed on `age` and `status`; the intersect cases use a second `items` fixture indexed on `big`/`sel`/`tri`); the engine + read transaction are built once outside the timed loop (the `txn` must outlive the iterator), and only opening the iterator and draining it is timed.
- **In-memory transforms:** `bind`, `filter` (`cheap`/`expensive`), `project` (`identity`/`computed`), `sort` (`single`/`multi`), `limit_skip_take`, `distinct` (`flatten_false`/`flatten_true`, plus `documents` — small sub-documents equal across key order and numeric width, decoded per row to hash — and `mixed_numeric` — `Int32`/`Int64`/`Double`/`Decimal128` equal by value), `unwind`, `aggregate` (`count`/`sum`/`array_agg`, plus `sum_distinct_keys` — one group per row), `having`. A transform consumes its source `ValueIter`, so the source is rebuilt each iteration from a once-built `Vec<RawBson>` via the `values` (or `bind`) wrapper. A `values_passthrough/<size>` baseline is included at each size so a transform's *marginal* cost is `transform − passthrough`.

The `intersect_*` cases pair each galloping `IndexIntersect` with a `hashmerge_*` arm — the `IndexMerge(And)` it replaces over the same two `Eq` scans — so the `intersect_*` ÷ `hashmerge_*` ratio at each size *is* the [Index Intersection RFC](./rfcs/index-intersection-strategy.md)'s win: a large speedup under **skew** (`big` ≈ n/2 ∩ `sel` ≈ n/50 — the skip-merge is bounded by the selective side; the hash merge reads all of `big`) and no regression when **balanced** (`big` ∩ `tri`, heavily interleaved — galloping's worst case).

Node iterators are lazy, so every scenario constructs the iterator **and** fully drains it (via `collect`) inside the timed closure. Machine-specific numbers aren't quoted here — run the suite locally and compare before/after on the same host.

## Record Schema

| Field | Type | Indexed | Notes |
|-------|------|---------|-------|
| name | String | No | Sequential (`Company-<n>`) |
| status | String | **Yes** | Random: "active" or "rejected" (~50/50) |
| contacts_count | Int | **Yes** | Random 0–100 |
| product_recommendation1 | String | No | Random: ProductA / ProductB / ProductC |
| product_recommendation2 | String | No | Random: ProductX / ProductY / ProductZ |
| product_recommendation3 | String | No | Random: Widget1 / Widget2 / Widget3 |
| tags | Array(String) | No | 2-4 random tags from 5 values |
| last_contacted_at | Date | No | ~30% absent |
| notes | String | No | ~50% absent |

## 10k Records

Results from a single collection (10,000 records).

### Bulk Insert

| Operation | Time | Per Record |
|-----------|------|------------|
| 10 batches of 1,000 records | ~25ms | ~0.0025ms |

### Queries

| Query | Time | Records Returned | Notes |
|-------|------|------------------|-------|
| Full scan (no filter) | ~1.3ms | 10,000 | Single key per record |
| status = 'active' (indexed) | ~1.8ms | ~5,000 | IndexScan → lazy filter |
| status = 'active' projection [status] (index-covered) | ~0.8ms | ~5,000 | IndexScan → Projection, no ReadRecord |
| contacts_count = 50 (indexed numeric) | ~0.04ms | ~100 | IndexScan tight seek — cross-type via unified f64 key |
| product_recommendation1 = 'ProductA' | ~1.6ms | ~3,300 | Scan + lazy filter, ~67% rejected without deserializing |
| status + rec1 + rec2 (AND) | ~2ms | ~550 | IndexScan + lazy filter, ~89% rejected |
| status='active' + sort + skip/take(50) | ~6.3ms | 50 | IndexScan → Sort → Limit |
| status='active' (no sort) | ~1.7ms | ~5,000 | IndexScan, no sort |
| status='active' + sort contacts_count | ~6.6ms | ~5,000 | IndexScan → Sort |
| status='active' + take(200) (no sort) | ~0.08ms | 200 | Streaming — Limit stops after 200, no collection |
| status='active' + sort + take(200) | ~6.3ms | 200 | IndexScan → Sort → Limit |
| sort contacts_count + take(200) | ~0.17ms | 200 | Indexed sort — walks 200 index entries, no Sort node |
| sort contacts_count (no take) | ~11.6ms | 10,000 | Full sort — no optimization without Limit |
| sort [contacts_count DESC, name ASC] + take(200) | ~0.27ms | 200 | Indexed sort — group-aware limit, sub-sort ~1 group |
| sort [status DESC, contacts_count ASC] + take(200) | ~9.6ms | 200 | Indexed sort — low cardinality, large group |
| sort [name ASC, contacts_count DESC] + take(200) | ~1.3ms | 200 | Not indexed — full Sort, Limit stops early |
| last_contacted_at is null (~30%) | ~2ms | ~3,000 | Scan + lazy filter, ~70% rejected |
| notes is null (~50%) | ~2.2ms | ~5,000 | Scan + lazy filter |
| last_contacted_at is not null (~70%) | ~2.4ms | ~7,000 | Scan + lazy filter |
| status='active' AND notes is null | ~2.2ms | ~2,500 | IndexScan + lazy filter |
| 1,000 point lookups (find_by_id) | ~1.2ms | 1,000 | Direct key access |
| projection (name, status only) | ~4.5ms | 10,000 | Selective field copying via RawDocumentBuf::append() |
| tags = 'renewal_due' (array element match) | ~3.3ms | ~4,800 | Scan + element-wise filter, iterates array per record |

### Distinct

| Query | Time | Values Returned | Notes |
|-------|------|-----------------|-------|
| distinct: status (indexed) | ~5ms | 2 | HashSet dedup, low cardinality |
| distinct: status (indexed) + sort asc | ~5ms | 2 | Sort on RawBson::Array, negligible at 2 values |
| distinct: product_recommendation1 (not indexed) | ~5ms | 3 | HashSet dedup, low cardinality |
| distinct: contacts_count (indexed, ~100 values) | ~4.9ms | 100 | HashSet dedup, medium cardinality |
| distinct: contacts_count (indexed) + sort asc | ~4.7ms | 100 | Sort on RawBson::Array, negligible at 100 values |
| distinct: rec1 with status='active' filter | ~3.6ms | 3 | IndexScan narrows to ~50% of records |
| distinct: last_contacted_at (high cardinality) | ~4.9ms | ~7,000 | HashSet O(1) dedup, ~70% of records have value |

The current `distinct` harness also measures distinct by value, which this snapshot predates: `distinct_documents` (an `addr` sub-document, 64 distinct values each written four ways — reordered keys, `Int64`, `Double` and `Decimal128` fields) and `distinct_mixed_numeric` (a `qty` number as `Int32`/`Int64`/`Double`/`Decimal128`, 200 distinct values), each through `find().distinct()` (`…/find/<n>`) and `SELECT DISTINCT VALUE` (`…/sql/<n>`).

### Upsert / Merge

1,000 records per operation, run after 10k records already inserted.

| Operation | Time | Per Record | Notes |
|-----------|------|------------|-------|
| upsert_many: 1,000 new (insert path) | ~3.6ms | ~0.0036ms | Insert + index write per record |
| upsert_many: 1,000 existing (replace path) | ~5.5ms | ~0.0055ms | Delete old indexes + replace doc + reindex |
| merge_many: 1,000 existing (merge path) | ~3.7ms | ~0.0037ms | Raw merge via `RawDocumentBuf::append_ref()` — unchanged fields zero-copy |
| merge_many: 1,000 new (insert path) | ~3.8ms | ~0.0038ms | Falls back to insert when `_id` not found |
| merge_many: 1,000 mixed (50/50) | ~4.3ms | ~0.0043ms | Mix of insert and merge paths |

## 100k Records

Results from a single collection (100,000 records).

### Bulk Insert

| Operation | Time | Per Record |
|-----------|------|------------|
| 10 batches of 10,000 records | ~285ms | ~0.0029ms |

### Queries

| Query | Time | Records Returned | Notes |
|-------|------|------------------|-------|
| Full scan (no filter) | ~14ms | 100,000 | Single key per record |
| status = 'active' (indexed) | ~19ms | ~50,000 | IndexScan → lazy filter |
| status = 'active' projection [status] (index-covered) | ~8ms | ~50,000 | IndexScan → Projection, no ReadRecord |
| product_recommendation1 = 'ProductA' | ~16ms | ~33,000 | Scan + lazy filter, ~67% rejected without deserializing |
| status + rec1 + rec2 (AND) | ~21ms | ~5,500 | IndexScan + lazy filter, ~89% rejected |
| status='active' + sort + skip/take(50) | ~68ms | 50 | IndexScan → Sort → Limit |
| status='active' (no sort) | ~19ms | ~50,000 | IndexScan, no sort |
| status='active' + sort contacts_count | ~74ms | ~50,000 | IndexScan → Sort |
| status='active' + take(200) (no sort) | ~0.13ms | 200 | Streaming — Limit stops after 200, no collection |
| status='active' + sort + take(200) | ~66ms | 200 | IndexScan → Sort → Limit |
| sort contacts_count + take(200) | ~0.25ms | 200 | Indexed sort — walks 200 index entries, no Sort node |
| rec1='ProductA' + sort contacts_count + take(200) (indexed sort) | ~0.57ms | 200 | Streaming — IndexScan → ReadRecord → Sort on reduced set |
| sort contacts_count (no take) | ~133ms | 100,000 | Full sort — no optimization without Limit |
| sort [contacts_count DESC, name ASC] + take(200) | ~1.2ms | 200 | Indexed sort — group-aware limit, sub-sort ~1 group |
| sort [status DESC, contacts_count ASC] + take(200) | ~98ms | 200 | Indexed sort — low cardinality (~50k/group) |
| sort [name ASC, contacts_count DESC] + take(200) | ~13ms | 200 | Not indexed — full Sort, Limit stops early |
| last_contacted_at is null (~30%) | ~20ms | ~30,000 | Scan + lazy filter, ~70% rejected |
| notes is null (~50%) | ~23ms | ~50,000 | Scan + lazy filter |
| last_contacted_at is not null (~70%) | ~25ms | ~70,000 | Scan + lazy filter |
| status='active' AND notes is null | ~24ms | ~25,000 | IndexScan + lazy filter |
| 1,000 point lookups (find_by_id) | ~1.9ms | 1,000 | Direct key access |
| projection (name, status only) | ~45ms | 100,000 | Selective field copying via RawDocumentBuf::append() |
| tags = 'renewal_due' (array element match) | ~32ms | ~48,000 | Scan + element-wise filter, iterates array per record |

### Distinct

| Query | Time | Values Returned | Notes |
|-------|------|-----------------|-------|
| distinct: status (indexed) | ~49ms | 2 | HashSet dedup, Projection overhead dominates |
| distinct: status (indexed) + sort asc | ~49ms | 2 | Sort on RawBson::Array, negligible at 2 values |
| distinct: product_recommendation1 (not indexed) | ~48ms | 3 | HashSet dedup, Projection overhead dominates |
| distinct: contacts_count (indexed, ~100 values) | ~48ms | 100 | HashSet dedup, medium cardinality |
| distinct: contacts_count (indexed) + sort asc | ~48ms | 100 | Sort on RawBson::Array, negligible at 100 values |
| distinct: rec1 with status='active' filter | ~38ms | 3 | IndexScan narrows to ~50% of records |
| distinct: last_contacted_at (high cardinality) | ~51ms | ~70,000 | HashSet O(1) dedup — linear scaling vs previous quadratic |

### Upsert / Merge

1,000 records per operation, run after 100k records already inserted.

| Operation | Time | Per Record | Notes |
|-----------|------|------------|-------|
| upsert_many: 1,000 new (insert path) | ~4.2ms | ~0.0042ms | Insert + index write per record |
| upsert_many: 1,000 existing (replace path) | ~6.2ms | ~0.0062ms | Delete old indexes + replace doc + reindex |
| merge_many: 1,000 existing (merge path) | ~3.8ms | ~0.0038ms | Raw merge via `RawDocumentBuf::append_ref()` — unchanged fields zero-copy |
| merge_many: 1,000 new (insert path) | ~4.3ms | ~0.0043ms | Falls back to insert when `_id` not found |
| merge_many: 1,000 mixed (50/50) | ~6.2ms | ~0.0062ms | Mix of insert and merge paths |

## Scaling: 10k → 100k

| Query | 10k | 100k | Factor |
|-------|-----|------|--------|
| Full scan | 1.3ms | 14ms | 10.8x |
| IndexScan (status) | 1.8ms | 19ms | 10.6x |
| Index-covered projection | 0.8ms | 8ms | 10.0x |
| AND filter (3 conditions) | 2ms | 21ms | 10.5x |
| Scan + filter (ProductA) | 1.6ms | 16ms | 10.0x |
| Sort (full, ~50%) | 6.6ms | 74ms | 11.2x |
| take(200) no sort | 0.08ms | 0.13ms | 1.6x |
| sort + take(200) indexed | 0.13ms | 0.25ms | 1.9x |
| sort [high card, name] + take(200) | 0.27ms | 1.2ms | 4.4x |
| sort [low card, count] + take(200) | 9.6ms | 98ms | 10.2x |
| 1,000 point lookups | 1.2ms | 1.9ms | 1.6x |
| Projection (2 cols) | 4.5ms | 45ms | 10.0x |
| Array element match (tags) | 3.3ms | 32ms | 9.7x |
| Distinct (status, 2 values) | 5ms | 49ms | 9.8x |
| Distinct (contacts_count, ~100 values) | 4.9ms | 48ms | 9.8x |
| Distinct (last_contacted_at, ~7k/70k values) | 4.9ms | 51ms | 10.4x |
| upsert_many: 1k insert | 3.6ms | 4.2ms | 1.2x |
| upsert_many: 1k replace | 5.5ms | 6.2ms | 1.1x |
| merge_many: 1k merge | 3.7ms | 3.8ms | 1.0x |
| merge_many: 1k insert | 3.8ms | 4.3ms | 1.1x |

On the earlier engine, queries scaled ~10x for 10x data — near-linear. Point lookups are nearly constant regardless of dataset size. Streaming `take(200)` without sort scales ~1.6x — nearly constant since only 200 records are fetched regardless of dataset size. Distinct now scales linearly across all cardinalities thanks to `HashSet<u64>` O(1) dedup (previously quadratic at high cardinality: ~95x for 10x data). Write operations (upsert/merge) scale ~1.0–1.2x — nearly constant since they operate on a fixed batch of 1,000 records regardless of dataset size. The slight increase at 100k reflects deeper tree traversal in the underlying OrdMap.

## Concurrency

| Test | Result |
|------|--------|
| 2 writers + 4 readers (10k, concurrent) | ~40ms, all complete successfully |
| 2 writers + 4 readers (100k, concurrent) | ~47ms, all complete successfully |

Writers are serialized (one write lock per store). Readers take an O(1) snapshot of the whole committed state with a single lock-free load, so reads never block on writes and never see part of a commit.

## Vector search (kNN)

`cargo bench -p slate-db --features bench-internals --bench vector` — a flat vector
index of 256-dim embeddings over 10,000 random vectors, queried as
`ORDER BY VECTORDISTANCE(c.embedding, [...]) DESC LIMIT 10` (cosine), across the
three stored widths. The numbers below are from the low-noise Pi 5 bench box (ARM
Cortex-A76, `performance` governor); the *relative* shape is what matters.

A `float32` index scans the exact vector and emits the top-k directly. A quantized
index (`float16` / `int8`) stores a smaller **approximate** copy: the scan ranks by
the approximate distance, then **rescores** an over-sampled shortlist
(`max(4·k, 64)` candidates) against each document's stored full-precision vector (scored in `f64`) — so
the shortlist is ranked exactly. Quantization
therefore costs only *recall* (did a true neighbour reach the shortlist), measured
≈ 1.0 for both widths (see the [quantization spike](./rfcs/vector-index.md)).

| Width | Footprint (bytes/vec) | 10k corpus | kNN query (10k × 256-d) | vs `float32` |
|-------|----------------------:|-----------:|------------------------:|-------------:|
| `float32` | 1024 | 10.2 MB | 15.31 ms | — |
| `float16` |  512 |  5.1 MB | 19.46 ms | +27% |
| `int8`    |  260 |  2.6 MB | 14.48 ms | −5.5% |

**Footprint is the headline** — `float16` halves it, `int8` quarters it (a
100K × 1536-d corpus drops ~600 MB → ~300 MB → ~150 MB). On latency the widths
diverge: **`int8` is also faster** (the 4× smaller scan blob is less memory traffic
and the i8→f32 dequant is cheap, outweighing the shortlist's ~64 document
rescores), while **`float16` is slower on ARM** — software f16→f32 conversion per
component dominates the 2× bandwidth saving there (it is ~parity on x86). So `int8`
is the all-round win; `float16`'s value is the 2× footprint with near-exact recall,
not speed. `binary` was prototyped and descoped (recall ≈ 0.5 even at a 16×
window).

## Query Planner

The plan shapes, node names and index selection are described in [Plan Scenarios](./plan-scenarios.md), which is checked against the current planner.
