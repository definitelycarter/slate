# Roadmap

A status index. Each substantial design lives in its own [RFC](./rfcs/index.md);
the entries here are a one-line description, a status, and a link to the detail.

## Query Engine

`find` and SQL run through one stack: the Mongo front-end (`slate-query`) and SQL
front-end (`slate-sql`) lower to one shared AST (`slate-ast`), planned by
`slate-planner`, executed by `slate-executor`, with expression evaluation in
`slate-eval` (over the fast `slate-rawbson` field scanner). Two query surfaces, one
planner/executor/evaluator, so they can't drift. The legacy in-crate v1 engine has
been **removed** — this is the only engine; a Mongo filter using an untranslated
operator (`$not`, `$nor`, `$elemMatch`, …) is a hard error, not a silent fallback.
`$in`, `$nin` and `$ne` are translated (see
[Mongo operators](./mongo-operators.md#in-nin)); an indexed `$in` plans as an
`IndexMerge` of index lookups, like SQL `IN`, and an `_id` list as
[key lookups](./querying.md#primary-key-lookups). An `_id` list that holds a number still
scans, until [#88](https://github.com/definitelycarter/slate/issues/88) settles how numeric ids match.

**Testing the engine.** Correctness is covered by per-crate unit tests plus the
external Cosmos parity harness (`tools/cosmos-parity`), which diffs against the real
emulator, and a hermetic golden replay (`cargo test -p slate-db --test cosmos_golden`)
that compares curated query matrices with Cosmos results captured from the emulator
and committed, so the oracle runs under `cargo test` without Docker.

**Indexed equality on an array-valued field — Done.** A Mongo equality
(`{f: v}`, `$eq`, each `$in` value) — the SQL `c.f = v OR ARRAY_CONTAINS(c.f, v)`
idiom — used to be planned as a consumed `IndexScan Eq` whenever `f` had a scalar
index. A scalar index has no entry for a document whose `f` is an array, so those
documents were silently missed by `find` and by update/delete
filters. Now the engine keeps an **array marker** (`a\0{collection}\0{field}\0{doc_id}`)
for each document whose single-field index path holds an array, maintained by the
same index diff as the `i` entries (so it disappears when the field stops being an
array, and is rebuilt by import, repair and the v1 → v2 index-encoding migration).
Planning a query checks for markers only on the fields its Mongo equalities
(and, since #93/#94, its `find` ranges and regexes) name (`mongo_eq_fields`) —
never the pk — so an `_id` lookup, a sort or plain SQL does no extra seek. For each such field:

- no arrays → the consumed `IndexScan Eq`, unchanged;
- arrays and an `f.[]` index → `IndexMerge(Or)` of the scalar `Eq` and the element
  lookup, rechecked;
- arrays and no `f.[]` index → a filtered scan.

Plain SQL `=`, ranges and `IN` never match an array, so they keep using the
sparse index. Cost: one prefix seek per indexed field a Mongo equality names,
when its find/update/delete/replace is planned; writes find array values in the
same walk that builds the index entries, so they read each indexed field once.
The planner meta is fail-safe: it lists fields *confirmed* array-free
(`scalar_only`), so a field nobody checked just loses the consumed plan.
Follow-up (not done, [#25](https://github.com/definitelycarter/slate/issues/25)): the marker keyspace could itself be a candidate
source — union the scalar `Eq` with the array-valued documents — instead of a
full scan when there's no `f.[]` index.

**Regex values and patterns on array fields — Done ([#94](https://github.com/definitelycarter/slate/issues/94)).**
A bare regex in a `find` filter (`{s: /x/i}`) used to compare as a value and
match nothing; it is now the pattern match MongoDB makes it, the same as
`$regex`/`$options`, and `$eq` with a regex compares by value. Like equality, a
pattern now matches a string **or an array with a matching string element**:
`REGEXMATCH(c.s, p) OR ARRAY_ANY_REGEXMATCH(c.s, p)`. The planner treats that
idiom like the equality one: its field is checked for array markers, an
array-free field keeps the scalar prefix scan, and an array-valued one unions
the `s.[]` element prefix scan or filters a scan.

**Range operators on array fields — Done ([#93](https://github.com/definitelycarter/slate/issues/93)).**
`{scores: {$gt: 10}}` compared the whole array with the bound and never matched
`[5, 50]`. Each bound is now `c.f > v OR ARRAY_ANY_GT(c.f, v)`, tested
independently as in MongoDB (one element for every bound is `$elemMatch`, not
done). Planned like the regex idiom: an array-free field keeps its combined
range `IndexScan`; an array-valued one unions the scalar and `f.[]` element
range scans per bound, or scans. A trailing `.[]` path (`scores.[]`) now takes
range operators too. Cost: an indexed `find` range pays one array-marker seek
per field when planned, and a range on a field indexed only by a compound index
no longer uses that index (it can't be confirmed array-free, and it was
dropping array documents). Follow-ups: `$elemMatch`; MongoDB's `NaN` and
`null`-bound matching (#55).

## Database Hardening

Data-trust and operational foundations identified in a "proper embedded database"
survey — guarantees that were delegated wholesale to the backends, untested and
uninstrumented. Most have shipped; what remains is linked to its issue:

- **[Durability & Crash Safety](./rfcs/durability-and-crash-safety.md)** — *done.*
  A `Durability` knob (`Strict`/`Buffered`/`Relaxed`, builder default + per-txn
  override) with a documented per-backend commit guarantee, a kill-during-commit
  crash-test harness, and engine-level integrity `verify()`/`repair()`.
- **[On-Disk Format Versioning](./rfcs/on-disk-format-versioning.md)** — *v1 done.*
  The index-encoding version marker is generalised into a `_sys_` format registry
  (`index_encoding` + `catalog`); the catalog now carries a version with a
  refuse-too-new gate and the typed `EngineError::UnsupportedFormatVersion` (which `Database` open surfaces as `DbError::UnsupportedFormatVersion { format, found, supported }`, and Swift as `SlateError.UnsupportedFormatVersion`), so a newer
  binary migrates an older store forward or refuses cleanly — never silently
  mis-reads. The record-blob version is design-reserved (seam in place, the tag
  byte stays the backstop) until a second record format needs it.
- **[Transaction & Concurrency Contract](./rfcs/transaction-concurrency-contract.md)**
  — *done (parts 1–3; savepoints deferred).* The cross-backend guarantee is pinned
  and written down in [Database → Concurrency and the Transaction Contract](./architecture-database.md#concurrency-and-the-transaction-contract):
  snapshot isolation at `begin` + read-your-writes + atomic commit, with a
  commit-time write-write conflict part of the contract on **every** backend (only
  RocksDB raises one today) so a redb-tested app stays correct on RocksDB. Backed by a first-class `DbError::Conflict`
  (RocksDB's optimistic `Busy`/`TryAgain` mapped onto it at the store layer, with
  the seam left for redb/memory) and a `db.transact(|txn| …)` retry helper
  (bounded retries, `wasm32`-safe by default, optional injectable backoff via
  `RetryPolicy`). `delete_range` is named as the one explicitly non-transactional
  operation. **Deferred:** savepoints / nested transactions ([#33](https://github.com/definitelycarter/slate/issues/33)).
- **[Encryption at Rest](./rfcs/encryption-at-rest.md)** — *v1 done (documentation
  deliverable).* The layer is decided and the guarantee is written down:
  OS / device-level encryption (iOS Data Protection, FileVault/APFS, equivalents) is
  the supported at-rest story, documented with its honest threat model in
  [Architecture → Storage Layer → Encryption at Rest](./architecture-storage.md#encryption-at-rest).
  Slate ships zero crypto code. Value-only encryption is rejected (it leaks indexed
  values, which live in keys). **Deferred:** backend page-level cipher and the
  reserved `KeyProvider` seam — a future design, not a shipped API, to build only if
  a threat model demands more than OS trust.
- **[Observability & Introspection](./rfcs/observability-and-introspection.md)** —
  *A + B + C done; D + disk-size deferred.* Feature-gated `tracing` (the `trace`
  feature, off by default, zero-cost when off), EXPLAIN ANALYZE execution stats
  (the `.analyze(&txn)` terminal / `Executor::execute_analyze`, CLI
  `.explain analyze`), and a `stats()` size/cardinality surface
  (`Database::stats` / `Transaction::collection_stats`, CLI `.stats`). Remaining:
  the slow-query log (thread D) and `disk_size_bytes` backend plumbing (the slot
  is a reserved `Option`, `None` today) — [#34](https://github.com/definitelycarter/slate/issues/34), [#35](https://github.com/definitelycarter/slate/issues/35).
- **[Resource Limits & Safety Valves](./rfcs/resource-limits-and-safety-valves.md)**
  — *A + B done; C + D deferred.* Two cooperative safety valves so a runaway query
  can't take down the host process: **A** a per-query **deadline**
  (`DbError::Timeout`, checked between rows in every source node off the injectable
  clock — wasm-safe) and **B** a **materialization cap** (`DbError::LimitExceeded`)
  on every blocking buffer (`Sort` / `IndexMerge` / `Distinct` / `Aggregate` (GROUP BY) + the
  vector kNN pre-filter set, checked as it grows). Configured as a `DatabaseBuilder`
  default (`with_limits` / `with_deadline` / `with_materialization_cap`) with an
  optional per-query override (`.deadline(..)` / `.materialization_cap(..)`); see
  [Database → Resource Limits and Safety Valves](./architecture-database.md#resource-limits-and-safety-valves).
  Separately, the nesting depth of queries and of data is always limited, so neither can overflow the stack.
  **Deferred:** C input-size limits (`DbError::TooLarge`) and D a rows-examined cap
  (with the Observability counter) — [#36](https://github.com/definitelycarter/slate/issues/36), [#37](https://github.com/definitelycarter/slate/issues/37).
- **[Logical Export / Import](./rfcs/logical-export-import.md)** — *done (BSON path).*
  Manifest-driven BSON dump+reload for cross-backend migration, seeding, and
  recovery (complements physical `backup()`); see
  [Storage & Durability](#storage--durability) below. JSONL interop export deferred ([#38](https://github.com/definitelycarter/slate/issues/38)).

## Indexing

- **[Index Key Value/Doc-Id Boundary](./rfcs/index-key-boundary.md)** — *done.*
  Deterministic variable-width string index keys (`u32` value-length suffix); a
  versioned re-index migration.
- **[Index Sargability](./rfcs/index-sargability.md)** — *decided; A/B/C shipped.*
  One `sargable()` recogniser; multikey containment, prefix range, and
  `STRINGEQUALS` → `Eq` all push down to index access.
- **[Unified Numeric Index Key](./rfcs/unified-numeric-index-key.md)** — *done.* All
  numbers except `Decimal128` ([#65](https://github.com/definitelycarter/slate/issues/65)) project to one order-preserving `f64` key; numeric `Eq` −93% at 10k rows.
  Follow-ups: unique-index numeric collapse *done* (matches Cosmos, [#20](https://github.com/definitelycarter/slate/issues/20));
  `into_index_value` micro-opt deferred.
- **[Compound Indexes](./rfcs/compound-indexes.md)** — *done (Phase 1).* Multi-field
  keys, leftmost-prefix rule, compound-unique. Created with
  `indexes().create(paths, …)` (unique via `IndexOptions::unique()`) or the CLI's
  `.index a b` / `.unique-index a b`; no SQL `CREATE INDEX` grammar. Identity = component field names joined by `\x01`; the key concatenates
  per-component sortable values (component boundaries live in the metadata), so
  single-field is the byte-identical N=1 case. Every document gets one entry, with
  null and *undefined* markers for null and missing / array / sub-document
  components (Cosmos DB parity, index-encoding v3). For SQL the planner seeks the
  leftmost equality prefix as a conservative superset (a Mongo `find` equality
  doesn't use a compound index yet, [#73](https://github.com/definitelycarter/slate/issues/73)); the executor rechecks the
  leading equalities + trailing range exactly. Scalar components only — multikey
  (`[]`) components are rejected at creation. Remaining: multikey compound
  components (see [Multikey RFC](./rfcs/multikey-indexes.md), [#39](https://github.com/definitelycarter/slate/issues/39)); a SQL `CREATE INDEX`
  surface is not planned.
- **[Covering Index Scans & Engine-Level Recheck](./rfcs/covering-index-scans.md)**
  — *Part A done; Part B phases 1–2 done; phase 3 deferred.* **Part A** (drop the
  redundant residual `Filter`): a planner-only change — the executor's
  `CompoundIndexScan` already rechecks each equality against the index entry, so the
  planner now *consumes* the compound-covered conjuncts instead of re-checking them
  against the fetched document (mirrors single-field `Eq`). Measured **−15–19 %** on
  a compound leading-equality query (`query_compound_eq`). **Part B** (covering scan
  — skip the `KeyLookup` when referenced fields ⊆ index components, synthesizing rows
  from the entry): **phase 1 shipped** — a single-field `IndexScan` gains a
  `covering` flag and a conservative, two-phase planner pass (decide read-only, then
  rebuild only if coverable) drops the fetch when the query reads only the indexed
  field and the pk. Measured **−15 % (1k) / −21 % (10k)** on a covered string
  projection, **−10 % / −27 %** on a covered numeric projection (`find_indexed_eq_proj`,
  `find_indexed_eq_numeric_proj`), with a covered-≡-materialized differential test. Also covers
  **dotted single-field paths** (`user.id`): an exact-path-match rule (a reference
  covers iff its reconstructed dotted path string-equals the index field or pk —
  parent/extension/sibling bail) plus nested synthesis (`{user: {id: value}}`),
  measured **−7 % (1k) / −15 % (10k)** (`query_indexed_eq_dotted_proj`). **Phase 2
  shipped** — a `CompoundIndexScan` gains a `covering: Option<Vec<String>>` marker
  (carrying the component paths, since its `field` is the opaque joined identity),
  and the same analysis covers a query reading only the index's components and the
  pk, synthesizing each row from the entry's per-component values (merging shared
  dotted prefixes); a `query_compound_covering` before/after harness is in place
  (headline number not yet captured). Phase 3 (covered aggregate) stays designed in
  the RFC, deferred ([#41](https://github.com/definitelycarter/slate/issues/41)).
- **[Multikey (Array) Indexes](./rfcs/multikey-indexes.md)** — *proposed* ([#39](https://github.com/definitelycarter/slate/issues/39), [#40](https://github.com/definitelycarter/slate/issues/40)). Formalize
  `[]` fan-out; the open work is multikey-unique ([#40](https://github.com/definitelycarter/slate/issues/40)) and multikey
  compound components ([#39](https://github.com/definitelycarter/slate/issues/39)).
- **[Partial Indexes](./rfcs/partial-indexes.md)** — *proposed* ([#42](https://github.com/definitelycarter/slate/issues/42)). Index a subset of
  documents via a native filter predicate (a `Pure` function, same model as
  validators — the RFC was refreshed off the deleted Lua runtime).
- **[Spatial Index](./rfcs/spatial-index.md)** — *proposed (design spike, [#43](https://github.com/definitelycarter/slate/issues/43)).*
  Geohash/S2 candidate-cell scan + recheck for `ST_DISTANCE`/`ST_WITHIN`.
- **[Index Intersection Strategy](./rfcs/index-intersection-strategy.md)** —
  *phase 1 (stats-free skip-merge) shipped; cost-based selection (Door B)
  a non-goal.* An all-equality `AND` of ≥2 indexed parts now plans as a galloping
  `IndexIntersect` — a zig-zag skip-merge over the streams' shared doc-id order,
  bounded by the *smallest* input — instead of the asymmetric `IndexMerge(And)`
  that read the *larger* side fully and hashed it. Equality index streams are
  doc-id-sorted, so the merge seeks (a seekable `open_index_cursor` with
  galloping `seek`) rather than materialises; any range/prefix/compound part
  keeps the hash `IndexMerge(And)` fold. Invisible to results (asserted vs the
  hash path, a full scan, and the Cosmos golden replay). Cost-based index
  *selection* (a statistics catalog — the whale that fools uniform stats) stays
  an explicit non-goal.
- **[Vector Index & `VECTORDISTANCE`](./rfcs/vector-index.md)** — *function + flat
  index (Phase 1) and quantization (Phase 2: `float16` 2×, `int8` ~4×) done;
  `binary` descoped; ANN (Phase 3) not planned.* The
  `VECTORDISTANCE` scalar (cosine/dotproduct/euclidean) plus a flat (exact,
  brute-force) vector index have shipped: `ORDER BY VECTORDISTANCE(c.field, @q)
  [DESC|ASC] LIMIT k` seeks a per-field index — a `doc_id → packed-f32` keyspace
  (TTL-header expiry-filtered) scanned into a bounded top-k heap, with a `WHERE`
  constraining the candidate set *before* the top-k (exact, no recall loss).
  Created via `indexes().create(path, VectorIndexOptions::float32(dims, metric))`
  — or `::float16(...)` / `::int8(...)` for a quantized index (there is no SQL `CREATE
  INDEX`); the planner only seeks when
  the call's metric matches the index and the `ORDER BY` direction is the metric's
  nearest-first sense, else falls back to a correct full scan. The math is one
  shared definition (`slate-eval::VectorMetric`) the scalar function and the index
  both call, result-validated against an independent MongoDB Atlas exact-kNN oracle
  (the Cosmos emulator can't validate vector search). On-device nearest-neighbour
  for RAG / semantic search. **Phase 2** stores a quantized copy (`float16` 2× /
  `int8` ~4×) and rescores an over-sampled shortlist against the document's exact
  `float32`, so the ranking stays effectively exact (recall@k ≈ 1.0) at 2–4× less
  footprint; `int8` is also faster (smaller scan blob), `float16` trades some ARM
  latency for footprint. `binary` was descoped (recall ≈ 0.5 even at a 16× rescore
  window). ANN (IVF/HNSW, Phase 3) is not planned — see [benchmarks](./benchmarks.md#vector-search-knn).
- **Full-text indexes** — *proposed* ([#44](https://github.com/definitelycarter/slate/issues/44)). BM25 full-text (`FULLTEXTCONTAINS`,
  `FULLTEXTSCORE`, `RRF`); see the [SQL Query Surface RFC](./rfcs/sql-query-surface.md).

## Query & Execution

- **[SQL Query Surface](./rfcs/sql-query-surface.md)** — *partially implemented.*
  CosmosDB-style SQL; core `SELECT`/`WHERE`/`GROUP BY`/`HAVING`/`ORDER BY`/`JOIN … IN`,
  aggregates (incl. `ARRAY_AGG`/`COLLECT`), `DOCUMENTID`, and subqueries shipped.
  Vector search shipped (flat index — see Indexing); full-text remains (needs its index).
- **[Collect Node](./rfcs/collect-node.md)** — *proposed* ([#45](https://github.com/definitelycarter/slate/issues/45)). Make plan materialization
  points explicit (a `Collect` node that shows where `Sort`/`IndexMerge`/`Distinct` buffer).
- **Plan Inspection (EXPLAIN / EXPLAIN ANALYZE)** — *done.* `Plan::explain()` /
  the `.explain(&txn)` terminal render the logical operator tree; REPL `.explain`. Runtime
  stats now ship too: the `.analyze(&txn)` terminal (REPL `.explain analyze`)
  renders the same tree annotated with per-node `rows=`/`examined=` counts, via the
  [Observability RFC](./rfcs/observability-and-introspection.md). No SQL `EXPLAIN`
  keyword (kept out of the grammar) — plan inspection stays a shell/library affair.
- **[Raw BSON Robustness](./rfcs/rawbson-robustness.md)** — *done.* A malformed-input
  contract (typed errors at the public boundary; a total, bounds-checked scanner) and
  a differential fuzz against the `bson` crate for the byte scanner.
- **Dynamic Primary Key Path** — *done.* All executor nodes use
  `CollectionHandle::pk_path()`; `pk_path` must be a top-level scalar (dot-paths
  rejected at creation). The TTL path may be a dot-path (read-only).
- **[Execution Context](./rfcs/execution-context.md)** — *steps 1–2 done; step 3 (plan-carried scope) and the optional step 4 (`TxnEnv`) not done.* Per-query capabilities
  (parameters, random source, clock, watch, UDFs) travel in one execution environment.
- **[Decimal128 in Query Evaluation](./rfcs/decimal128-evaluation.md)** — *done.*
  `Decimal128` joins the `f64` number tower for eval/sort/aggregates; stored bytes
  untouched. Known gap: an indexed query misses documents whose field holds a
  `Decimal128` ([#65](https://github.com/definitelycarter/slate/issues/65)).
- **Mongo comparator** — *planned* ([#118](https://github.com/definitelycarter/slate/issues/118)). Each query
  already runs under a comparison `Dialect` (Mongo or Cosmos), set per API on its
  execution env and baked into every comparing operator; both use the Cosmos rule
  today. Still to do: ordered document equality for the Mongo API (`{a:1,b:2}` ≠
  `{b:2,a:1}`, as MongoDB compares them); first-occurrence-wins for duplicate keys
  under the Cosmos comparator (decoding keeps the last today); and the set
  functions using the shared comparator instead of their own `bson_eq`, so
  `SETINTERSECT`/`SETUNION` treat `[1]` and `[1.0]` as equal (#118), as
  `ARRAY_CONTAINS_ALL`/`_ANY` should too.
- **Array-element update paths** — *planned* ([#53](https://github.com/definitelycarter/slate/issues/53)). `$set`/`$inc`/`$unset` on
  `"tags.0"` (set the element, pad past the end with nulls, `$unset` to null, as
  MongoDB does). Until then an update path into an array is a
  `DbError::TypeMismatch`, so the array is never replaced.

## Constraints & Logic

- **[Unique Indexes](./rfcs/unique-indexes.md)** — *done.* Scalar
  uniqueness via a dual `i`/`u` key format, single-field or compound; numbers
  compare as `f64`; missing counts as null unless the index is `sparse`
  (MongoDB semantics); scalar-only. Components are length-prefixed in the
  `u` key, so strings holding a type byte can't collide (index-encoding v5,
  [#115](https://github.com/definitelycarter/slate/issues/115)).
- **[User-Defined Logic](./rfcs/user-defined-logic.md)** — *partially implemented.*
  Triggers, validators, and UDFs are all native now (see Native Functions);
  computed fields, custom key extractors, partial-index filters, and transform
  pipelines remain ([#47](https://github.com/definitelycarter/slate/issues/47); partial-index filters under [#42](https://github.com/definitelycarter/slate/issues/42)).
- **[Native Functions](./rfcs/native-functions.md)** — *UDFs, validators, and
  triggers done; `slate-vm` removed.* Native Rust hooks behind one model — a
  database-scoped code bag (`register` / `with_udf` / `with_validator` /
  `with_trigger`) plus per-collection durable bindings (`functions().create` /
  `validators().create` / `triggers().create`). UDF bindings are checked at plan
  build and the UDF code is looked up each time a node compiles its expressions
  (once per query, or once per outer row inside a correlated subquery);
  validators and triggers are resolved once per statement. All native code runs
  under `catch_unwind`. The binding
  maps a name to a native function; the bag supplies the code.
  `dangling_bindings()` reports unresolved symbols (tagged `Udf` / `Validator` /
  `Trigger`). **Validators** are `dyn Validator` (`Pure`, a write-path gate
  returning a `Verdict`); **triggers** are `dyn Trigger` (`ReadWrite`, a
  column-family-confined `get`/`put`/`delete` context) — a dangling validator or
  trigger aborts all writes to its collection, fail-safe. A trigger's
  `put`/`merge` runs the target collection's validators (a refusal fails the
  user write); trigger writes fire no triggers. With triggers native,
  `slate-vm` (the Lua/JS VM) is deleted: the core links no scripting runtime, so
  the whole stack compiles to `wasm32`. UDFs run in every query position:
  `SELECT`, `WHERE`, and (since #46) `ORDER BY` keys, `GROUP BY` keys, aggregate
  arguments and the `JOIN … IN` (unwind) source, which now compile their
  expressions once per node execution like `WHERE` instead of interpreting them
  per row. Errors match `WHERE` in every position: an unbound name is a plan
  error, a bound-but-unregistered one errors when the call is evaluated. Whether
  to make the unregistered case a plan error everywhere is a separate, open
  decision. Watch filters compile without the collection's bindings, so
  `.watch()`/`.stream()` reject a filter that calls `udf.*` at registration
  ([#87](https://github.com/definitelycarter/slate/issues/87)). **Follow-up:** support UDFs in watch filters by resolving the bag and
  bindings per firing transaction.

## Public API

- **[Public API Ergonomics — the `Collection` handle](./rfcs/db-api-cleanup.md)** —
  *done; shipped and canonical.* The collection-scoped surface is now a `Collection`
  handle off `db.collection(name)` (or `db.cf(cf).collection(name)`; the transaction is
  passed to the terminal)
  on a **build-lazily / run-at-a-terminal** model: `find(f)` is Mongo-chainable, `query(sql)`
  is SQL, reads consume with `.iter_raw`/`.iter::<T>`, writes/commands finish with
  `.execute(&txn)` → `WriteResult`. Sub-handles group the schema surface — `indexes()`
  (one `create(paths, opts)` folding all five `create_*_index` via the sealed `IndexBuild`
  trait), per-kind `triggers()`/`validators()`/`functions()`, and `collections()`. The
  ~40-method `Transaction` god-object is gone: the flat CRUD methods were **deleted** (v2 is
  the one real implementation; consumers, benches, tests, and the uniffi/wasm bindings call
  it directly), leaving only lifecycle + admin on `Transaction`/`Database`. **Deferred:** the
  `begin_read()`/`begin_write()` distinct-types split (still a runtime check, [#48](https://github.com/definitelycarter/slate/issues/48)) and a db-wide
  purge sweep ([#49](https://github.com/definitelycarter/slate/issues/49)).

## Storage & Durability

- **Hot Backup** — *done.* Online `Database::backup(path)` behind `BackupStore`
  (RocksDB checkpoint, redb snapshot copy; MemoryStore errors). Restore is offline.
  This is the *physical* same-backend snapshot; the *logical* dump/reload is
  Logical Export / Import below.
- **[Logical Export / Import](./rfcs/logical-export-import.md)** — *done (BSON path).*
  `Database::export` / `import` and CLI `.export` / `.import` write a portable
  dump directory: a versioned `manifest.bson` (collection defs — `pk_path`,
  `ttl_path`, secondary/compound/unique indexes, vector indexes with their
  options, validator/trigger/UDF bindings by name, and each collection's stream
  file name) plus one generated `0001.bson`, `0002.bson`, … document stream per
  collection. Index *entries* are never dumped — import
  rebuilds them from the records (the "records are source of truth" contract), so
  the *target* backend gets correctly-encoded indexes. That makes it the
  cross-backend migration path (redb→RocksDB round-trip test). Whole-DB and
  per-collection scope; collision modes `Error`/`Overwrite`/`Skip`; BSON canonical
  is lossless (ObjectId/DateTime/Decimal128 preserved); stream files are named by
  the manifest, not by cf/collection names, so names can't collide or escape the
  dump directory ([#85](https://github.com/definitelycarter/slate/issues/85)). JSONL interop export is
  deferred ([#38](https://github.com/definitelycarter/slate/issues/38)) — `.seed` already ingests JSONL.
- **[MemoryStore Persistence](./rfcs/memorystore-persistence.md)** — *proposed* ([#50](https://github.com/definitelycarter/slate/issues/50)).
  Write-behind flush of MemoryStore to a durable backend (disk/IndexedDB/S3) without
  making the `Store` trait async.

(Durability guarantees and the cross-backend concurrency contract are tracked under
[Database Hardening](#database-hardening) above.)

## Change Feeds

- **[Change Detection (Watch Queries)](./rfcs/watch-queries.md)** — *partially implemented.*
  A 2×2 API over one detection core: a **BSON filter** (`collection.find(filter)`) or a
  **SQL `WHERE` filter** (`collection.query(sql)`), ended with `.watch(callback)` for **callback**
  (push) delivery or `.stream()` for a long-lived **subscription cursor** (pull, `WatchStream` with non-blocking
  lag-drop). Matching inserts/updates/deletes are coalesced per pk and delivered once per
  commit, recast against the filter's set boundary (enter → `Insert`, leave → `Delete`,
  stay → `Update`). The reactive result-set fold (and lossless/durable delivery) are
  still to come ([#51](https://github.com/definitelycarter/slate/issues/51)).

## Bindings & Tooling

- **WebAssembly (`wasm32`)** — *shipped.* The full database stack compiles to
  `wasm32-unknown-unknown` on the MemoryStore backend (no C deps, threads, or
  filesystem), guarded by a CI build of `slate-wasm`. Scripted functions on wasm
  are no longer a built-in bridge — they belong to the
  [Native Functions](./rfcs/native-functions.md) companion-adapter story (a
  wasm / JS / Lua runtime supplied as a `dyn Udf` / `dyn Trigger`). Browser
  persistence (OPFS / IndexedDB) is tracked by the
  [MemoryStore Persistence](./rfcs/memorystore-persistence.md) RFC.
- **Interactive Shell (CLI)** — *done.* `slate-cli` REPL: meta-commands + SQL,
  `.seed` bulk-load, online `.backup`, logical `.export` / `.import`,
  `.explain` / `.explain analyze`, `.stats`, multi-line statements,
  tab-completion, persistent history. Not yet: hook management, a `.plan`/`.ast`
  inspector, multi-statement transactions, and Mongo-style `.find` ([#52](https://github.com/definitelycarter/slate/issues/52)).
- **Browser Playground** — *shipped.* Runnable query cells in the book, running
  `slate-wasm` client-side over a seeded sample dataset (no backend). See the live
  [Playground](./playground.md). The committed bundle predates the current engine
  ([#90](https://github.com/definitelycarter/slate/issues/90)).

## Test Coverage

Targeted hardening tests, on the memory and redb stores:

- **Index key encoding** — *covered* (`slate-db/tests/index_key_edge_cases.rs`).
  Indexed Mongo and SQL queries (equality, every range operator, sort) must
  match an unindexed scan for negative and signed-zero numbers, one value at
  three numeric widths, integers past 2^53, a stored NaN (Mongo filters only, not
  a NaN range bound), empty strings, NUL and `\x01`
  bytes, unicode and strings past 64 KiB, on single-field and compound indexes
  (the value in each component), including compound components that are
  missing, null, an array or a sub-document, through updates and backfill.
  Awkward `_id`s (NUL, `\x01`, empty, unicode,
  ints, ObjectIds, past 64 KiB) round-trip through find, indexed update and
  delete.
- **Error paths** — *covered* (`slate-db/tests/error_paths.rs`). Malformed SQL,
  unknown and malformed Mongo filter and update operators, missing collections
  for reads, writes and index creation, and unique-key violations each return
  their `DbError` variant, and a rejected write leaves the data untouched.
  Dropping a missing collection or index is idempotent by design. An update
  operator on a stored value of the wrong type (`$inc` on a string, `$push` onto
  a non-array, a dotted path through a scalar or an array) returns
  `DbError::TypeMismatch` and leaves the document alone; it used to delete or
  overwrite the field. An `$inc` that overflows an Int64 returns
  `DbError::NumericOverflow` and leaves the document alone; it used to panic in
  debug builds and write a wrapped value in release builds (#62).
- **Sort order** — *covered* (`slate-eval/src/sort.rs`,
  `slate-db/tests/find_sql_sort_parity.rs`). `find().sort()` and sorted
  `distinct` match the order MongoDB 8.0.12 returned for every BSON type
  but the deprecated DBPointer, in both directions; `ORDER BY` sorts arrays element by element, then documents;
  both rules are checked to be total orders over mixed values
  ([#71](https://github.com/definitelycarter/slate/issues/71)).
- **NaN ordering** — *covered* (`slate-db/tests/nan_ordering.rs`). `ORDER BY`,
  `find().sort()`, sorted `distinct`, `GROUP BY` and `MIN`/`MAX` place `NaN`
  below every other number in any insertion order, both from a full scan and
  through an index on the filter field, single or compound `[g, v]`; `WHERE`
  with a `NaN` operand is pinned as unchanged.
- **NaN bounds** — *covered* (`slate-db/tests/nan_index_bound.rs`). Every
  comparison against `NaN`, through SQL (literal and parameter) and `find`,
  returns no rows with no index, a single-field index, an index intersection
  and compound indexes with the field leading or trailing; an indexed one used to
  error ([#69](https://github.com/definitelycarter/slate/issues/69)).
- **`ClientPool`** — dropped: slate has no connection pool to test.

Every known bug these found has since been fixed, and the test that pinned it now runs.
