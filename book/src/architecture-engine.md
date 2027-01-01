# Query Stack, Engine & Scripting

## Tier 2: Query Stack (v2)

### Overview

Two query surfaces lower to **one** shared AST, planner, and executor, so they can't drift in semantics:

```
Mongo find ─► slate-query ─┐
                           ├─► slate-ast ─► slate-planner ─► slate-executor
SQL text   ─► slate-sql  ──┘                  (slate-eval gives the AST meaning)
```

A "document" is just the case where the value flowing through execution happens to be a document. That single row model lets one executor — and crucially one `WHERE`/expression evaluator — serve both a traditional `find` and a CosmosDB-style `SELECT VALUE`. `find` is the degenerate case: a single binding `c`, an identity projection, no join/unwind.

### Shared AST (`slate-ast`)

A leaf crate (its only dependency is `bson`): the single intermediate representation every surface targets (`Query`, `Expression`, `Literal`, `BinOp`, …). `slate-sql` parses SQL text into it, `slate-query` translates a Mongo find into it, `slate-planner` lowers it, and `slate-eval` evaluates it. The two front-ends (`slate-sql`, `slate-query`) don't depend on each other. `slate-eval` sits below two of the others: `slate-sql` uses it for its in-memory `exec` engine, and `slate-planner` for the builtin function names it validates against.

### Front-ends (`slate-query`, `slate-sql`)

**`slate-query`** — the MongoDB find front-end. Owns the find DTOs and translates a find request (a `$`-operator filter document plus options) into a `slate_ast::Query`. `translate_filter` is the *single* definition of what a Mongo filter means, reused by the write APIs that select documents with a filter.

```rust
pub struct FindOptions {
    pub sort: Vec<Sort>,
    pub skip: Option<usize>,
    pub take: Option<usize>,
    pub columns: Option<Vec<String>>,     // column projection
}

pub struct DistinctOptions {
    pub sort: Option<SortDirection>,
    pub skip: Option<usize>,
    pub take: Option<usize>,
}

pub struct Sort {
    pub field: String,
    pub direction: SortDirection,  // Asc | Desc
}
```

Filters are passed as `impl Serialize` at the database API layer (typically a `bson::doc!`, `rawdoc!`, or any `Serialize` struct), serialized to a `RawDocumentBuf`, and translated to the AST by `translate_filter`. Mongo-only constructs that Cosmos SQL doesn't share (array-distributing path access, explicit `.[]` multikey equality) are dedicated AST variants (`PathGet`, `MultikeyEq`) rather than overloaded member access or magic functions — so SQL functions stay to the CosmosDB spec.

**`slate-sql`** — the CosmosDB-style SQL front-end. Lexes and parses SQL text into the same AST. Surface, in short: `SELECT [DISTINCT] [TOP n] VALUE <expr> | * | <expr> [AS k], … [FROM <alias> [JOIN <alias> IN <array-expr>]*] [WHERE <expr>] [GROUP BY …] [HAVING …] [ORDER BY ...] [OFFSET/LIMIT]` (the `FROM` is optional); see [SQL Support](./sql-support.md) for the full grammar. It also ships a small in-memory `exec` engine (over a `&[bson::Bson]` source) for iterating on language semantics without touching storage.

### Evaluation (`slate-eval`)

The meaning of the AST: an `owned` evaluator (`eval`, walks `bson::Bson`) and a zero-copy `raweval` (walks raw bytes, borrowing from the input). Every leaf rule — comparison, numeric coercion, three-valued logic, function dispatch — is a single shared definition reused by both, pinned by a differential test so they can't drift. `raweval::compile` resolves an expression once per node execution (once per outer row inside a correlated subquery) (function dispatch, path segments, single-alias field reads, the `f = v OR ARRAY_CONTAINS(f, v)` idiom, borrowed constants) and `eval_compiled` runs the resolved form per row.

### The comparison dialect (`slate_ast::Dialect`)

Each query runs under a `Dialect` that names the API it came through. That API decides how values compare. `Dialect::Cosmos` is SQL: documents compare in any key order, numbers by value, arrays element by element. `Dialect::Mongo` is `find`, the Mongo write filters and `distinct`. For now its equality is exactly the Cosmos one; ordered document equality for Mongo is planned (see [Roadmap — Query & Execution](roadmap.md#query--execution)).

The dialect is part of how a query runs, not of its plan, so it lives on the per-query `ExecEnv`, next to the parameters, clock and UDF bags. A plan is the same whichever API asked for it. The db layer picks the dialect in `Transaction::exec_env(dialect, params, limits)`. The argument is required (`ExecEnv::new(dialect)` has no default), so each entry point names its own:

- the SQL read and EXPLAIN ANALYZE paths pass Cosmos;
- `find`, `distinct`, the filter writes and their EXPLAIN ANALYZE pass Mongo.

Watch filters are compiled at registration, outside any query. Their `WatchFilter` carries the dialect of the API that registered them: `watch_sql` gives Cosmos and `watch_bson` gives Mongo.

The executor hands the dialect to `slate-eval` in the `CompileCtx` (`env.compile_ctx()`). That context carries the dialect along with the UDF lookup. `raweval::compile(expr, sole, ctx)` stores it in the comparing nodes (`=`/`!=`, the fused Mongo equality, multikey equality, `ARRAY_CONTAINS`, function calls). The interpreted `raweval::eval` takes it as an argument, and the owned evaluator keeps it in its `Env`. The `Distinct` and `Aggregate` nodes read it from the env to compare rows, and the update node passes it to its assignments. The `Sort` node picks its order by it: MongoDB's for Mongo, Cosmos DB's for Cosmos (`slate_eval::sort`; see [Sort order](querying.md#sort-order)). `GROUP BY` and `DISTINCT` hash and compare raw values under it (`hash_group_raw`, `raw_group_values_equal`). Both walk the raw bytes without decoding the document. A document with a repeated key is decoded instead, and the decoded form keeps the key's last value. The hash takes a random key, made fresh for each query and used for document fields as well, because values in untrusted queries could otherwise be chosen to share one bucket. That only works if different values feed the hash different bytes, so a new type must hash all of its content, and its encoding must mark where it ends.

The id dedup after a multikey index scan doesn't use the dialect. Its `Distinct` runs in `DistinctMode::Ids`, which compares ids byte for byte. Ids `1` and `1.0` name two documents, and value equality would merge them.

### Planning + execution (`slate-planner`, `slate-executor`)

**`slate-planner`** makes the *decisions*: it lowers `slate_ast::Query` to a `Plan`/`Node` IR, choosing a scan source via sargability (`c.<indexed-field> <cmp> <literal>` conjuncts push into an `IndexScan`; a pk equality or list becomes a direct `KeyLookup`; everything else stays a residual `Filter`). It is fed the collection's index metadata (`CollectionMeta`) so it can choose an index. Before lowering a read it validates it: unqualified identifiers, the `GROUP BY` rule, unbound `udf.NAME` calls, and unknown function names. The builtin names come from `slate_eval::functions::is_builtin`, generated from the same arms as the evaluator's dispatch, so a name the planner accepts is one the evaluator handles.

**`slate-executor`** runs the plan: pull-based streaming, one small per-node function per `Node`. The stream item is `Result<Option<RawBson>, ExecError>` — the `Option` is the *undefined* channel (a `None` row is dropped at the output boundary), and carrying raw `RawBson` keeps `find` deserialization-free (the pipeline never re-materializes a typed `bson::Document`).

### Observability (`trace` feature, EXPLAIN ANALYZE, `stats()`)

Two opt-in instruments sit beside the planner/executor; both are zero-cost on the normal path.

**EXPLAIN ANALYZE — per-node row counters.** `Executor::execute_analyze(plan)` runs the plan and returns `(Vec<RawBson>, Rc<PlanStats>)`, where `PlanStats` (in `slate-planner`) holds one row counter per node keyed by **pre-order index**. The analyze walk and the renderer (`Plan::explain_analyze(&stats)`) advance that index in lock-step, so each counter lines up with its rendered line — `rows=` (emitted) and, for non-source nodes, `examined=` (the child's emitted count). The counting wrappers are built **only** when `execute_analyze` set the collector; the plain `execute` never reads it, so ordinary queries pay nothing per row. The `slate-db` surface is the `.analyze(&txn)` terminal on the `find(..)` / `query(..)` builders (it clones the plan once — off the hot path — to render after execution consumes it); the CLI exposes `.explain analyze`.

**`tracing` spans/events (`trace` feature).** An off-by-default cargo feature on both `slate-executor` and `slate-db` (enabling it on `slate-db` cascades to the executor). With it off, `tracing` is not a dependency and the `trace_scope!`/`trace_event!` call sites (`slate-executor/src/trace.rs`; `slate-db/src/trace.rs` defines `trace_event!` only) expand to nothing — zero cost, wasm-safe. With it on, the executor emits a span/event around `execute` (keyed by plan kind) and the database emits an event on commit (and when a watch callback panics); the host wires its own subscriber (slate bundles no exporter).

**`stats()` — catalog & storage statistics.** `Transaction::collection_stats(cf, collection)` and `Transaction::stats()` (with `Database::{collection_stats, stats}` convenience wrappers that open and roll back their own read snapshot) report a collection's live `document_count` and, per index, `entry_count` and distinct-value `cardinality`, rolled up into a `DatabaseStats` with `total_documents` and an optional `disk_size_bytes`. Counts are computed by **scanning** (distinct values deduped on canonical BSON bytes), so they are exact as of the snapshot — no write-path counter, no drift — at an O(rows + index entries) cost (an introspection call, not a hot path). The `approximate` flag is reserved (always `false` today) for a future maintained-counter fast path, and `disk_size_bytes` is `None` pending per-backend plumbing through the store trait ([#35](https://github.com/definitelycarter/slate/issues/35)). CLI: `.stats [collection]`.

### Mutations (`slate-eval`, `slate-rawbson`)

`UPDATE` assignments are applied by `slate_eval::apply_assignments`: a raw byte-edit fast path splices each evaluated value into the document in place for the simple shapes (single-segment scalar writes, `$push`/`$pop` on the field's own array, at either end for `$pop`), falling back to a deserialize-mutate-reserialize rebuild for dotted paths, whole document/array values, and `$lpush`. Upsert *merges* — overlaying an update document's fields onto an existing one — use `slate_rawbson::raw_merge`, which overwrites in place when a value keeps its BSON type and width and splices otherwise. Both paths return "unchanged" so the write node can drop an untouched row: `.iter`/`.iter_raw` on an update yield only documents actually written, but `.execute`'s `WriteResult.affected` still counts every matched document, unchanged ones included ([#89](https://github.com/definitelycarter/slate/issues/89)). An update operator that meets a stored value of the wrong type (e.g. `$inc` on a string) fails the whole document with `DbError::TypeMismatch`, and an `$inc` that overflows an Int64 with `DbError::NumericOverflow`: none of its changes are written, so a document is updated all or nothing.

## Native Hooks (`slate-udf`, `slate-validator`, `slate-trigger`)

### Overview

Slate extends database behavior with three kinds of **native Rust function** — a **UDF** (called from SQL), a **validator** (a write-path gate), and a **trigger** (a write-path side effect). Each role is its own low crate (`slate-udf`, `slate-validator`, `slate-trigger`) holding a trait, a database-scoped **bag**, and (for validators and triggers) a context type. There is no embedded VM: the core links none of `mlua`/wasmtime/etc., so the whole stack compiles to `wasm32`. A scripting language can return one of these role-typed functions as a companion adapter (see the [native-functions RFC](./rfcs/native-functions.md)), but the core never links one.

### The bag + binding model

Two levels, think dynamic linking:

- **The bag (code)** — a flat, database-scoped `name -> Arc<dyn Role>` map, populated by `register(name, closure)` (no transaction) or the pre-open `with_udf` / `with_validator` / `with_trigger`. This is the *shared library*: one function, reused everywhere.
- **The binding (intent)** — a per-collection, durable `(cf, collection, name) -> func_name` mapping in the catalog, written by `create(name, func)` (transactional) and stored as a `runtime_tag::NATIVE` row whose bytes are the target function name. This is the *symbol reference*.

Resolution links the two — a binding's target name is looked up in the bag when the plan runs: once per statement for validators and triggers, and for UDFs when each node compiles its expressions — once per node execution, so per outer row inside a correlated subquery (watch filters compile without bindings, so a watch whose filter calls `udf.*` is rejected at registration, [#87](https://github.com/definitelycarter/slate/issues/87)). An unbound `udf.NAME` fails at plan time. A dangling binding (bound but never registered) is an unresolved symbol: a UDF fails its query when the call is evaluated, a validator or trigger aborts the write (fail-safe). Every role runs behind a `catch_unwind` panic boundary, so user code at the seam can't violate the no-panic contract.

### Per-role contracts

- **UDF** — `Fn(&[Value]) -> Result<Value, UdfError>`, pure and contextless. Documented as a pure function of its arguments, so the engine may call it zero or more times and cache the result.
- **Validator** — `Fn(&ValidatorCtx) -> Result<Verdict, ValidatorError>`, `Pure`: `ctx.doc()` exposes only the candidate document, so a validator *structurally cannot* write.
- **Trigger** — `Fn(&TriggerCtx) -> Result<(), TriggerError>`, `ReadWrite`: `ctx.action()` / `ctx.doc()` plus `ctx.get` / `ctx.put` / `ctx.delete` / `ctx.merge` (field-merge upsert) over the transaction, **confined to the firing column family** (the context names a collection, never a cf, so cross-cf access is structurally impossible). A `put` or `merge` runs the target collection's validators, looked up through the `ValidatorBindings` view of the `HookSnapshot` that the executor env carries; a refusal fails the user write even if the trigger ignores it. Trigger writes fire no triggers, so they cannot recurse.

### Hook Registry and Snapshot Isolation

At the database layer (`slate-db`), hooks are managed by a `HookRegistry` backed by `ArcSwap<HookSnapshot>`:

- **`HookSnapshot`** — a frozen per-collection map, built by scanning the catalog: `(name, native_function)` bindings for triggers and validators (the code lives in the respective bag, not here), plus UDF bindings. All three are native — the snapshot holds name mappings, never code.
- **`HookRegistry`** — wraps `ArcSwap` for lock-free snapshot reads. Transactions capture a snapshot of the bindings at `begin()` time and see a consistent view regardless of concurrent binding changes.
- **Invalidation** — when a transaction that changed bindings (`create`/`remove`) commits, a fresh snapshot is loaded and swapped in. Subsequent transactions see the updated bindings.

This gives snapshot isolation for **bindings** only — a long-running transaction never sees a binding created or removed after it began. The bags are not snapshotted: each transaction reads the live bags, so `register`/`unregister` take effect at once, even for transactions already open (re-registering a validator's function changes what an open transaction's next write runs).

## Tier 1.5: Engine Layer (`slate-engine`)

### Overview

The engine layer sits between `slate-store` and `slate-db`. It owns the on-disk format: BSON key encoding, record serialization (with TTL metadata), index maintenance, and the collection catalog. It provides an `EngineTransaction` trait that `slate-db` programs against, hiding all key encoding and storage layout details.

### CollectionHandle

A cheap-to-clone (`Arc`-backed) handle returned by the catalog when resolving a
collection. Carries the collection's column family name (`cf_name`), column family
reference, index field names, primary key path (`pk_path`), and TTL field path
(`ttl_path`). Passed to all engine operations so the caller never needs to know
about key encoding or storage layout.

**`pk_path`** — configurable primary key field name. Must be a top-level scalar field
(dot-paths are rejected at collection creation time). Defaults to `"_id"`. Can be any
top-level property (e.g. `"email"`, `"sku"`, `"user_id"`). If absent on insert, an
`ObjectId` is auto-generated at the configured field name.

**`ttl_path`** — the field used for TTL expiry. Supports dot-paths for nested DateTime
fields (e.g. `"meta.expires_at"`). Defaults to `"ttl"`. The engine extracts the
DateTime value during record encoding and stores it in the record header for O(1)
expiry checks.

### Key Encoding

All keys use a tag-prefixed binary format with `\x00` separators and sort-preserving
BSON value encoding. Doc IDs are length-prefixed (`[type:1][len:2 BE][bytes]`) so
they can be embedded in index keys without ambiguity, which limits an encoded id
to 65,535 bytes. A write whose primary key (`_id` by default) encodes longer
fails with `InvalidDocument` before the document or any of its index entries is
written, and a lookup or delete by such an id finds nothing. As with a duplicate
key, validators and `inserting` triggers have already run by then, so a trigger's
own writes stay in the transaction
([#54](https://github.com/definitelycarter/slate/issues/54)).

- **Collection metadata** — `c\x00{cf}\x00{name}` stores collection config in the `_sys_` CF. Collections are scoped per column family: the pair `(cf, name)` is the unique identity.
- **Index config** — `x\x00{cf}\x00{collection}\x00{field}` stores index metadata.
- **Vector-index config** — `y\x00{cf}\x00{collection}\x00{field}` stores a vector index's spec, apart from `x` so loading secondary indexes never sees it.
- **Function config** — `{tag}\x00{cf}\x00{collection}\x00{name}` stores trigger (`t`) / validator (`v`) / UDF (`d`) metadata.
- **Record** — `r\x00{collection}\x00{doc_id}` → encoded `Record` (BSON bytes + optional TTL). Lives in the actual CF, not `_sys_`.
- **Index** — `i\x00{collection}\x00{field}\x00{value_bytes}{doc_id}` → metadata (type byte + optional TTL). Lives in the actual CF. For a **compound** index `{field}` is the component names joined by `\x01` and `{value_bytes}` is the per-component values concatenated, with one type byte and one cumulative end offset per component in the metadata; a single-field index is the one-component case of the same layout. A single-field index is sparse (no entry for a missing, null or non-scalar value), but a compound index has exactly one entry per document: a null component is stored as a `Null` marker and a missing, array or sub-document one as an `Undefined` marker (index-encoding v3; see [Compound Indexes](rfcs/compound-indexes.md)).
- **Unique index** — `u\x00{collection}\x00{field}\x00{type_byte}{len}{value_bytes}` → owning `doc_id`. Written only for unique indexes, *in addition to* the `i` entry: the doc_id is dropped from the key (a unique value has one owner) so the key doubles as a point-lookup enforcement slot. Numbers share one type byte and the f64 key, and a missing field and `null` share a `Null` slot (zero length) unless the index is sparse (index-encoding v4); each component is one `[type_byte][len : u32 BE][value_bytes]` block, a single-field key being the one-component case. The length keeps a string that holds a type byte from running into the next component, which made distinct compound values collide before index-encoding v5 ([#115](https://github.com/definitelycarter/slate/issues/115)). Lives in the actual CF. See the [Unique Indexes RFC](rfcs/unique-indexes.md) for the enforcement and slot-ownership design.
- **Array marker** — `a\x00{collection}\x00{field}\x00{doc_id}` → empty. One per document whose value at a single-field, non-`.[]` index path is an **array** (which the `i` index holds no entry for). Maintained by the same index diff as `i`/`u`; before planning, slate-db checks the field's prefix for any marker (`has_array_values`, one `has_prefix` seek) and passes the array-free fields to the planner (`CollectionMeta::scalar_only`), which only then answers a Mongo equality or array-distributing predicate (a `find` range bound or `$regex`) from the scalar index alone. A separate keyspace, so index range, covering and unique scans never see it. Added in index-encoding v2. Lives in the actual CF.
- **Vector data** — `w\x00{collection}\x00{field}\x00{doc_id}` → the vector packed in the index's element width (`float32`, `float16` or `int8`), behind the same TTL header as a record (`[0x00]`, or `[0x01][8-byte LE millis]`). A keyspace apart from `i`, so secondary index scans never sweep in vector entries. Lives in the actual CF.

### Record Format

Records are stored as a version-tagged byte sequence:

- `[0x00][BSON...]` — no TTL
- `[0x01][8-byte LE i64 millis][BSON...]` — with TTL expiry timestamp

### TTL

TTL filtering is handled inside the engine. The transaction captures `now_millis` at
creation time. `get()`, `scan()`, and `scan_index()` skip expired records
transparently — callers never see expired data. `EngineTransaction::purge` deletes a
collection's expired records and their index entries; `slate-db` calls it from
`Database::purge_expired` and from an optional periodic sweep thread (opt-in via
`DatabaseBuilder::with_sweep(interval)`, behind its default `runtime` feature, so
not in the wasm build).

### Index Maintenance

On `put()`, the engine reads the old record (if any), computes an `IndexDiff` between
the old and new index entries, and applies only the changes (deletes for removed
values, inserts for new values). A fast path skips the diff entirely when the old and
new record bytes are identical.

On `delete()`, the engine reads the existing record, generates all its index entries
via `IndexDiff::for_delete`, and removes them.

### IndexEntry

`scan_index()` returns an iterator of `IndexEntry` values. Each entry holds raw key
and metadata bytes with pre-computed offsets for lazy decoding — `doc_id()` and
`value()` are only parsed to `RawBson` when the consumer calls them. In the common
path (non-covered queries), only `doc_id()` is called, avoiding unnecessary work.

### Catalog

The `Catalog` trait provides collection and index lifecycle: `create_collection`,
`drop_collection`, `create_index` (with backfill), `drop_index`, `collection`
handle resolution, and function management (`create_function`, `drop_function`,
`load_functions`). The methods take a `cf` parameter (`list_collections` takes an
`Option`, `None` listing every column family) — collections are scoped per
column family, so the pair `(cf, name)` is the unique identity.

