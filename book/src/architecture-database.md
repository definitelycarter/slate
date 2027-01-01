# Database & Bindings

## Tier 3: Database Layer (`slate-db`)

### Overview

The database layer composes the query stack (Tier 2) over `slate-engine` and exposes the user-facing `Database`/`Transaction` API. It translates a request through a front-end, lowers it with `slate-planner`, and runs it with `slate-executor`; storage operations (record reads, writes, scans, index lookups) are delegated to `slate-engine`'s `EngineTransaction` trait.

### Document Model

Records are `bson::Document` values. There is no custom `Cell` type for stored records — BSON's native types (`String`, `Int64`, `Double`, `Boolean`, `DateTime`, `Array`, `Document`) are used directly. (`Value` in `slate-value` is only the undefined-or-BSON domain that functions and UDFs evaluate over.) This means nested documents and arrays are first-class citizens.

```rust
let doc = doc! {
    "name": "Alice",
    "status": "active",
    "contacts_count": 42,
    "address": {
        "city": "Austin",
        "state": "TX",
        "zip": "78701"
    }
};
```

### Database and Transactions

The `Database` is generic over `Store`. `begin(read_only)` returns a transaction;
every collection-scoped operation hangs off a `db.collection(name)` handle (or
`db.cf(cf).collection(name)` for a non-default column family) and runs against the
transaction you pass to its terminal. Operations are **lazy builders** — nothing
runs until a terminal (`.execute(&txn)`, `.iter::<T>(&txn)`, `.iter_raw(&txn)`).

```rust
use slate_db::DatabaseBuilder;
use slate_db::v2::{IndexOptions, TriggerFunction, ValidatorFunction};
use bson::doc;

#[derive(serde::Deserialize)]
struct User { name: String }

let db = DatabaseBuilder::new().open(store)?;

// Create a collection (default column family; pk_path defaults to "_id")
let txn = db.begin(false)?;
db.collections().create("users").execute(&txn)?;

// A reusable handle to the collection
let users = db.collection("users");

// Insert — builders finished with .execute(&txn) → WriteResult { affected }
// (for an update, `affected` also counts matched documents it left unchanged)
users.insert_one(doc! { "name": "Alice", "status": "active" }).execute(&txn)?;
users.insert_many(vec![
    doc! { "_id": "bob",   "name": "Bob" },
    doc! { "_id": "carol", "name": "Carol" },
]).execute(&txn)?;

// Query — find() is a lazy read; a terminal streams it as a std Iterator
for doc in users.find(doc! {}).iter::<User>(&txn)? {  // iter::<T> — deserializes into T
    let doc = doc?;
}
// or raw access, no deserialization:
for raw in users.find(doc! {}).iter_raw(&txn)? {      // yields RawDocumentBuf
    let raw = raw?;
}

// find_one — take the first row of the iterator
let one = users.find(doc! { "_id": "bob" }).iter::<User>(&txn)?.next().transpose()?;

// Count — the std Iterator's own count (usize)
let n = users.find(doc! {}).iter_raw(&txn)?.count();

// Update (merge — preserves unspecified fields). Defaults to ALL matches;
// .one() restricts to the first.
users.find(doc! { "status": "active" })
    .update(doc! { "$set": { "status": "archived" } }).execute(&txn)?;
users.find(doc! { "_id": "bob" })
    .update(doc! { "$set": { "status": "archived" } }).one().execute(&txn)?;

// Replace (full document swap, single row, pk preserved)
users.find(doc! { "_id": "carol" })
    .replace(doc! { "name": "Carol", "status": "inactive" }).execute(&txn)?;

// Delete — ALL matches, or .one() for the first
users.find(doc! { "status": "inactive" }).delete().execute(&txn)?;
users.find(doc! { "status": "archived" }).delete().one().execute(&txn)?;

// Index management
users.indexes().create("email", IndexOptions::default()).execute(&txn)?; // backfills
users.indexes().remove("email").execute(&txn)?;
users.indexes().list(&txn)?;                       // -> Vec<String> (includes the automatic "ttl" index)

// Triggers — native: register a Rust fn in the bag (with_trigger /
// triggers().register), then bind it to the collection here. `audit` and
// `require_name` must be registered, or writes to `users` in later transactions
// are refused (a binding applies from the next transaction on).
users.triggers()
    .create("audit_trigger", TriggerFunction::from_name("audit"))
    .execute(&txn)?;
// Validators — native: register a Rust fn in the bag (with_validator /
// validators().register), then bind it to the collection here.
users.validators()
    .create("require_name", ValidatorFunction::from_name("require_name"))
    .execute(&txn)?;

// Collection management
db.collections().list(&txn)?;                      // -> Vec<String> (this column family)
db.collections().remove("users").execute(&txn)?;   // removes data, indexes, metadata

txn.commit()?;
```

> **Flat by design (db-level API).** A few db-scoped operations stay methods on
> `Database`/`Transaction` rather than handle builders (see the
> [Public API Ergonomics RFC](./rfcs/db-api-cleanup.md)):
> `db.verify(cf, coll)` / `db.repair(cf, coll)` (integrity), `db.stats()`, and the
> db-global `db.list_collections()` (every column family, as `(cf, name)` pairs —
> distinct from the cf-scoped `collections().list()` above).

### Concurrency and the Transaction Contract

A transaction makes the same guarantee on **every** backend:

> A transaction observes a consistent snapshot taken at `begin`, sees its own
> writes (read-your-writes), and commits atomically — all-or-nothing. Concurrent
> writers are serialized **or** detected as conflicts at commit; in the conflict
> case `commit()` returns `DbError::Conflict` and the transaction may be
> retried.

Hook bindings are the exception to read-your-writes: a transaction runs the
validator and trigger bindings as of its `begin`, so one it creates applies only
to later transactions.

The conflict possibility is part of the contract **on every backend**, even
those where it can't fire today — so a program written and tested against one
backend stays correct on another. The write-concurrency model is where the
backends differ:

| Backend       | Writers                | Conflict at commit?                    |
|---------------|------------------------|----------------------------------------|
| `MemoryStore` | single (serialized)    | impossible by construction             |
| `redb`        | single at a time (MVCC)| impossible by construction             |
| `RocksDB`     | multiple (optimistic)  | **yes** — write-write detected, one side fails |

Reads agree across all three (snapshot isolation + read-your-writes); only the
*write* model splits. On RocksDB a concurrent writer can make `commit()` fail
with `DbError::Conflict`; the serialize-writers backends never raise it.

Snapshot isolation is genuine on every backend, including RocksDB: memory and
redb get a consistent read view from their native `ArcSwap` / MVCC snapshots,
and RocksDB pins a snapshot at `begin` (optimistic `set_snapshot`) and threads
it into every read, so a transaction that reads a key twice sees the same value
even if another transaction commits a change in between — not the
latest-committed value a plain optimistic read would return.

**Retry with `transact`.** Rather than hand-roll a begin/commit/retry loop,
wrap the unit of work in `Database::transact`. It begins a write transaction,
runs the closure, commits, and on `DbError::Conflict` retries in a fresh
transaction up to a bounded budget — the safe-by-default home for the optimistic
path:

```rust
// Begins, runs, commits; retries on a commit-time conflict (bounded).
let moved = db.transact(|txn| {
    let users = db.collection("users");
    users.find(doc! { "_id": "alice" })
        .update(doc! { "$inc": { "balance": -10 } }).one().execute(txn)?;
    users.find(doc! { "_id": "bob" })
        .update(doc! { "$inc": { "balance":  10 } }).one().execute(txn)?;
    Ok(10)
})?;
```

The closure is `FnMut` and may run more than once, so keep it idempotent across
retries — route every read and write through the supplied `txn` and don't rely
on side effects from an aborted attempt. Retries are **bounded and back off
nothing by default**, so the helper needs no clock and is safe on `wasm32`
(where `std::thread::sleep` is unavailable); a native caller that wants to space
attempts out injects a sleep/backoff via `RetryPolicy::with_backoff` and
`transact_with`. A persistent conflict surfaces as `DbError::Conflict` once the
budget is exhausted.

**`delete_range` is the one non-transactional operation.** `Store::delete_range`
(store tier only; `Database` does not expose it) prunes a key range *outside* any transaction: in-flight read transactions
(holding a snapshot) won't see the deletes. On memory and redb it takes its turn
as a writer, so it waits for an open write transaction to finish; calling it on
the thread that holds one deadlocks. On RocksDB it doesn't wait and takes no part
in conflict detection, so a transaction can re-insert keys it just wiped. It exists
because a coarse range prune is far cheaper than a transactional one; use it for
user-scoped pruning (e.g. clearing one user's cache), not for global cleanup
while transactions are in flight.

**Not in v1:** savepoints / nested transactions (partial rollback). None of the
three backends expose savepoints natively, so this would be engine-level
write-buffering — deferred to its own RFC
([#33](https://github.com/definitelycarter/slate/issues/33)). The contract above is flat: begin →
ops → commit/rollback, with no partial rollback implied.

#### Write skew on RocksDB

RocksDB checks only what a transaction **wrote**. Reads come from the `begin`
snapshot but aren't tracked, so a commit succeeds even if data it read has since
changed. Two transactions that each read what the other changes can therefore both
commit, and together break a rule that each of them checked:

```text
Rule: at least one of x and y stays on.        Start: x on, y on.

  A: reads y (on), so it may turn x off        B: reads x (on), so it may turn y off
  A: commits                                   B: commits   (no conflict)

Result: both off.
```

This is *write skew*, which snapshot isolation allows. `transact` doesn't help,
because there is no conflict to retry. Memory and redb rule it out by running write
transactions one at a time.

To prevent it on RocksDB, make both transactions write the same document, so one of
them conflicts: for example, `$inc` a version counter on a document that stands for
the rule. The write has to change something, since an update that leaves a document
as it was writes nothing. [Unique indexes](./querying.md#unique-indexes) don't need
this: two transactions claiming one value write the same index key, and so conflict.
Nor do [equal numeric ids](./querying.md#equal-numeric-ids): inserting `1_i32` and
`1_i64` writes different keys, so an insert also reads the other keys *for update*,
which the commit does check.

### Resource Limits and Safety Valves

Slate runs *inside* the host application's process, so a runaway query must not be
able to take it down. Two cooperative valves bound its time and memory. Both are **off by
default** (unbounded) and configured as a database-wide default with an optional
per-query override.

**A — query deadline.** A per-query `Duration` after which a query aborts with
`DbError::Timeout`. It is *cooperative*, not preemptive: nodes check an elapsed-time
budget *between rows*, one clock read every 1024 rows, amortized to noise. The check
reads the same injectable clock that backs TTL and `GETCURRENT*`
(`DatabaseBuilder::with_clock`), so it is wasm-safe and deterministically testable.
These nodes check it:

- **Scans**: `Scan`, `IndexScan`, `CompoundIndexScan`, `IndexIntersect`, and the
  vector kNN scan.
- **`Unwind`**, which makes the rows of a `JOIN`. A query can supply the array itself
  (`JOIN x IN [1, 2, …]`) and nested joins multiply, so one stored document can become
  millions of rows. It counts across its input rows, and counts each row both when it
  is built and when it is handed on. A subquery's `FROM x IN …` is an `Unwind` too.
- **`KeyLookup`**, whose ids can come from the query (`_id IN (…)`).
- **`Sort`, `Aggregate` and `Subquery`**, as they hand rows on. They drain their source
  first, so the scan's checks are over before the nodes above them do their work.

`Values` doesn't check, because it also carries the documents of an insert, which a
default deadline doesn't stop.

A query can still overrun its deadline between two checks:

- Up to 1024 rows pass between clock reads, so rows that are slow to evaluate add up.
- Evaluating one expression isn't interrupted, nor is the sort inside `Sort` or a
  backend call blocked off-CPU.
- The clock starts once the query is planned, so parsing and planning a very long query
  don't count.

Time the caller spends between reading rows does count, for a scan and for sorted,
grouped or joined results alike: the clock keeps running while a cursor is open.

**B — materialization cap (the OOM guard).** A ceiling on the rows a *blocking*
node may buffer before aborting with `DbError::LimitExceeded`. It bounds every
unbounded-memory path in the executor: `Sort`, `IndexMerge`, `Distinct`, `Aggregate` (GROUP BY; it caps the
rows *consumed*, so an `ARRAY_AGG` folding every row into a single group is bounded
too), and the vector kNN's `WHERE` pre-filter candidate set. The cap is checked *as
each buffer grows*, so it trips before the memory is spent, not after.

**Always on: the nesting limit.** A stack overflow can't be caught, so a query
nested more than 64 levels deep is refused with `DbError::InvalidQuery` before it
is planned. This isn't configurable, and the length of a list or an `AND`/`OR`
chain doesn't count towards it; see
[Querying → Query size and nesting](./querying.md#query-size-and-nesting).
Data has its own limit of 100 levels, checked on every write, parameter and decode;
`slate-rawbson` owns the check, and `slate-db` counts levels while it serializes an
owned input, before there are bytes to check. See
[Querying → Document depth](./querying.md#document-depth).

**Configuration.** Set a database-wide default with
`DatabaseBuilder::with_limits(QueryLimits { … })`, or the field-at-a-time
`with_deadline` / `with_materialization_cap`; override per query with `.deadline(..)`
/ `.materialization_cap(..)` on the `find` / `query` / `distinct` builders. A field
left unset on an override inherits the database default. `Timeout` and
`LimitExceeded` are distinct error shapes so a caller can tell "too slow" from "too
big"; neither is retryable — raise the limit, or narrow the query (add a `LIMIT` or
an index) so it streams instead of materializing.

**Scope.** A per-query override (`.deadline(..)` / `.materialization_cap(..)`) exists
only on the read builders. Writes have no override but inherit the database-wide
limits, so a default deadline still bounds an update or delete, whether it scans or
looks up a list of ids. One that times out part-way leaves the documents it already
changed in the open transaction, [like any failed statement](./scripting.md#a-failed-statement-is-not-undone),
so roll back unless you want to keep them. To change more documents than the deadline
allows, split the ids over several statements. The store-level `delete_range` is not deadline-checked. Reads a query makes inside a
write transaction are covered on every backend: redb reads those scans in chunks
(see [Storage](./architecture-storage.md#implementation-redb-redbstore)), so
`LIMIT`, the deadline and the cap see them as they go. Input-size limits (max document / key /
value size → `DbError::TooLarge`, [#36](https://github.com/definitelycarter/slate/issues/36))
and a rows-*examined* cap ([#37](https://github.com/definitelycarter/slate/issues/37))
are designed in the [Resource Limits RFC](./rfcs/resource-limits-and-safety-valves.md)
but deferred.

### Query Execution

`slate-planner` lowers a request to a `Plan` (a tree of `Node`s); `slate-executor` streams it with lazy materialization. See [Querying](./querying.md) for the full reference with all plan scenarios.

**Planning** builds a pipeline (a join-free `find` reads bottom-to-top):

```
Scan / (IndexScan|IndexMerge → KeyLookup) → [Bind/Unwind] → Filter → Sort → Project → Limit
```

**Two tiers:**

1. **ID tier** — `Scan` streams documents; `IndexScan` and `IndexMerge` produce document IDs without touching document bytes, and `KeyLookup` fetches the documents for an ID stream.
2. **Value tier** — the binding-aware nodes (`Filter`, `Sort`, `Project`) operate on `Option<RawBson>` values via the `slate-eval` raw evaluator, borrowing individual fields out of the row's bytes (through the `slate-rawbson` scanner) with no `bson::Document` materialization. `Project` builds `RawDocumentBuf` output with `append()`, copying selected fields by reference. A `find` terminal `.iter::<T>(&txn)` deserializes each row into `T`, or `.iter_raw(&txn)` yields `RawDocumentBuf` with no deserialization.

For a join-free query the planner binds the whole row to a single alias (`RowBinding::Alias`) with no per-row environment wrapper; only joins materialize a multi-binding row environment via `Bind`/`Unwind`.

**Key properties:**

- **No deserialization** — the entire pipeline stays in raw bytes. Rows that fail a filter are never cloned or materialized.
- **Compiled expressions** — `Filter`/`Project` compile their expression once per node execution (`raweval::compile`; once per outer row inside a correlated subquery) and evaluate the resolved form per row, rather than re-walking the AST.
- **Sargability** — equality/range conjuncts on indexed fields push into an `IndexScan`; a primary-key equality or list becomes a direct `KeyLookup`; the rest stays a residual `Filter`.
- **Index union for OR** — OR queries with indexed branches use `IndexMerge(Or)` to combine ID sets, avoiding full scans.
- **Dot-notation field access** — filters, sorts, and projections support nested paths like `"address.city"`.
- **Plan-time hook resolution** — triggers and validators are resolved from a snapshot at plan time and wired into the plan tree: each storing write carries its validators and before-triggers as `WriteHooks`, after-triggers wrap it as `Plan::Trigger` (except upsert, which fires its after-triggers from its own `WriteHooks`, since only each document's outcome says whether it was inserted or updated), and a delete's before-triggers are a `Node::Trigger`. Zero overhead for collections without hooks. See [Triggers & Validators](./scripting.md).
- **Native validators and triggers** — both are native Rust (`dyn Validator` / `dyn Trigger` from a database-scoped bag, resolved once per query and run behind a panic boundary); validators are `Pure` (they see only the final document, just before it is stored), triggers get a column-family-confined read-write context. There is no embedded VM, so the whole query stack builds without `mlua` and compiles to `wasm32`. Register functions before open via `DatabaseBuilder::with_trigger` / `with_validator`, or at runtime via `triggers().register` / `validators().register`.

### Logical Export / Import

`slate-db` also owns logical dump/reload — `Database::export(...)` and
`Database::import(...)` — the backend-neutral counterpart to the physical
`BackupStore::backup` in the [storage tier](./architecture-storage.md). It lives
here because only this tier sees the collection catalog (`pk_path`, `ttl_path`,
secondary / compound / unique indexes, vector indexes, and validator / trigger /
UDF bindings); the store layer sees only keys and bytes.

A dump is a directory:

```
dump/
  manifest.bson   ← versioned collection definitions (format v4)
  0001.bson       ← one streamed document file per collection (concatenated raw BSON),
  0002.bson         named by the manifest in manifest order
```

Stream file names are generated and recorded in each collection's definition
(`CollectionDef::file`), never derived from the cf and collection names. Those
names are unrestricted, so the old `<cf>.<collection>.bson` rule let two
collections share a file (cf `a.b` + `c` and cf `a` + `b.c`) and let a name such
as `/../x` write outside the dump directory. Import checks every stream name before
it writes anything: each must be a plain file name inside the dump directory, and
no two may name the same file. That covers the same name, and two names the file
system stores as one file (`A.bson` and `a.bson` on a case-insensitive file system,
or hard links). On unix this is decided by device and inode, so a dump made on a
case-sensitive file system with collections `Users` and `users` still imports;
elsewhere names are compared without case.

Dump files are never read or written through a link. Import refuses a manifest or
stream file that is a symbolic link (or any other non-regular file), before it
writes anything. Export removes whatever entry already has a file's name and
creates the file with `create_new`, which fails rather than follow a link planted
in between, so a link left in the target directory cannot redirect a write outside
it.

`export` walks each collection through a read-only snapshot and streams native raw
BSON. `import` recreates collections from the manifest, reloads documents, and
**rebuilds index entries from the records** — index entries are never dumped. That
is the same "records are the source of truth" contract used by repair and the
encoding migration, and it means the target backend always gets correctly-encoded
indexes for *its* current encoding version. Consequently a dump round-trips across
backends (e.g. redb → RocksDB), which physical backup cannot do.

Each collection definition (`CollectionDef`) records every secondary index as an
`IndexDef` (its component fields in key order, so compound indexes are explicit,
plus `unique` and `sparse`), every vector index as its full `VectorIndexSpec` (path, dims,
metric, element width), and the validator / trigger / UDF bindings as
`BindingDef { name, func }` pairs. Native code is never dumped: the importing
process registers the same functions, and a binding whose target is missing is
recreated anyway and reported by `dangling_bindings()` (a dangling validator or
trigger blocks writes, as for any unresolved binding). For a collection the import
creates, bindings are recreated after its documents load, so those documents are
not re-validated and triggers do not re-fire. An existing target collection is
reused as is: the manifest's definition and bindings are not applied, and the
collection's own validators and triggers run on the imported documents. Version-2 dumps (stream files named `<cf>.<collection>.bson`) and
version-1 dumps (index identities + unique subset only, same naming) still import;
import derives their stream names with the old rule and refuses the manifest if two
derived names match or one would leave the dump directory, since such a dump cannot
hold each collection's documents.

Scope is whole-DB or per-collection in both directions. On an existing target, a
dumped document collides when its primary key is already there or a unique index
already holds one of its values for another document. An equal number of another
type is the same primary key ([Equal numeric ids](./querying.md#equal-numeric-ids)),
whether it was stored before or came earlier in the dump: `Overwrite` then keeps the
last document's fields under the `_id` stored first. `OnCollision::Error`
(default) aborts the import on either. `Overwrite` upserts by primary key, but a
unique value held by a different document still aborts the import (that document
is not replaced). `Skip` skips the dumped document on either collision; it is
checked before any trigger runs for it, so a skipped document writes nothing. An
abort rolls back the whole import, which runs in one transaction. The BSON
canonical format is lossless — ObjectId, DateTime, and Decimal128 survive a
round-trip. Public types (`Manifest`, `CollectionDef`, `IndexDef`, `BindingDef`, `ExportOptions`,
`ImportOptions`, `ExportReport`, `ImportReport`, `OnCollision`) are re-exported
from `slate-db`. See the
[Logical Export / Import RFC](./rfcs/logical-export-import.md). JSONL interop export
is deferred ([#38](https://github.com/definitelycarter/slate/issues/38)); `.seed` already ingests JSONL.

## Platform Bindings

### `slate-uniffi` — Swift/Kotlin

UniFFI bindings for Apple and Android platforms. Wraps `Database<StoreImpl>` in a `SlateDatabase` object with auto-commit `read()`/`write()` helpers. Documents cross the FFI boundary as raw BSON bytes (`Vec<u8>`). Feature-gated store selection: `memory`, `redb`, `rocksdb`.

### `slate-wasm` — JavaScript/WebAssembly

wasm-bindgen bindings for browser and Node.js. Wraps `Database<MemoryStore>` in a `SlateDb` struct exported to JavaScript. Accepts and returns plain JS objects — BSON conversion happens internally via `serde-wasm-bindgen`, so no BSON library is needed on the JS side.

```js
const db = new SlateDb();
db.create_collection("users");
db.insert_one("users", { _id: "u1", name: "Alice", age: 30 });

const docs = db.find("users", { name: "Alice" });
// [{ _id: "u1", name: "Alice", age: 30 }]
```

**Key properties:**

- **Auto-commit** — each method creates a transaction, executes, and commits/rolls back. Same pattern as `slate-uniffi`.
- **JS-native interface** — `JsValue` in/out via `serde-wasm-bindgen`. No `Uint8Array` encoding required.
- **Mutations return documents** — insert, update, delete all return the affected documents as an `Array` of JS objects. Use `.length` for count (an update omits documents it left unchanged, which a Rust `WriteResult.affected` would count, [#89](https://github.com/definitelycarter/slate/issues/89)).
- **MemoryStore only** — no filesystem access on wasm32. Persistent storage (OPFS, IndexedDB) is future work: see the [MemoryStore Persistence RFC](./rfcs/memorystore-persistence.md) ([#50](https://github.com/definitelycarter/slate/issues/50)).
- **Clock injection** — uses `Date.now()` via `js_sys` since `SystemTime::now()` panics on wasm32. Injected through `DatabaseBuilder::with_clock()`; `RAND()` likewise gets `Math.random` through `with_rand()`.
- **No native runtime deps** — `slate-db` is pulled with `default-features = false`, excluding the native PRNG/TTL pieces (`rand`/`getrandom`, which don't target wasm32). Triggers, validators, and UDFs are native Rust functions with no embedded VM, so `slate-db` compiles to wasm32 with them intact — a Rust crate built for wasm registers them via `with_trigger` / `with_validator` / `with_udf` like any other build. The `SlateDb` JS binding doesn't expose hook registration yet. The `wasm32-unknown-unknown` build of this crate is guarded in CI.
