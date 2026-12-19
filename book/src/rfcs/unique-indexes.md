# RFC: Unique Indexes

> **Status: implemented.** Extracted from the roadmap; the [roadmap](../roadmap.md)
> tracks status at a glance.
>
> **Remaining work is tracked in** [#40](https://github.com/definitelycarter/slate/issues/40).
> Numeric collapse, missing-as-null and the `sparse` option landed in index-encoding
> v4 ([#20](https://github.com/definitelycarter/slate/issues/20)); length-prefixed
> components in v5 ([#115](https://github.com/definitelycarter/slate/issues/115)).

Single-field unique indexes enforce that no two live documents share the same value for a field. Created via `collection(..).indexes().create(path, IndexOptions::unique())`; violations surface as `UniqueViolation { index, value, existing_id }`.

## Design: dual index format

A unique index is still a normal indexed path — it keeps its value-first `i` entry, so every existing read path (index scans, range scans, covered projections) works unchanged. It additionally writes a second, point-lookup entry under a distinct `u` tag:

```
i (scan):     i\0{collection}\0{field}\0{value_bytes}{doc_id_lp}   value: [type][ttl?]
u (enforce):  u\0{collection}\0{field}\0{type_byte}{len}{value_bytes}   value: {doc_id_lp}
```

The `u` key omits the doc_id (a unique value has at most one owner) and folds the BSON type byte into the key so distinct types never alias onto a single slot. Every number shares one type byte (`Double`) and is keyed by its f64 projection, the same 8-byte key the `i` index uses (see [Numeric uniqueness across types](#numeric-uniqueness-across-types)). The null slot is the `Null` type byte with a zero length and no value bytes. Each component is one `[type_byte][len : u32 BE][value_bytes]` block, and a compound key concatenates one per component (a single-field key is the one-component case). The length makes each block self-delimiting: before index-encoding v5 the blocks had none, so a string holding a type byte could run into the next component, and `("a", "b\x02c")` and `("a\x02b", "c")` were one key ([#115](https://github.com/definitelycarter/slate/issues/115)). `u` keys are only ever looked up by equality, never range-scanned, so a length prefix is enough and needs no escaping. It also lets a `UniqueViolation` show a compound value as its tuple, `(a, b)`. The owning `_id` lives in the entry value, so the same `u` entry doubles as a point-lookup that returns the document id directly (see the planner follow-up).

## Enforcement

Two cooperating mechanisms:

- **In-snapshot check** — before writing a `u` entry, `apply_index_changes` point-reads the `u` key. A slot owned by a different document is a `UniqueViolation`; a slot already owned by the same document is idempotent. This catches duplicates already visible to the transaction (committed, or written earlier in the same transaction — e.g. an `insert_many` with internal duplicates).
- **Store conflict detection** — two *concurrent* transactions inserting the same value write the same `u` key. On RocksDB (`OptimisticTransactionDB`) this collides as a write-write conflict at commit and one fails. MemoryStore and redb serialize writers (single global write lock / single-writer), so the second writer simply observes the first's committed slot. All three backends are sound — by conflict detection or by serialization.

## Why scalar-only is sound

Uniqueness is defined here for single scalar values. A non-multikey path resolves to **at most one** value per document, so the value → `_id` mapping is one-to-one and the doc_id-less `u` key is unambiguous. An array or sub-document value — or a path that reaches the field through an array — produces no `u` entry, so any number of such documents may coexist; `NaN` likewise gets none, since it equals nothing. Multikey (`[]`) paths are rejected at creation — array fan-out would imply cross-element uniqueness (no two documents may share *any* element), a semantic deferred to the multikey follow-up.

## Missing, null and `sparse`

Sparseness used to fall out of the encoding (an absent field produced no `u` entry) rather than being chosen. It is now decided ([#20](https://github.com/definitelycarter/slate/issues/20)), following MongoDB 8.0 (tested) and Cosmos DB:

- **Default: missing counts as null.** A document missing the field and one holding `null` share one null slot, so at most one document may go without the field. A path that stops at a scalar or `null` before its end (`a.b` on `{a: 5}`) is missing. For a compound index each missing component is keyed as null: `{v: 1}` twice clashes, `{v: 1}` and `{v: 2}` don't, `{v: 1, g: null}` and `{v: 1}` clash.
- **`IndexOptions::sparse`** (MongoDB's `sparse: true`): a document **missing** the field claims no slot; for a compound index, only a document missing **every** component is skipped (`{v: 1}` twice still clashes). An explicit `null` still claims the null slot, so two `{v: null}` clash even on a sparse index. `sparse` requires `unique`; a sparse non-unique index is rejected at creation.

`sparse` is stored in the index config value (`0x01` unique, `0x01 0x01` sparse unique; catalog v3) and in the export manifest (`IndexDef::sparse`, manifest v4). Indexes created before it existed are non-sparse.

## Numeric uniqueness across types

The `u` key folds the BSON type byte in (see [dual index format](#design-dual-index-format)), so the index **as currently shipped** enforces uniqueness over the `(type, value)` pair: `Int32(5)` and `Double(5.0)` are distinct slots and may coexist — even though the comparison layer (`compare_bson`) treats them as **equal**, projecting every numeric to f64. That per-type behavior makes uniqueness disagree with slate's own query engine, and it matches *neither* reference system (both MongoDB and Cosmos collide `5` and `5.0`).

**Decision: collapse to the f64 key — uniqueness follows `compare_bson`.** `5`, `5L`, and `5.0` are one value, so a unique field admits one of them. This aligns uniqueness with the query layer and the regular `i` index (both already project numerics to f64) and with the Cosmos oracle.

The cost of collapsing is inheriting the f64 model's lossiness past 2⁵³: `Int64(2⁵³)` and `Int64(2⁵³+1)` round onto the same key, so the second would be rejected as a duplicate. We accept it, for three reasons:

- **slate already chose f64.** `compare_bson`, arithmetic, and the regular index all collapse numerics; keeping unique per-type was the lone exception, not a principled stance. The read path already cannot tell `2⁵³` from `2⁵³+1`, so collapsing the constraint adds no new class of imprecision.
- **Cosmos — the oracle — is pure f64 and owns this ceiling.** Every JSON number is IEEE 754 binary64; the documented safe-integer range is ±(2⁵³−1), and beyond it Cosmos instructs callers to store the value as a *string*. Collapsing makes slate consistent with the oracle, ceiling included.
- **MongoDB was the considered alternative, deferred.** Mongo also collides `5`/`5L`/`5.0`, but its comparator is *exact* — it never casts to double, so `Int64(2⁵³)` and `Int64(2⁵³+1)` stay distinct. That is a strictly better model, but a different one: adopting it means reworking `compare_bson` + arithmetic into an exact-number engine (the deferred large-int project in [Unified Numeric Index Key](./unified-numeric-index-key.md)) and would diverge from Cosmos. Out of scope for this decision; revisit only if slate takes on exact numerics engine-wide.

**Guidance.** Mirroring Cosmos: a value that must stay exact *and* unique beyond 2⁵³ should be a string key, not a number. Within ±(2⁵³−1) — every `Int32` and the overwhelming majority of `Int64` use — collapse is lossless.

**Status: implemented (index-encoding v4).** `u` values go through `BsonValue::into_index_value` (as the `i` index does), and the type-byte question is settled by giving every number one tag (`Double`) while other types keep theirs, so `"5"` and `5` stay distinct. `-0.0` and `0` collapse through `encode_index_f64`. Covered by `unique_index_collapses_numerically_equal_values` in `slate-engine/tests/kv.rs` and `unique_index_rejects_numerically_equal_values` in `slate-db/tests/error_paths.rs`. decimal128 stays out of scope (neither index keys it, though `compare_bson` collapses it), and the precision model itself (exact vs `f64`) is [#55](https://github.com/definitelycarter/slate/issues/55): if that picks exact, unique keys follow it.

## Upgrade

Opening a store written before index-encoding v4 drops and rebuilds every unique index's `u` entries from the records, under the rules above; existing unique indexes become non-sparse. Data that held distinct slots before can clash now (`1` and `1.0`, or two documents missing the field). The upgrade then fails with `UniqueViolation`, naming the index, the value and the document holding the slot, and — since the migration runs in one transaction that never commits — leaves the store unchanged, still at the old version. This matches creating a unique index over duplicate data. Fix the data (or drop the index) with the older build, then open again.

Opening a v4 store rebuilds the `u` entries again, in the length-prefixed v5 layout. v5 slots are a refinement of v4's (two documents that clash under v5 clashed under v4 too), so this step can't fail on a clash.

## Slot-stealing safety (why blind `u` deletes are correct)

Invariant: **`u(x)` exists ⟺ exactly one document holds value `x`, and only that document's own mutation/delete/purge ever removes `u(x)`.**

It holds because every `u` *write* is enforced (a put never overwrites an occupied slot — even an expired one) and every blind `u` *delete* is keyed by the deleting document's own current value (computed from its freshly-read record). No other document can interpose on a slot, so a blind delete only ever removes a slot the acting document owns. The earlier slot-stealing hazard — an expired document's purge deleting a slot another document had stolen — cannot arise, because "block even when expired" makes the steal itself impossible.

## Expired slots (deferred refinement)

A unique value owned by a document that has expired via TTL but not yet been purged continues to block new inserts of that value. This is conservative — never a false accept — and the slot is reclaimed by purge. The alternative (treat an expired slot as free) was deferred: it reintroduces the slot-stealing problem above and requires ownership-checked deletes. "Block until purge" was chosen as the simpler, sound first cut.

## Follow-ups

- **Planner point-get** — equality on a unique field has at most one match. The planner can read the `u` key directly (one point-get, doc_id straight from the entry value) instead of a prefix scan over the `i` keyspace, then a single `ReadRecord`. Purely additive; the `i` scan path stays the fallback. An expired owner's `u` entry resolves to a doc_id whose record `ReadRecord` filters out, so the lookup correctly returns no row. The [numeric collapse](#numeric-uniqueness-across-types) it was gated on has landed, so the `u` key and the `i` index now agree on numbers. The null slot needs care: it holds a document *missing* the field as well as one holding `null`, so an equality on `null` must not be answered from it alone.
- ~~**Compound unique**~~ — *shipped*: uniqueness over a combination of paths (e.g. `(org_id, email)`); see [Compound Indexes](./compound-indexes.md).
- **Multikey unique** ([#40](https://github.com/definitelycarter/slate/issues/40)) — uniqueness across array elements; see [Multikey (Array) Indexes](./multikey-indexes.md).
