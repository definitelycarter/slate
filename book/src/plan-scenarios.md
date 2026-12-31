# Plan Scenarios

The planner chooses a query's source — an `IndexScan`, a `CompoundIndexScan`, an `IndexIntersect`, an `IndexMerge`, a `VectorTopK` (for `ORDER BY VECTORDISTANCE(...) LIMIT k` over a vector index), or a full `Scan` — from the filter shape and the collection's indexes. These worked examples show the plan chosen for each common filter (including the known fallbacks), plus a full pipeline and how `LIMIT` is placed. See [Querying](./querying.md) for the query model.

The following scenarios show how the planner chooses a scan source (sargability and index selection) for different filter combinations. All examples assume:

```
indexed_fields: ["user_id", "status"]
```

> **Reading these trees.** Each query is written as SQL (a Mongo `find` gets the same source — both surfaces lower to one planner — though its residual `Filter` shows the implicit-equality idiom; see scenario 19. Its equality, range and regex also match array elements, so on a field that holds arrays it plans differently: see [Mongo operators](./mongo-operators.md)). Every plan has a `Project` near the root (the identity `Project(c)` for `SELECT *` / `find`, under any `Limit`) over a single inline-bound alias; both are omitted below to focus on source selection. `KeyLookup` fetches documents for an ID stream produced by an index source. The planner uses **every** applicable index — multiple indexed equalities intersect via `IndexIntersect` rather than picking one (an `AND` that also has a range, prefix, compound or `OR` part uses `IndexMerge(And)`) — and a sargable equality that fully covers its index is *consumed* (no residual recheck).

---

### 1. No Filter

**Query:** `SELECT * FROM c`

```
Scan
```

Full scan — reads every document. No filter node needed.

---

### 2. Single Indexed Eq

**Query:** `SELECT * FROM c WHERE c.status = 'active'`

```
KeyLookup
  └── IndexScan(status = "active")
```

The `Eq` on an indexed field becomes an `IndexScan`; `KeyLookup` fetches the matched documents. The equality is *consumed* — a scalar index returns only documents whose `status` equals `"active"`, so no residual recheck is needed.

---

### 3. Single Non-Indexed Condition

**Query:** `SELECT * FROM c WHERE c.score > 50`

```
Filter(score > 50)
  └── Scan
```

No index available — full scan with a filter. Each document is read as raw bytes and `score > 50` is evaluated lazily; documents that fail are never deserialized.

---

### 4. AND — Indexed + Non-Indexed

**Query:** `SELECT * FROM c WHERE c.status = 'active' AND c.score > 50`

```
Filter(score > 50)
  └── KeyLookup
        └── IndexScan(status = "active")
```

The `Eq` on `status` becomes an `IndexScan` (consumed). `score > 50` can't use an index, so it stays a residual `Filter`. The index narrows the candidate set; the filter evaluates the rest lazily.

---

### 5. AND — Multiple Indexed Fields → IndexIntersect

**Query:** `SELECT * FROM c WHERE c.status = 'active' AND c.user_id = 'abc'`

```
KeyLookup
  └── IndexIntersect
        ├── status = "active"
        └── user_id = "abc"
```

Both fields are indexed, so the planner reads **both** indexes and intersects their doc-id streams with a galloping `IndexIntersect`, bounded by the smaller input — a smaller candidate set than either index alone. Both equalities are consumed, so there's no residual filter. (Unlike a pick-one-index strategy, slate applies every index that helps.)

---

### 6. AND — Multiple Indexed + Non-Indexed

**Query:** `SELECT * FROM c WHERE c.user_id = 'abc' AND c.status = 'active' AND c.score > 50 AND REGEXMATCH(c.name, 'alice')`

```
Filter(score > 50 AND REGEXMATCH(name, "alice"))
  └── KeyLookup
        └── IndexIntersect
              ├── user_id = "abc"
              └── status = "active"
```

Both indexed equalities push into the `IndexIntersect` and are consumed. The non-indexable conditions — `score > 50` and the regex on `name` — remain as the residual filter, evaluated lazily on the intersected candidates.

---

### 7. OR — Both Branches Indexed

**Query:** `SELECT * FROM c WHERE c.user_id = 'abc' OR c.status = 'active'`

```
Filter(user_id = "abc" OR status = "active")
  └── KeyLookup
        └── IndexMerge(Or)
              ├── IndexScan(user_id = "abc")
              └── IndexScan(status = "active")
```

Every OR branch is an indexed equality, so the planner builds an `IndexMerge(Or)` — a union of the two index scans' ID sets. The full OR is kept as a residual recheck (not consumed): an index union can over-return, so the filter re-confirms each candidate.

---

### 8. OR — One Branch Not Indexed

**Query:** `SELECT * FROM c WHERE c.status = 'active' OR c.name = 'test'`

```
Filter(status = "active" OR name = "test")
  └── Scan
```

`name` is not indexed. If **any** OR branch can't be served by an index (an equality, range, prefix or containment on an indexed field), the whole OR falls back to a full `Scan` — a disjunction needs every branch to contribute, so one unindexed branch forces scanning everything.

---

### 9. OR — Same Field, Multiple Values (IN-style)

**Query:** `SELECT * FROM c WHERE c.user_id = 1 OR c.user_id = 2`

```
Filter(user_id = 1 OR user_id = 2)
  └── KeyLookup
        └── IndexMerge(Or)
              ├── IndexScan(user_id = 1)
              └── IndexScan(user_id = 2)
```

Effectively an `IN` query. Each value gets its own `IndexScan`, unioned via `IndexMerge(Or)`. Common for multi-tenant access control — "show records for user 1 or user 2." (Each `{user_id: v}` lowers to the implicit-equality idiom `user_id = v OR ARRAY_CONTAINS(user_id, v)`; the planner recognizes the whole idiom as one indexed equality, so the union still forms.)

---

### 10. OR — Three Values (Balanced Tree)

**Query:** `SELECT * FROM c WHERE c.user_id = 1 OR c.user_id = 2 OR c.user_id = 3`

```
Filter(user_id = 1 OR user_id = 2 OR user_id = 3)
  └── KeyLookup
        └── IndexMerge(Or)
              ├── IndexMerge(Or)
              │     ├── IndexScan(user_id = 1)
              │     └── IndexScan(user_id = 2)
              └── IndexScan(user_id = 3)
```

Multiple OR branches pair up into a balanced tree: `((1 Or 2) Or 3)`, and with a fourth `((1 Or 2) Or (3 Or 4))`. Its depth grows with the logarithm of the number of branches, so a list of thousands of values stays shallow (see [Query size and nesting](./querying.md#query-size-and-nesting)). Each `IndexMerge(Or)` unions its children's ID sets.

---

### 11. AND with Nested OR — Intersect the Eq with the OR-Merge

**Query:** `SELECT * FROM c WHERE c.user_id = 'abc' AND (c.status = 'active' OR c.status = 'archived')`

```
Filter(status = "active" OR status = "archived")
  └── KeyLookup
        └── IndexMerge(And)
              ├── IndexScan(user_id = "abc")
              └── IndexMerge(Or)
                    ├── IndexScan(status = "active")
                    └── IndexScan(status = "archived")
```

Both halves are indexable: the `user_id` equality is consumed as an `IndexScan`, and the fully-indexable OR sub-group becomes an `IndexMerge(Or)`. The planner intersects them with `IndexMerge(And)`, narrowing to documents that satisfy both. The OR sub-group is kept as a residual recheck (an index union can over-return).

---

### 12. AND with Nested OR — No Other Indexed Conjunct

**Query:** `SELECT * FROM c WHERE (c.status = 'active' OR c.status = 'archived') AND c.score > 50`

Indexed fields: `["status"]`

```
Filter((status = "active" OR status = "archived") AND score > 50)
  └── KeyLookup
        └── IndexMerge(Or)
              ├── IndexScan(status = "active")
              └── IndexScan(status = "archived")
```

The fully-indexable OR sub-group becomes an `IndexMerge(Or)` (kept as a recheck). `score > 50` isn't indexable, so the residual filter carries both the OR recheck and `score > 50`, evaluated lazily on the narrowed candidates.

---

### 13. OR with Nested ANDs — Falls Back to Scan (known gap)

**Query:** `SELECT * FROM c WHERE (c.user_id = 'abc' AND c.status = 'active') OR (c.user_id = 'xyz' AND c.status = 'pending')`

```
Filter((user_id = "abc" AND status = "active") OR (user_id = "xyz" AND status = "pending"))
  └── Scan
```

Each OR branch is itself a multi-field **AND**. The OR-branch planner recognizes indexed atoms and single-field equalities, but does not yet plan a conjunction branch (pick a branch's best index), so the disjunction can't be indexed and falls back to a `Scan`. **This is a known gap** — tracked in [#74](https://github.com/definitelycarter/slate/issues/74). The intended plan unions a per-branch `IndexScan` (e.g. on `user_id`) via `IndexMerge(Or)`.

---

### 14. OR with Partial Index Per Branch — Falls Back to Scan (known gap)

**Query:** `SELECT * FROM c WHERE (c.user_id = 'abc' AND c.score > 50) OR c.status = 'active'`

```
Filter((user_id = "abc" AND score > 50) OR status = "active")
  └── Scan
```

The second branch (`status = "active"`) is indexable on its own, but the first branch is an AND (`user_id = "abc" AND score > 50`) — the same conjunction-branch gap as scenario 13 ([#74](https://github.com/definitelycarter/slate/issues/74)) — so the whole OR scans. Once OR branches can be planned as conjunctions, this becomes an `IndexMerge(Or)` of the `user_id` and `status` scans.

---

### 15. OR with Unindexed Branch — Fallback to Scan

**Query:** `SELECT * FROM c WHERE (c.user_id = 'abc' OR c.status = 'active') OR (c.count > 5 OR c.name = 'foo')`

```
Filter((user_id = "abc" OR status = "active") OR (count > 5 OR name = "foo"))
  └── Scan
```

The branch `(count > 5 OR name = "foo")` has no index-servable predicate (`count` and `name` aren't indexed). Any unindexed OR branch poisons the whole disjunction, so the query falls back to `Scan` with the full predicate as the residual filter.

---

### 16. Complex — Multi-Level Nesting

**Query:** `SELECT * FROM c WHERE (c.user_id = 1 OR c.user_id = 2 OR c.user_id = 3) AND c.status = 'active' AND (c.count > 5 OR c.name = 'foo')`

```
Filter((user_id = 1 OR user_id = 2 OR user_id = 3) AND (count > 5 OR name = "foo"))
  └── KeyLookup
        └── IndexMerge(And)
              ├── IndexScan(status = "active")
              └── IndexMerge(Or)
                    ├── IndexMerge(Or)
                    │     ├── IndexScan(user_id = 1)
                    │     └── IndexScan(user_id = 2)
                    └── IndexScan(user_id = 3)
```

The AND group has three children:
1. `(user_id = 1 OR user_id = 2 OR user_id = 3)` — fully-indexable OR sub-group → `IndexMerge(Or)`
2. `status = "active"` — indexed equality → `IndexScan` (consumed)
3. `(count > 5 OR name = "foo")` — not indexable → residual

The planner intersects every indexable source: the `status` scan and the `user_id` `IndexMerge(Or)` are combined with `IndexMerge(And)`. The unindexable `(count > 5 OR name = "foo")` and the `user_id` OR recheck remain the residual filter.

If `status` were **not** indexed, the `user_id` OR sub-group is the only indexable source, so it becomes the whole source and everything else is residual:

```
Filter((user_id = 1 OR ...) AND status = "active" AND (count > 5 OR name = "foo"))
  └── KeyLookup
        └── IndexMerge(Or)
              ├── IndexMerge(Or)
              │     ├── IndexScan(user_id = 1)
              │     └── IndexScan(user_id = 2)
              └── IndexScan(user_id = 3)
```

---

### 17. Fully Unindexed

**Query:** `SELECT * FROM c WHERE c.score > 50 AND REGEXMATCH(c.name, 'alice')`

```
Filter(score > 50 AND REGEXMATCH(name, "alice"))
  └── Scan
```

No indexed fields, no equality — full scan. Both conditions are evaluated lazily on raw bytes; rejected documents are never fully deserialized.

---

### 18. Covered Projection Over an Index Scan

**Query:** `SELECT c._id, c.status FROM c WHERE c.status = 'active'`

```
Project([_id, status])
  └── IndexScan(status = "active") covering
```

The query reads only the indexed field and the pk, both of which the index entry already carries (its value and its doc-id). So the planner marks the scan **covering** and drops the `KeyLookup` entirely — the executor synthesizes each `{ status, _id }` row from the entry instead of fetching the document. See [Covered scans](querying.md#covered-scans) for the full rule.

> **Covering applies to compound and dotted-path indexes too.** A query reading only components of a compound index — e.g. `SELECT c.user.id, c.status FROM c WHERE c.user.id = … AND c.status = …` over `(user.id, status)` — is served entirely from the entry (`CompoundIndexScan … covering`, no `KeyLookup`), and a dotted index like `meta.note` synthesizes the nested `{meta: {note}}`. Covering bails — keeping the fetch — the moment the query reads anything the entry can't serve: the whole row, an unindexed field, or a parent/sibling/extension of an indexed path.

---

### 19. Array Containment Without a Multikey Index

**Query:** `SELECT VALUE c FROM c WHERE ARRAY_CONTAINS(c.tags, 'renewal_due')` (where `tags` is an array like `["active", "renewal_due"]`, with **no** `tags.[]` index)

```
Filter(ARRAY_CONTAINS(tags, "renewal_due"))
  └── Scan
```

`ARRAY_CONTAINS` tests whether an array holds a value. The evaluator iterates the array elements, delegating each to the shared scalar comparison (so cross-type coercion works within elements). With **no** `.[]` index on `tags`, this stays a `Scan`: a scalar index holds no array entries, so the containment can't be served from one — add a `tags.[]` multikey index to reach an `IndexScan` (scenario 20). The Mongo `find` form `{ "tags": "renewal_due" }` is equivalent, lowering to the implicit-equality idiom `tags = v OR ARRAY_CONTAINS(tags, v)` so it *also* matches a scalar `tags` — MongoDB's behavior without `$elemMatch`. Because a `tags.[]` index doesn't hold scalars, that form stays a `Scan` even with the index; use `{ "tags.[]": v }` to reach the multikey index. ORDER BY on an array field is accepted, but arrays don't yet sort among themselves: they compare equal and come back in read order ([#71](https://github.com/definitelycarter/slate/issues/71)).

---

### 20. Multikey Index Access — `ARRAY_CONTAINS` over a `.[]` Index

**Query:** `SELECT VALUE c FROM c WHERE ARRAY_CONTAINS(c.tags, 'renewal_due')` (with a `tags.[]` index)

```
Filter(ARRAY_CONTAINS(tags, "renewal_due"))
  └── KeyLookup
        └── Distinct (ids)
              └── IndexScan(tags.[] = "renewal_due")
```

The `tags.[]` multikey index has one entry per array element, so a containment test becomes an element `IndexScan`. Two details make this correct:

- **Dedup.** A document whose array has the value more than once (`tags: ["db", "db"]`) yields its doc-id once per matching element, and `KeyLookup` doesn't deduplicate — so a `Distinct (ids)` collapses the id stream before the lookup, or the same document would return as two rows. It compares ids byte for byte, not by value: ids `1` and `1.0` are two documents. (Every multikey `IndexScan` is deduplicated this way, including the Mongo `{tags.[]: v}` / `MultikeyEq` form; `ARRAY_CONTAINS_ALL`'s `IndexIntersect` already yields each id once.)
- **Retained recheck.** The predicate stays as a residual `Filter`: the element index is a conservative superset (numeric needles scan cross-type, then the recheck keeps it exact), never a false negative.

The index name is derived — SQL carries the bare path `tags`, matched against the registered `tags.[]` index. The Mongo `{tags.[]: v}` form (a `MultikeyEq`) lowers to the identical deduped `IndexScan`. The set forms fan out per value: `ARRAY_CONTAINS_ANY(c.tags, 'a', 'b')` is an `IndexMerge(Or)` of per-value element scans (union), and `ARRAY_CONTAINS_ALL` an `IndexIntersect` of per-value element scans (intersection). A non-scalar or non-literal needle, or the 3-arg `partial` form, is not sargable and stays a `Scan`.

### 21. String Prefix & Equality — `STARTSWITH` / `LIKE` / `STRINGEQUALS` over a string index

**Query:** `SELECT VALUE c FROM c WHERE STARTSWITH(c.name, 'al')` (with a `name` index)

```
Filter(STARTSWITH(name, "al"))
  └── KeyLookup
        └── IndexScan(name starts with "al")
```

A scalar string index is ordered by raw UTF-8 bytes, and a string prefix is exactly a byte prefix, so `STARTSWITH(c.name, 'al')` becomes a half-open range scan `[al, al⁺)` — `al⁺` is the prefix with its last byte incremented (never a carry, since no UTF-8 byte is `0xFF`). The predicate stays a residual `Filter`: the byte range is exact for strings but can sweep in cross-type values whose sortable bytes share the prefix, which the recheck drops. `LIKE 'al%'` lowers to `REGEXMATCH(c.name, '^al.*$')` and reaches the same prefix range by extracting the anchored literal run (`^al…` → `"al"`); its wildcard tail past the prefix is applied by the recheck. The 3-arg `ignoreCase` `STARTSWITH`, a leading-wildcard `LIKE '%al'`, and a case-insensitive `(?i)` regex have no usable prefix and stay a `Scan`.

`STRINGEQUALS(c.name, 'x')` (2-arg) is plain string equality, so it plans as a tight `Eq` `IndexScan` — identical to `c.name = 'x'`, and *consumed* (no recheck) since a string `Eq` seek is exact.

---

### 22. Primary-Key List — `_id IN (…)`

**Query:** `SELECT * FROM c WHERE c._id IN ('a', 'b', 'a') AND c.score > 50`

```
Filter(score > 50)
  └── KeyLookup
        └── Values("a", "b")
```

A list of primary keys is looked up directly, with repeats removed, and is *consumed*: each lookup is exact. It is chosen ahead of any index. A list that holds a number (or `null`) stays a `Filter` over a `Scan`, because `=` matches numbers across types and a stored key doesn't; see [Primary-key lookups](./querying.md#primary-key-lookups).

---

## Full Pipeline Example

**Query:** `SELECT c._id, c.name, c.score FROM c WHERE c.status = 'active' AND c.score > 50 ORDER BY c.score DESC OFFSET 10 LIMIT 5`

```
Limit(skip: 10, take: 5)
  └── Project({_id, name, score})
        └── Sort(score DESC)
              └── Filter(score > 50)
                    └── KeyLookup
                          └── IndexScan(status = "active")
```

Execution flow (data flows bottom-to-top):

1. **IndexScan** — iterates the `status = "active"` index, yields document IDs (the equality is consumed — no `status` recheck)
2. **KeyLookup** — point-reads each document's raw BSON bytes with `txn.get`
3. **Filter** — evaluates `score > 50` by reading just the `score` field from raw bytes; rejected documents are skipped with zero deserialization cost
4. **Sort** — collects survivors, reads `score` from raw bytes, sorts in memory
5. **Project** — copies `name` and `score` (plus `_id`) into a `RawDocumentBuf` via `append()`
6. **Limit** — skips 10, takes 5

`Project` sits below `Limit`, so the planner projects the sorted rows and then limits. Documents that fail the filter at step 3 never reach steps 4–6.

## Limit Placement

`Limit` is a lazy `skip()` + `take()` over the row stream. It sits at the top of the pipeline (above `Project`), except that a kNN `ORDER BY VECTORDISTANCE … LIMIT k` over a vector index folds the limit into `VectorTopK`; whether work is saved depends on whether a `Sort` is present.

### Scenario A: Limit with Sort

**Query:** `SELECT * FROM c WHERE c.status = 'active' ORDER BY c.score DESC LIMIT 200`

```
Limit(take: 200)
  └── Project(c)
        └── Sort(score DESC)
              └── KeyLookup
                    └── IndexScan(status = "active")
```

Limit can't take before Sort orders the rows, so all matching documents enter Sort and Limit takes 200 from the sorted result. Cost: O(n log n) on the full matched set. (`Project(c)` is the identity projection for `find`.)

### Scenario B: Limit without Sort

**Query:** `SELECT * FROM c WHERE c.status = 'active' LIMIT 200`

```
Limit(take: 200)
  └── Project(c)
        └── KeyLookup
              └── IndexScan(status = "active")
```

No Sort: the stream stops after 200 documents pass through. Remaining index entries and raw bytes are never touched — much cheaper than Scenario A.

### Scenario C: Limit without Sort, with Filter

**Query:** `SELECT * FROM c WHERE c.score > 50 LIMIT 200`

```
Limit(take: 200)
  └── Project(c)
        └── Filter(score > 50)
              └── Scan
```

Documents stream through Filter one at a time; Limit stops after 200 pass. Failures don't count toward the limit — the scan continues until 200 qualify (or the collection is exhausted).

