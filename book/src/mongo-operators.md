# Mongo Query & Update Operators

Slate's Mongo-style surface (`find`, `update_*`, `delete_*`) accepts BSON filter
and update documents and **translates them to the same expression IR the SQL
front-end produces** — so a `find` filter is planned, indexed, and executed
exactly like the equivalent `WHERE`. This chapter is the operator reference; for
the query model and plan shapes, see [Querying](./querying.md), and for the scalar
functions some operators desugar to, see the [Function Reference](./functions.md).

The `update_one`/`update_many`/`delete_one`/`delete_many` names used below are
the binding (wasm, Swift/uniffi) methods. In Rust the same calls are
`find(filter).update(u)` and `find(filter).delete()`, with `.one()` for the
single-document form.

Field names are **dot-notation paths** (`"address.city"`); an explicit array path
uses `.[]` (`"tags.[]"`), described under [Array fields](#array-fields).

Unlike MongoDB, a plain dotted path does not look inside arrays: `"items.sku"`
on an array of sub-documents, or a positional `"tags.0"`, resolves to nothing. So
equality, range, regex and `$exists` don't match it, and `$ne`/`$nin` match every
document. Use the explicit `.[]` form (`"items.[].sku"`) for array membership;
positional paths aren't supported ([#92](https://github.com/definitelycarter/slate/issues/92)).

## Query operators (filters)

The filter examples below are **live** — each `slate-find` cell runs against the
playground's `products` and `families` collections (the first line names the
collection). Edit and run them; see the [Playground](./playground.md) for the
dataset shapes. The playground runs an older build of the engine ([#90](https://github.com/definitelycarter/slate/issues/90)), so a
cell's result can differ from what this page describes.

### Implicit equality — `{ field: value }`

A bare field/value pair matches a scalar field equal to `value` **or** an array
field that contains it — so the same filter works whether the field holds a scalar
or an array:

```slate-find
products
{ "category": "Electronics" }
```
That's `c.category = "Electronics" OR ARRAY_CONTAINS(c.category, "Electronics")`. A
filter on the string-array field `tags` uses the very same form:

```slate-find
products
{ "tags": "office" }
```
As a special case, `{ "field": null }` also matches documents where the field is
**absent** (missing *or* explicitly null), matching Mongo.

The value must be a scalar. A document or array value (an exact sub-document or
array match in MongoDB) is a translation error, as is `{}`. A BSON regex value is
a **pattern match**, as in MongoDB: `{ "name": /^prem/i }` means exactly
`{ "name": { "$regex": "^prem", "$options": "i" } }` (see [`$regex`](#regex--options)).
To match a stored regex value itself, use `$eq`.

**On an indexed field.** A scalar index on `field` has no entry for a document
whose `field` is an array, so the index alone can only answer the scalar half.
The planner uses it on its own only while no document's `field` is an array (the
engine tracks this per index); otherwise it unions in a `field.[]` element index
if there is one, and falls back to a filtered scan if not. The results are the
same either way — only the plan differs. A compound index never serves this equality yet, even one led by `field` ([#73](https://github.com/definitelycarter/slate/issues/73)). The same applies to `$eq`, each `$in`
value, and the filters of `update_many`/`delete_many`. For a field that is often
an array, index both `field` and `field.[]`.

### `$eq`

Explicit form of implicit equality (same `= OR ARRAY_CONTAINS` semantics):

```slate-find
products
{ "category": { "$eq": "Furniture" } }
```
Unlike the implicit form, `$eq` with a regex value compares by value: it
matches a document whose stored field is that same regex (same pattern and
options), or an array containing it.

### Comparison — `$gt`, `$gte`, `$lt`, `$lte`

```slate-find
products
{ "price": { "$gt": 25, "$lt": 400 } }
```
Each bound matches, as in MongoDB, when the field's value satisfies it **or any
element of an array value does**: `{ "scores": { "$gt": 10 } }` matches
`{ "scores": [5, 50] }`. It is the range counterpart of equality's
`= OR ARRAY_CONTAINS`: `c.scores > 10 OR ARRAY_ANY_GT(c.scores, 10)` (see
[`ARRAY_ANY_GT`](./functions.md#array_any_gtarr-value--array_any_gte--array_any_lt--array_any_lte)).

Multiple operators in one sub-document AND together, each tested on its own:
`{ "price": { "$gt": 25, "$lt": 400 } }` is `price > 25 AND price < 400` for a
scalar, but an array matches when *some* element is above 25 and *some*
(possibly different) element is below 400 — MongoDB's rule. Requiring one
element to satisfy both is `$elemMatch`, which isn't supported yet.

Comparisons are **type-bracketed** like SQL — a number bound only matches
numbers, a string bound only strings — and elements compare the same way, so
`["x", 30]` matches `$gt: 10` through its `30`. An element that is itself an
array or document never matches. Two differences from MongoDB remain, both
following `WHERE`: `NaN` compares with nothing (MongoDB's `$gte: NaN` and
`$lte: NaN` match `NaN`), and a `null` bound never matches a missing field
(MongoDB's `$gte: null`/`$lte: null` do).

**On an indexed field.** As with equality, a scalar index has no entry for an
array-valued document, so the planner uses the plain range scan only while no
document's field is an array; then the bounds combine into one scan, as for SQL.
Otherwise each bound unions the scalar range scan with the same range over a
`field.[]` element index if there is one, and filters a scan if not. Only a
single-field index can be confirmed array-free, so a field covered only by a
compound index no longer serves a `find` range from it (the compound index
holds no element entries either). SQL ranges are unaffected: SQL `<` never
matches an array.

Numbers compare as `f64`, for equality too, so integers beyond 2^53 can match their
neighbours ([#55](https://github.com/definitelycarter/slate/issues/55) decides whether to keep this). The same filters select what an update or delete changes: see
[Large integers](./querying.md#large-integers).

### `$in`, `$nin`

```slate-find
products
{ "category": { "$in": ["Electronics", "Stationery"] } }
```
`$in` matches when the field equals **any** listed value, with the same
`= OR ARRAY_CONTAINS` semantics as `$eq` for each one — so an array field matches
when any of its elements is in the list, and a `null` in the list also matches a
missing field. It's an `OR` of those equalities, the same shape SQL
`c.category IN (…)` desugars to, so on an indexed field the planner unions one
index lookup per value (an `IndexMerge`) instead of scanning — subject to the
same array-valued-field rule as implicit equality above. An empty list
matches nothing. The list can be any length; without an index, each document
is compared with every value in it. A list of `_id`s needs no index: it is looked up
by key, unless it holds a number (see
[Primary-key lookups](./querying.md#primary-key-lookups)).

`$nin` is the exact complement: it matches every document `$in` doesn't —
including documents where the field is **missing**, and excluding an array field
that contains any listed value. An empty `$nin` list matches everything. A `$nin`
(like `$ne`) can't be served from an index, so it filters a scan.

Each list entry must be a scalar; a document, array or regex inside the list is a
translation error. `$in` works on an explicit `.[]` path (one `MultikeyEq` per
value); `$nin` doesn't.

### `$ne`

```slate-find
products
{ "category": { "$ne": "Furniture" } }
```
The complement of `$eq`: it also matches documents where the field is **missing**,
and an array field matches only if **no** element equals the value. So
`{ "field": { "$ne": null } }` means "present and not null". This is where `$ne`
differs from SQL `!=`, which never matches a missing field; over a field every
document has as a scalar, the two agree. (Not available on explicit `.[]` array
paths.)

### `$exists`

```slate-find
families
{ "isRegistered": { "$exists": true } }
```
→ `IS_DEFINED(c.isRegistered)`. The negated form
`{ "field": { "$exists": false } }` is `NOT IS_DEFINED(c.field)`. The value must be
a boolean. (Not available on explicit `.[]` array paths.)

### `$regex` / `$options`

```slate-find
products
{ "name": { "$regex": "^Premium", "$options": "i" } }
```
→ `REGEXMATCH(c.name, "(?i)^Premium") OR ARRAY_ANY_REGEXMATCH(c.name, "(?i)^Premium")`.
Like equality, a pattern matches a string field **or an array field with a
matching string element** (MongoDB's rule); other types never match. The options
string (`i`, `m`, `s`, `x`) is folded into an inline regex flag group. `$regex`
also takes a BSON regex value (`{ "$regex": /^prem/i }`), whose options then
stand in for `$options`; giving options both ways is an error. A bare regex value
(`{ "name": /^Premium/i }`) is the same filter. `$regex` is exclusive — it cannot
be combined with other operators in the same sub-document. A pattern (or option)
the regex engine can't compile is an error, not a filter that matches nothing.

**On an indexed field.** An anchored pattern with a literal prefix (`^Prem…`,
no `i` flag) is index-shaped: it scans the prefix range of a scalar index and
rechecks the pattern. As with equality, the scalar index has no entry for an
array-valued document, so the prefix scan is used alone only while no
document's field is an array; otherwise it is unioned with the same prefix scan
of a `field.[]` element index if there is one, and the filter scans if not.

A regex inside `$in`/`$nin` is still a translation error (MongoDB matches each as
a pattern; Slate doesn't translate that yet).

### Logical — `$and`, `$or`

Each takes a non-empty array of sub-filters (an empty array is an error, as in
MongoDB). An empty sub-filter `{}` matches everything: it adds nothing to an
`$and`, and makes an `$or` match every document.

```slate-find
products
{ "$or": [ { "category": "Furniture" }, { "price": { "$lt": 30 } } ] }
```
Multiple fields at the top level are an **implicit AND**:

```slate-find
products
{ "category": "Electronics", "inStock": true }
```
→ `category = "Electronics" AND inStock = true`. When both branches of an `$or` are
indexed equalities the planner builds an `IndexMerge`; see [Querying](./querying.md).

### Array fields

An explicit multikey path (`"tags.[]"`, `"items.[].sku"`) tests **array
membership** and compiles to a form the planner can match against a `.[]` index:

```slate-find
products
{ "tags.[]": "office" }
```
matches any document whose `tags` array contains `"office"`. A range operator or
a regex (bare or `$regex`) on a path that ends in `.[]` (`"scores.[]"`) tests the
array's elements only — never a scalar — and seeks the `scores.[]` index:
`{ "scores.[]": { "$gt": 10 } }` is `ARRAY_ANY_GT(c.scores, 10)`. A `.[]`
anywhere else in the path (`"items.[].price"`) is a translation error for these
operators; only equality resolves such paths. On an explicit `.[]` path,
`$exists`, `$ne` and `$nin` are not supported.

### Unsupported operators

Only the operators above are implemented. Others — including `$not`, `$nor`,
`$elemMatch`, `$all`, `$type`, `$size`, `$mod` — currently return a translation
error. Some MongoDB filter shapes are accepted but behave differently instead:
dotted paths into arrays, and `NaN` and `null` range bounds (see above).

## Update operators

`update_one` / `update_many` take an update document. Each operator reduces to
"write an expression to a path"; a **bare (non-`$`) field is an implicit `$set`**.
The primary-key field cannot be mutated (the planner rejects it). Unknown `$`
operators error. An operator that meets a stored value of the wrong type returns
`DbError::TypeMismatch` and leaves the document unchanged; see
[Type mismatches](#type-mismatches). An `$inc` whose sum overflows an Int64
returns `DbError::NumericOverflow`, also leaving the document unchanged.

### `$set`

```json
{ "$set": { "status": "archived", "meta.reviewed": true } }
```
Writes each value to its (dot-notation) path, creating missing intermediate
documents as needed. A path through a field that exists but isn't a document —
`"a.b"` where `a` is a string, number, bool or null — is a type mismatch, so the
value in `a` is never overwritten. So is a path into an array (`"tags.0"`,
`"tags.x"`): array-element paths aren't supported yet ([#53](https://github.com/definitelycarter/slate/issues/53)).

### `$unset`

```json
{ "$unset": { "tempFlag": "" } }
```
Removes the field (assigns `undefined`). Removing a missing field, or a path
through a scalar (`"a.b"` where `a` is a string), changes nothing, as in MongoDB.
A path into an array (`"tags.0"`) is a type mismatch for now: MongoDB sets that
element to null, which Slate can't do yet ([#53](https://github.com/definitelycarter/slate/issues/53)).

### `$inc`

```json
{ "$inc": { "views": 1, "score": -2 } }
```
Type-preserving numeric increment — desugars to [`INC(c.field, delta)`](./functions.md#inccurrent-delta).
Unlike SQL `+` (which returns `Int64` for any two integers, so an `Int32` field
would become `Int64`), `$inc` keeps integer results integral (an `Int32` stays
`Int32` unless the amount is an `Int64` or the sum overflows; see
[`INC`](./functions.md#inccurrent-delta)), and
a missing field starts from zero. The amount must be an int, long or double (a
Decimal128 amount is rejected, [#79](https://github.com/definitelycarter/slate/issues/79)), and the stored value must be a number: `$inc` on a string, bool, null or any other non-number is a type
mismatch. A sum that doesn't fit an Int64 fails the update with
`DbError::NumericOverflow { operator, path, found }` and leaves the document
unchanged, as in MongoDB: there is no wrapping, and no silent switch to a double
([#62](https://github.com/definitelycarter/slate/issues/62)). An `Int32` sum that
overflows becomes an `Int64` instead (`2147483647` + `1` → `2147483648`), and an
amount or stored value that is a double makes the result a double, which can't
overflow.

### `$push` / `$lpush`

```json
{ "$push":  { "tags": "new" } }
{ "$lpush": { "queue": "first" } }
```
Append (`$push` → [`RPUSH`](./functions.md#rpusharr-value)) or prepend (`$lpush` →
[`LPUSH`](./functions.md#lpusharr-value)) a value to an array; a missing array
becomes a single-element array. A stored value that isn't an array (including
null) is a type mismatch.

### `$pop`

```json
{ "$pop": { "history": 1 } }
{ "$pop": { "queue": -1 } }
```
Removes one element of the array: `1` removes the last, desugaring to
[`POP(c.field)`](./functions.md#poparr), and `-1` removes the first, desugaring to
[`LPOP(c.field)`](./functions.md#lpoparr). Any other value is rejected. An empty
array stays empty. Popping a missing field (or a path through one) changes nothing;
a stored value that isn't an array (including null), or a dotted path through a
scalar or null (`"a.b"` where `a` is a string), is a type mismatch.

### `$rename`

```json
{ "$rename": { "fullName": "name" } }
```
Renames a field by setting the new path from the old value, then unsetting the old
field. If the old field is missing, nothing changes: an existing field at the new
path is kept. Renaming from a path through a scalar or null (`"a.b"` where `a` is
a string) is a type mismatch, and the target is kept. As in MongoDB, the source and
target must differ and must not be on the same path: renaming a field onto a path
inside it (`"d"` → `"d.f"`), or the reverse (`"d.f"` → `"d"`), is rejected as a
malformed update. Paths compare by whole segments, so `"a"` → `"ab"` is fine.

### Conflicting paths

As in MongoDB, an update may write each path once: two operators on the same
field (`{ "$set": { "v": 10 }, "$inc": { "v": 1 } }`), or on a field and a path
inside it (`{ "$set": { "d": 5 }, "$inc": { "d.e": 1 } }`), are rejected as a
malformed update naming both paths — "updating the path 'd.e' would create a
conflict at 'd'". `$rename` writes both its source and its target, so each
counts. Paths compare by whole segments: `a.b` and `a.c`, or `a` and `ab`, don't
conflict.

### Type mismatches

Where MongoDB refuses an update because of the type of a stored value, so does
Slate, with `DbError::TypeMismatch { operator, path, field, found }`: the
operator (`"$inc"`), the update's target path, the field holding the wrong type
(the path itself, or the part of it that isn't a document), and the type found,
by its MongoDB `$type` name (`"string"`, `"null"`, `"array"`, …). MongoDB reports
these as `TypeMismatch`, `BadValue` or `PathNotViable`; Slate has one variant.

| Update | Stored value | Result |
|---|---|---|
| `$inc` | not a number | type mismatch |
| `$inc` | an int or long, and the sum doesn't fit an Int64 | numeric overflow (`DbError::NumericOverflow`) |
| `$push` / `$lpush` / `$pop` | not an array (null included) | type mismatch |
| any operator but `$unset`, on `"a.b"` | `a` a scalar or null | type mismatch |
| any operator, on `"tags.0"` or `"tags.x"` | `tags` an array | type mismatch (until array-element paths land, [#53](https://github.com/definitelycarter/slate/issues/53)) |
| `$unset` on `"a.b"` | `a` a scalar | no change (`$pop` and `$rename` from `"a.b"` are type mismatches, as above) |
| `$inc` / `$push` / `$lpush` / `$set` | missing | creates the field (and parents) |
| `$pop` / `$unset` | missing | no change |
| `$rename` from a missing field (or a path through one) | — | no change; the target is kept |

**One document is all or nothing.** The error (a type mismatch or a numeric
overflow) is raised while the new document
is built, before it is written, so a document with one failing operator keeps
every field as it was — including the ones the other operators would have set.

**`update_many` stops at the first failing document.** Documents it updated
before that one keep their changes in the open transaction, and the documents
after it are not attempted — as in MongoDB. That holds for the Rust builder's
`.iter()` and `.iter_raw()` too: a write stream ends at its first error. Roll the transaction back to undo
the earlier ones, or commit to keep them. Whether a failed write should undo its
own earlier documents is an open decision ([#54](https://github.com/definitelycarter/slate/issues/54)).

**Known difference:** `$inc` on a stored Decimal128 value is rejected as a type
mismatch; MongoDB supports it (`1.5` → `2.5`). Slate's `INC` handles int, long
and double only ([#79](https://github.com/definitelycarter/slate/issues/79)).

The SQL functions behind these operators (`INC`, `RPUSH`, `LPUSH`, `POP`, `LPOP`) still
return `undefined` for an argument of the wrong type, like every other function,
and `INC` returns `undefined` for an Int64 overflow, like integer `+`; only the
update path turns these into errors.
