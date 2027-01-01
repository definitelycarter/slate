# Querying

## Overview

Queries are executed as a two-tier plan tree. `slate-planner` analyzes filter conditions and available indexes to build an execution plan (a tree of `Node`s); `slate-executor` runs it lazily — records that fail a filter are never fully deserialized (see [Architecture](architecture.md)).

```
Value tier:      Limit (skip/take on the result stream)
                   ↑
                 Project (SELECT VALUE — identity for find; builds RawDocumentBuf)
                   ↑
                 Sort (lazy field access on raw bytes)
                   ↑
                 Filter (residual WHERE — lazy field access on raw bytes)
                   ↑
                 [Bind / Unwind]  (joins and subqueries; a plain find binds one alias inline)
                   ↑
                 KeyLookup (fetch raw BSON bytes for an ID stream)
                   ↑
ID tier:         Scan / IndexScan / IndexMerge  (Scan yields documents; index nodes yield IDs)
```

Mutation plans carry the collection's hooks:

```
Plan::Trigger { action: "inserted" }        ← after-trigger (sees NEW doc)
  └── Plan::Insert { collection, hooks }    ← validates the final doc, fires before-triggers, writes
        └── Node::Values([...docs])
```

See [Triggers & Validators](scripting.md) for the order and what each hook sees.

**ID tier** — `Scan` streams documents; `IndexScan`/`IndexMerge` produce record IDs without touching document bytes, and `KeyLookup` fetches the documents for an ID stream.
**Value tier** — everything above `KeyLookup` operates on `Option<RawBson>` values, constructing `&RawDocument` views to access individual fields lazily (via the `slate-rawbson` scanner) with no full deserialization. `Project` builds `RawDocumentBuf` output using `append()` for selective field copying — no `bson::Document` materialization in the pipeline. A `find` terminal `.iter::<T>(&txn)` deserializes each document into `T`, or `.iter_raw(&txn)` yields `RawDocumentBuf` directly with no deserialization. A distinct query streams one value per row, like any other query.

## Query Model (find)

A `find` is a BSON filter document plus optional builder stages:

```rust
db.collection("people")
    .find(doc! { /* filter */ })
    .sort("age", SortDirection::Desc)  // ORDER BY
    .offset(10)                        // OFFSET
    .limit(5)                          // LIMIT
    .project(["name".into()])          // projected columns
    .iter::<Person>(&txn)?;            // terminal — run the read
```

The filter is a Mongo-style `$`-operator document — `$and`, `$or`, `$eq`/`$ne`/`$gt`/`$gte`/`$lt`/`$lte`, `$in`/`$nin`, `$regex` (or a bare regex value, which is the same pattern match), `$exists`, and the implicit `{field: value}` equality (which matches a scalar *or* an array containing the value; a pattern likewise matches a string *or* an array with a matching string element, and each range bound a value *or* any element of an array that satisfies it). `slate-query` translates it into the shared AST (`slate_ast::Expression`), which the planner lowers — the *same* AST a SQL query produces, so both surfaces share one planner, executor, and evaluator.

## SQL Queries

`db.collection(name).query(sql)` runs a CosmosDB-style SQL query; a terminal streams the result values:

```
SELECT [DISTINCT] [TOP <n>]
  VALUE <expr>                              -- one value per row
  | *                                       -- the whole document
  | <expr> [AS <key>], ...                  -- a document of projected fields
FROM [<name>] <alias>
[JOIN <alias> IN <array-expr>]*
[WHERE <expr>]
[GROUP BY <expr>, ...]
[HAVING <expr>]
[ORDER BY <expr> [ASC|DESC], ...]
[OFFSET <n>] [LIMIT <n>]
```

The `FROM` clause binds the row alias; the container is the collection the handle names (matching Cosmos, where the container is external to the query text). A name before the alias (`FROM products c`) is accepted for Cosmos compatibility and ignored. SQL is read-only. See [SQL Support](./sql-support.md) for the full grammar.

These run live against the playground's `products` and `families` collections —
edit and run them (see the [Playground](./playground.md) for the data; it runs an
older build of the engine, [#90](https://github.com/definitelycarter/slate/issues/90)):

```slate-sql
SELECT c.name, c.price FROM products c WHERE c.price > 100 ORDER BY c.price DESC
```

```slate-sql
SELECT c.category, COUNT(1) AS n, AVG(c.price) AS avgPrice
FROM products c GROUP BY c.category
```

```slate-sql
SELECT f.lastName, ch.firstName, ch.grade FROM families f JOIN ch IN f.children
```

Supply values for `@name` placeholders with the `.params(params)` stage — `query(sql).params(doc! { ... })` — where `params` serializes to a document keyed by the bare parameter names (no leading `@`) — e.g. `WHERE c.age > @minAge` with `doc! { "minAge": 21 }`. A referenced parameter with no supplied value is a hard error (matching Cosmos), which catches a misspelled or forgotten name; the plain `query` API supplies no parameters, so any `@name` there is rejected too. Parameters are visible everywhere an expression is evaluated (`WHERE`, projections, `ORDER BY`, `JOIN … IN`).

The `WHERE` expression is the full scalar grammar plus three predicate forms: `<expr> IN (a, b, …)`, `<expr> BETWEEN <lo> AND <hi>`, and `<expr> LIKE '<pattern>' [ESCAPE '<c>']` (each negatable with `NOT`). They are pure sugar — `IN` desugars to an OR of equalities and `BETWEEN` to an inclusive `>= lo AND <= hi`, so both reuse the planner's sargable paths unchanged (an `IN` over an indexed field becomes an `IndexMerge(Or)` and a `BETWEEN` a range `IndexScan`; see [Plan Scenarios](#plan-scenarios)). `LIKE` desugars to an anchored `RegexMatch`: the SQL wildcards `%` (any run) and `_` (any single character) and `[…]`/`[^…]` sets become regex constructs, while every other character — including regex metacharacters — is escaped to a literal, so a pattern is never a regex-injection vector. A `LIKE 'pre%'` with a literal anchored prefix is itself sargable: it plans as a `[pre, pre⁺)` prefix-range `IndexScan` over a string index (the same path `STARTSWITH(x, 'pre')` takes), with the full pattern kept as a recheck.

There are three projection forms, all matching Cosmos semantics:

```rust
let people = db.collection("people");

// VALUE — one bare value per row (scalar, document, or array):
//   SELECT VALUE c.name  ->  "ada", "alan", ...
for name in people.query("SELECT VALUE c.name FROM c").iter::<String>(&txn)? { /* ... */ }

// *  — the whole document (each value is a document):
for doc in people.query("SELECT * FROM c").iter::<Document>(&txn)? { /* ... */ }

// tabular — a document of the selected columns:
//   SELECT c.name, c.age  ->  { "name": "ada", "age": 36 }
for doc in people.query("SELECT c.name, c.age FROM c").iter::<Document>(&txn)? { /* ... */ }
```

**Tabular projection keys** follow Cosmos: the last path segment of a member access (`c.address.city` → `"city"`), an explicit `AS <key>`, or a positional `$1`, `$2`, … for an unnamed computed column (`c.age + 1` → `"$1"`). Two columns that resolve to the **same key** are a parse error (use `AS` to disambiguate) — slate rejects the collision rather than silently dropping a value.

Two deliberate differences from a Mongo `find` projection:
- **No auto primary key.** `find(f).project([...])` prepends `_id`; SQL returns *exactly* the selected columns. Ask for the pk explicitly (`SELECT c._id, c.name`) or use `SELECT *`.
- **Member values are not trimmed.** `SELECT c.address` yields `{ "address": <the whole sub-document> }`, whereas `find(f).project(["address.city"])` builds a trimmed, nested `{ address: { city } }`.

**Aggregates and `GROUP BY`.** `COUNT`, `SUM`, `AVG`, `MIN`, and `MAX` in a `SELECT` collapse the matching rows to one result row — `SELECT VALUE COUNT(1) FROM c` → `[3]`, `SELECT MAX(c.age) AS oldest FROM c` → `[{ "oldest": 44 }]`. `COUNT` over an empty set is `0`; `SUM`/`AVG`/`MIN`/`MAX` over no values are undefined. With `GROUP BY <expr>, …` the rows collapse to one per distinct group instead — `SELECT c.kind, COUNT(c.tags) AS n FROM c GROUP BY c.kind` yields a row per `kind`. `SELECT` and `ORDER BY` may reference only the group-key expressions or aggregates (`ORDER BY` sorts the resulting group rows); an ungrouped non-aggregate column is rejected, as in Cosmos.

**Subqueries.** A subquery ranges over an *in-document array* (`FROM x IN <array>`), never another container, so it's a per-row sub-pipeline rather than a second scan. Three forms are supported: a scalar `(SELECT …)` (its single value, or undefined), `EXISTS (…)` (a boolean), and `ARRAY (…)` (the rows collected into an array). They appear in `SELECT` and `WHERE`, may be **correlated** (referencing the outer row, e.g. `(SELECT VALUE COUNT(1) FROM t IN c.tags)`) or uncorrelated (a literal source), and may nest to any depth — e.g. `WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.key = "fabric")`. A multi-value subquery can also be a `JOIN` source — `JOIN t IN (SELECT VALUE s FROM s IN c.tags WHERE …)` unwinds the subquery's rows.

### Query size and nesting

The *length* of a query isn't limited: an `IN`/`$in`/`$nin` list or an `AND`/`OR` chain can hold thousands of values. Without a usable index each document is compared with every value, so index the field when both the list and the collection are large. A list of `_id`s needs no index, with a few exceptions: see [Primary-key lookups](#primary-key-lookups).

*Nesting* is limited to 64 levels (`slate_ast::MAX_QUERY_DEPTH`), in SQL and in `find` requests alike. A deeper query fails with `DbError::InvalidQuery` rather than overflowing the stack, which would abort the process. These each count as one level unless noted:

- a bracket, function argument, array or object literal around an expression
- each further operator in a chain of `+`, `-`, `*`, `/`, `%`, `NOT` or unary `-`, and two for each `??`
- each segment of a path, in a filter, sort, projection or update (a `find` projection counts each segment twice)
- each `JOIN` of a query, and three for each subquery
- each `$and`/`$or` inside another

`??`, `IN` and `BETWEEN` repeat their left operand internally, so nesting them on that side (`((a ?? b) ?? c) ?? …`) grows the query exponentially. That fails with `DbError::InvalidQuery` too, before it can exhaust memory.

### Document depth

A document or value may nest at most 100 levels (`slate_db::MAX_DATA_DEPTH`), the same as MongoDB. Each document, array and JavaScript scope is one level, the outermost included, so `{ a: [1] }` is two. As with queries, anything deeper is a normal error instead of a stack overflow that aborts the process:

- **Documents** to insert, upsert, merge, replace with or import, those a trigger writes, and the result of an update fail with `DbError::InvalidDocument`. Validators and triggers never see a new document that is too deep.
- **Update values and SQL parameters** fail with `DbError::InvalidQuery`. So do a filter that is too deep and a UDF's result.

A store written before this limit existed may hold deeper documents. They stay readable with `iter_raw`, and can be deleted, replaced, or brought back under the limit by `$unset` on a top-level field. Whatever has to decode, compare or group by the deep value returns an error: typed reads (`iter::<T>`), `DISTINCT`, `GROUP BY`, `ORDER BY`, comparisons, functions, and updates that use a dotted path. An update that would leave the document too deep is refused as well.

Two limits remain outside Slate's control, both in the `bson` crate:

- **Debug builds use far more stack.** Reading a document as `bson::Document` takes about 26 KB of stack per level unoptimized (2.5 KB optimized), so on a 2 MB thread a debug build can still overflow at roughly 75 levels. Use `iter_raw`, a larger stack, or an optimized build for documents that deep.
- **Dropping** an owned `bson::Document` nested thousands of levels can itself overflow. Pass untrusted input as raw BSON (`RawDocumentBuf`), which never recurses.

### Numbers and comparison

slate compares and orders all numbers — `Int32`, `Int64`, `Double`, and `Decimal128` (`$numberDecimal`) — as `f64`, matching Cosmos's single JSON number model. Arithmetic is not all `f64`: integer arithmetic stays an integer (`Int64`), and arithmetic involving a double or decimal yields a double. A stored decimal is therefore fully queryable: `SELECT c.price`, `WHERE c.price > 100`, `ORDER BY c.price`, and aggregates all work. One gap: an index on a field holding a `Decimal128` currently misses those documents, so an indexed query doesn't return them ([#65](https://github.com/definitelycarter/slate/issues/65)). The contract:

- **The stored value is preserved.** A projected decimal comes back as the original `Decimal128`, and `find` round-trips it byte-for-byte — only *computed* results are ever `f64`.
- **`SUM`/`AVG` return a double; `MIN`/`MAX` return the original `Decimal128`.**
- **Comparison and sort use the `f64` value** — exact for realistic magnitudes, diverging only beyond ~15–17 significant digits.

#### Large integers

An `f64` holds every integer up to 2^53 (9,007,199,254,740,992) exactly. Beyond that, neighbouring integers round to the same `f64`, and slate treats them as equal:

```rust
// Two documents: n = 9007199254740992 (2^53) and n = 9007199254740993 (2^53 + 1).
accounts.find(doc! { "n": 9007199254740993_i64 });                             // matches both
accounts.find(doc! { "n": 9007199254740993_i64 }).delete().execute(&txn)?;     // deletes both
```

**This applies to updates and deletes as well as reads**, in `find` and SQL alike, with or without an index. It is deliberate: an index has to return the same rows as a full scan, so it uses the same `f64` comparison. The numeric comparison model is under review in [#55](https://github.com/definitelycarter/slate/issues/55).

- **Store large IDs as strings** (snowflake IDs, 64-bit hashes, external keys). Strings compare exactly.
- The stored integer is never rounded; only comparisons are. The one exception is a [covered scan](#covered-scans), which answers from the index and returns the rounded value.
- **`_id` is exact only for a plain equality** (`{ "_id": v }`, `c._id = v` with a literal of zero or more), which looks up the stored key directly and finds only ids of exactly that value. Ranges, lists, `$or`, and other filters on `_id` compare as `f64` like any other field, so a large integer `_id` is still best stored as a string.
- Exact means the value, not the type. `{ "_id": 5_i64 }`, `{ "_id": 5.0 }` and `WHERE c._id = 5` all find a document stored with `_id: 5_i32`, as they would on any other field. Writes use the same rule, so they count as one `_id`: see [Equal numeric ids](#equal-numeric-ids).
- A [unique index](#unique-indexes) compares the same way, so it rejects the second of two such neighbours as a duplicate.

#### Equal numeric ids

`5_i32`, `5_i64` and `5.0` are one `_id`, and so are `0.0` and `-0.0`. Equal means exactly the same value, so neighbouring integers past 2^53 are still different ids. When a document with an equal `_id` of another number type exists:

- **An insert** fails with `DuplicateKey`. The message names both ids and their types.
- **An upsert or merge** updates that document, and its `_id` keeps the type it was stored with. So does a trigger's `put` or `merge`.
- **An import** treats it as a collision: see [Logical Export / Import](./architecture-database.md#logical-export--import).

An expired document doesn't count. An insert over one removes it.

**Existing duplicates.** Versions before this rule accepted `5_i32` and `5_i64` as two documents. A store that holds such a pair keeps both: nothing is cleaned up or reported. An equality matches both, in updates and deletes too. An upsert or merge updates the one whose type is as given. The store can be exported, but importing the dump fails with the default `OnCollision::Error` until the duplicates are gone.

To remove one, delete a single document by its `_id`, in the type it is stored with. A write limited to one document prefers the type as given:

```rust
// Stored: _id 5_i32 and _id 5_i64. Removes the Int64 one.
accounts.find(doc! { "_id": 5_i64 }).delete().one().execute(&txn)?;
```

Without `.one()` this deletes both. If no document has that exact type, `.one()` deletes one of the others, so check which types are stored first.

Comparison is **per-domain**: numbers compare to numbers, strings to strings, dates to dates; values from different domains are not order-comparable: across domains `=` is false and `!=` is true, while `<`, `>`, `<=` and `>=` are undefined, so a `WHERE` with an ordering comparison across domains matches nothing (even under `NOT`). One gotcha follows from that: a stored `$date` is a real BSON `DateTime`, so `WHERE c.when > "2024-01-01"` compares a date against a *string* and returns no rows — compare dates to dates. (Cosmos stores dates as ISO strings, which is why the string form appears to work there.)

**Arrays and objects compare by value with `=` and `!=`**, as in Cosmos. Two arrays are equal when they hold equal elements in the same order; two objects are equal when they have the same fields with equal values, in any order. Numbers inside them compare by value too: `c.v = [1]` matches `[1.0]`, and `{a: 1, b: 2}` equals `{b: 2, a: 1}`. Other BSON values, such as an `ObjectId`, are equal when they are the same value. `<`, `>`, `<=` and `>=` on arrays and objects are undefined. `GROUP BY` and `DISTINCT` use the same equality, so each distinct array, object or `ObjectId` forms its own group (or `DISTINCT` value), and `[1]` and `[1.0]` are one.

**Binary, Timestamp, regex and the other MongoDB-only types** (JavaScript code, Symbol, MinKey, MaxKey, Undefined, DBPointer) are read like any other field: `IS_DEFINED` is true, a projection returns the stored value, and `find`'s `$exists: true` matches. `=` (and a `find` equality) matches the same BSON value, and `GROUP BY` and `DISTINCT` treat two of them as one value when they are the same BSON value; `<`, `>`, `<=` and `>=` are undefined. Their place in a sort depends on the API: see [Sort order](#sort-order). Indexes don't key these types, so an equality on one runs as a filtered scan ([#116](https://github.com/definitelycarter/slate/issues/116)).

#### Sort order

Each API sorts the way the database it models does ([#71](https://github.com/definitelycarter/slate/issues/71)). `find().sort()` and a sorted `distinct` follow MongoDB; SQL `ORDER BY` follows Cosmos DB. They agree on a field that holds only numbers and strings (or misses them), and differ once it holds other types. Ascending, lowest first:

| | Order of types |
|---|---|
| `find().sort()`, `distinct` | MinKey, empty array, null and missing (tied), numbers, strings (and Symbols), documents, arrays, Binary, `ObjectId`, booleans, dates, Timestamps, regexes, DBPointers, JavaScript code, MaxKey |
| `ORDER BY` | missing, null, booleans, numbers, strings, dates, arrays, documents, `ObjectId`, every other type (tied, so they keep their input order) |

Numbers of every type compare as `f64`, and `NaN` sorts below the rest. `ObjectId`s sort by value in both.

**Arrays** differ most:

- In `find`, an array sorts by one of its elements: the smallest ascending, the largest descending. So `[7, "a"]` sorts as `7` ascending and as `"a"` descending, and `[1, 3]` and `[1, 5]` tie ascending. An empty array sorts below null. Only the outer array is unpacked: `[[1]]` sorts as the array `[1]`, after documents.
- In `ORDER BY`, an array sorts whole, element by element: `[1]`, `[1, 2]`, `[2]`, `[3, 0]`.

**Documents** compare field by field. In `find` that is in stored order, by the type of the two values, then the field name, then the value. In `ORDER BY` key order doesn't matter: fields compare in name order, by name and then value. (The Cosmos emulator returns differing arrays, and differing objects, in no order we could identify, so the order within those two types is slate's own.)

> **Changed behaviour.** `find().sort()` used to share the `ORDER BY` order, so a sort on a field with mixed types returns documents in a different order than before. Booleans, for example, now sort after numbers and strings instead of before them. Arrays, documents and `ObjectId`s used to stay in input order in both APIs. A field that holds only numbers and strings sorts as it did.

`MIN` and `MAX` don't use these rules: they rank types as `ORDER BY` does, but `ObjectId`s tie with each other and with the rarer types.

#### NaN

Sorting and filtering treat `NaN` differently, on purpose:

- **Ordering follows MongoDB, in both APIs.** In `ORDER BY` / `.sort(...)`, `GROUP BY` and `MIN`/`MAX`, `NaN` equals `NaN` and sorts below every other number, `-Infinity` included (and above `null`). Ascending, `[5, NaN, 1, -Infinity, null]` sorts as `null, NaN, -Infinity, 1, 5`. All `NaN`s form one `GROUP BY` group; over numbers, `MIN` is `NaN` when one is present and `MAX` ignores `NaN` unless every value is `NaN`. `MIN`/`MAX` still rank other types by type, so `null` (which sorts below every number) wins `MIN`: `MIN` over `null`, `NaN` and `5` is `null`.
- **`DISTINCT` agrees with `GROUP BY`.** All `NaN`s are one distinct value, and so are `1` and `1.0`, and `0.0` and `-0.0` (both in SQL `DISTINCT` and in `find().distinct()`). ([#117](https://github.com/definitelycarter/slate/issues/117))
- **Comparisons in `WHERE` don't match `NaN`.** `NaN` is incomparable there, as in IEEE 754: `c.v = NaN`, `c.v < NaN` and even `c.v = c.v` are false for a `NaN` value, and `c.v != NaN` is true. The same goes for `find` (`{v: NaN}` and `{v: {$in: [NaN]}}` match nothing), which differs from MongoDB, where `{v: NaN}` matches `NaN`.
- **An index doesn't change that.** `NaN` is never an index key, and an index scan bounded by `NaN` (`c.v = NaN`, `c.v < NaN`, `c.v IN (NaN)`, `{v: {$lte: NaN}}` and the rest, on a single-field or compound index) scans nothing, so it returns no rows, as the same query does without an index. ([#69](https://github.com/definitelycarter/slate/issues/69))

### Iterating results

A terminal turns a `find` or `query` builder into a std [`Iterator`], so
`collect`/`count`/`next`/`map` come for free:

| Terminal | Yields | Use for |
|---|---|---|
| `find(f).iter::<T>(&txn)` | `T` per **document** | a typed `find` result |
| `find(f).iter_raw(&txn)` | `RawDocumentBuf` per document | raw `find` access, no deserialization |
| `query(sql).iter::<T>(&txn)` | `T` per **value** | a typed SQL result (`SELECT VALUE`, `*`, or tabular) |
| `query(sql).iter_raw(&txn)` | `RawBson` per value | raw SQL access, no deserialization |

`find` terminals are document-oriented (they error on a non-document row); `query`
terminals are value-oriented (SQL can `SELECT VALUE` any scalar). Count with the
iterator's own `.count()`; take the first row with `.next().transpose()?`.

## User-Defined Functions (UDFs)

A UDF is a native Rust scalar function callable from SQL as `udf.name(args...)`:

```sql
SELECT VALUE udf.tax(c.price) FROM c
WHERE udf.is_valid(c)
```

UDFs use a two-level **dynamic-linking** model, so a function is written once and
reused while *which* collections may call it stays explicit:

- **The bag (code)** — a database-scoped map from a name to a Rust function,
  mutated with no transaction. Register before open with
  `DatabaseBuilder::with_udf(name, f)`, or at runtime with
  `collection.functions().register(name, f)`. A bare closure works: a UDF is
  `Fn(&[Value]) -> Result<Value, UdfError>`, pure over its arguments.
- **The binding (intent)** — a per-collection, durable mapping from the
  query-facing name to a bag function, written transactionally. `udf.tax`
  resolves **only** on a collection that binds it.

```rust
// 1. register the code once (database-scoped, no transaction)
db.collection("orders").functions().register("compute_tax", |args: &[Value]| {
    let price = args.first().and_then(Value::as_bson);   // pure over its args
    Ok(Value::defined(/* compute from price */ 0.0_f64))
});

// 2. bind it on the collection (durable, transactional)
let txn = db.begin(false)?;
db.collection("orders")
    .functions()
    .create("tax", UdfFunction::from_name("compute_tax"))
    .execute(&txn)?;
txn.commit()?;

// 3. call it
let txn = db.begin(true)?;
db.collection("orders")
    .query("SELECT VALUE udf.tax(c.price) FROM c")
    .iter::<f64>(&txn)?;
```

**Resolution & errors.** The binding resolves at **plan build** — a `udf.name`
with no binding is a plan error before any row runs, and `EXPLAIN` catches it.
The bag resolves at **execution** — a binding whose target was never registered
fails the query when it first evaluates the call (so a query that reads no rows,
or never reaches the call because of short-circuiting, succeeds). A UDF is assumed **pure** (the engine may call it
any number of times) and runs behind a `catch_unwind` boundary, so a panicking
UDF fails the query, not the process.

**Introspection.** `collection.functions().list(&txn)` returns the bindings as
`(query_name, native_name)` pairs; `db.dangling_bindings()` lists bindings whose
target isn't registered — to check at startup rather than at query time.

> **Where UDFs run.** Everywhere a query evaluates an expression: `SELECT`,
> `WHERE`, `ORDER BY` keys, `GROUP BY` keys, aggregate arguments (`SUM(udf.f(c.x))`)
> and the `JOIN … IN` / `FROM x IN` source. Each node compiles its expressions
> once per execution, so the binding and the bag are resolved once, not per row
> (inside a correlated subquery the subplan runs, and compiles, once per outer
> row), and the errors above are the same in every position.
>
> **Watch filters are the exception.** A watch's filter is compiled without the
> collection's bindings, so a `udf.*` call in it could never resolve. `.watch()`
> and `.stream()` therefore reject a filter that calls `udf.*` anywhere (including
> inside a function argument or a subquery) with `DbError::InvalidQuery`
> ("udf.NAME is not supported in a watch filter"), rather than registering a
> watch that would silently never fire. For the same reason they reject an
> unknown function name ("unknown function: NAME"), the check a query gets at
> plan time ([#21](https://github.com/definitelycarter/slate/issues/21)).

## Index Configuration

Indexes are created per collection via `collection.indexes().create(field, IndexOptions::default())`. For an AND of predicates, the planner picks its source in this order: a primary-key equality or list becomes direct [key lookups](#primary-key-lookups); otherwise it takes the compound index whose leftmost prefix covers the most predicates, then a scan on every single-field index that has a predicate. When it ends up with several index scans and every one is an equality, it intersects them (`IndexIntersect`); otherwise it combines them with `IndexMerge(And)`.

Indexes hold numbers as `f64`, so integers beyond 2^53 can match their neighbours, in updates and deletes too. Store large IDs as strings; see [Large integers](#large-integers).

### Primary-key lookups

`{ "_id": v }` and `c._id = v` read the document directly by its key. So do `{ "_id": { "$in": [...] } }`, `c._id IN (...)` and an `OR` of `_id` equalities, on their own or as one part of an `AND`: the cost depends on the length of the list, not the size of the collection.

- A number is looked up under every type it could be stored as (`Int32`, `Int64` and `Double`), so it takes up to three key reads, or four for zero.
- A list is looked up when every value is a string, `ObjectId`, date, boolean or number. If it has two or more values, these keep it as a filter only, so on its own it scans the collection:
  - an integer or double from 2^53 to 2^63 in size, either sign, because `=` also matches its neighbours (see [Large integers](#large-integers))
  - a `Decimal128` or `NaN`
  - `null`, an array or a document
- A single `Decimal128` or `NaN` scans too. So does a negative number written in SQL (`c._id = -5`), which is parsed as a negation, and a [`@param`](https://github.com/definitelycarter/slate/issues/23).
- In an `AND`, the list is used ahead of any index, and the other conditions filter the documents it finds.
- A repeated id returns its document once. Without a sort, results follow the order of the list, not the key order a scan gives.
- `$nin` / `NOT IN`, and an `OR` that also tests another field, still scan.

### Unique Indexes

A unique index additionally enforces that no two live documents share the same value for a field. Create one with `indexes().create(field, IndexOptions::unique())`; an insert or update that lands on a value already held by another document fails with `UniqueViolation { index, value, existing_id }`.

**Equal means equal to a filter.** Numbers compare as `f64`, as everywhere else: `5`, `5_i64` and `5.0` are one value, and so are `-0.0` and `0`, so a unique field admits only one of them (and two large integers that round to the same `f64` clash; see [Large integers](#large-integers)). Other types stay distinct: the string `"5"` is not the number `5`. A `NaN` equals nothing, so it is never a duplicate.

**Missing counts as null.** A document that lacks the field and one that holds `null` there share one *null slot*, as in MongoDB's default and Cosmos DB, so at most one document may go without the field. To let any number of documents omit it, make the index sparse:

```rust
db.collection("users")
    .indexes().create("email", IndexOptions::unique().sparse()).execute(&txn)?;
```

A **sparse** unique index (MongoDB's `sparse: true`) skips a document that is *missing* the field. An explicit `null` still claims the null slot, so two documents with `email: null` clash even then. `sparse` requires `unique`.

A unique index keeps its regular value-first `i` entry, so it serves index scans, range scans, and covered projections exactly like any other index. It additionally writes a point-lookup `u` entry — keyed by the value alone (`u\0{collection}\0{field}\0{type}{len}{value}`, every number under one type tag, one length-prefixed block per compound component) with the owning `_id` stored in the entry value. Enforcement is a point read on that `u` key before each write, backed by the store's write-write conflict detection for concurrent writers.

**Scalar values only (for now).** Uniqueness is defined for single scalar values: a non-multikey path resolves to at most one value per document, so the value → `_id` mapping is one-to-one and the doc_id-less `u` key is unambiguous. A unique index on a multikey (`[]`) path is rejected — array fields fan out to multiple values per document, which implies cross-element uniqueness semantics we have not yet committed to. Compound unique indexes ship — see [Compound Indexes](#compound-indexes) below; multikey unique indexes are tracked in [#40](https://github.com/definitelycarter/slate/issues/40).

**Arrays, sub-documents and non-scalar types are not constrained.** A document holding an array or a sub-document in the field, or reaching the field through an array (`a.b` where `a` is an array), claims no slot; any number of them may coexist. The same goes for a value of a type unique keys don't cover: Decimal128, Binary, Timestamp, regex, JavaScript code, Symbol, MinKey, MaxKey, Undefined and DBPointer. Such a value is present, so it doesn't share the null slot with a missing field ([#116](https://github.com/definitelycarter/slate/issues/116)).

**Expired documents keep their slot.** A unique value owned by a document that has expired via TTL but not yet been purged still blocks new inserts of that value. This is conservative — a unique index never silently accepts a duplicate — and the slot is reclaimed when the dead document is purged, or replaced by a new document with the same `_id`.

### Compound Indexes

A compound index spans **multiple fields in order** — pass several paths to `indexes().create(paths, …)` (single vs compound is by path count), and `IndexOptions::unique()` to constrain the *combination* of values. There is no SQL `CREATE INDEX`; create them programmatically, or in the `slate-cli` REPL with `.index <a> <b> …` (two or more fields = compound; `.unique-index <a> <b> …` for compound-unique).

```rust
// compound index on (status, created_at)
db.collection("orders")
    .indexes().create(["status", "created_at"], IndexOptions::default()).execute(&txn)?;
```

The planner applies the **leftmost-prefix rule**: an index on `(a, b, c)` serves any query that constrains a leftmost prefix of its fields, with at most a trailing range on the last constrained field. A query that skips the leading field falls back to a `Scan`. A Mongo `find` equality (`{field: v}` or `$eq`) isn't served by a compound index yet ([#73](https://github.com/definitelycarter/slate/issues/73)), so a `find` uses one only through a range on the leading field.

```text
index on (status, created_at):
  WHERE status = 'open' AND created_at >= 100  → CompoundIndexScan (equality + trailing range)
  WHERE status = 'open'                        → CompoundIndexScan (leading prefix only)
  WHERE created_at >= 100                      → Scan (skips the leading field)
```

The engine seeks the leading-equality prefix as a conservative superset (a string leading value can over-read its byte prefix); the executor then rechecks each leading equality and the trailing range exactly, so results match a full scan.

These examples use literals because a predicate on an `@param` doesn't use an index yet; it stays a `Filter` ([#23](https://github.com/definitelycarter/slate/issues/23)).

**Compound-unique** enforces uniqueness of the whole tuple: two documents may share `status` or `created_at` individually, but not the same `(status, created_at)` pair. Backfill on creation fails with `UniqueViolation` if existing data already holds a duplicate combination. A missing component counts as `null`, so `{status: 'open'}` and `{status: 'open', created_at: null}` clash, and so do two documents with only `status: 'open'`. A sparse compound index skips only a document missing *every* component. A document holding an array or a sub-document in any component isn't constrained.

**Every document is indexed.** As in Cosmos DB, a compound index holds an entry for every document, so a query on a leading prefix (`WHERE status = 'open'`) still returns documents whose `created_at` is missing, null, an array or a sub-document. Those components are indexed as null or as an *undefined* marker, which never satisfies a comparison; a covered query fetches the document for a row whose component is undefined. `WHERE created_at = null` is not served from the index.

**No multikey components (Phase 1).** A component *path* may not contain `[]`: a multikey component is rejected at creation, since an array component would fan one document across a cross-product of keys a leftmost-prefix seek can't address. Multikey compound indexes are tracked in [#39](https://github.com/definitelycarter/slate/issues/39). A single-field index is exactly the one-component case of the same encoding.

### Covered scans

An index scan normally yields document IDs that a `KeyLookup` then resolves to full documents. But an index entry already carries its indexed value(s) **and** the owning document's pk (`_id`). So when a query reads **nothing but indexed columns and the pk**, the document fetch is pure overhead: the planner marks the scan **covering** and drops the `KeyLookup`, and the executor synthesizes each row directly from the entry. The win scales with the number of matched rows — it removes one document fetch per result.

```text
index on (user.id, status):
  SELECT c.user.id, c.status FROM c WHERE c.user.id = 42 AND c.status = 'active'
    → CompoundIndexScan (user.id, status) covering        -- no KeyLookup
  SELECT c.user.id, c.status FROM c … ORDER BY c.status
    → Sort → CompoundIndexScan … covering                 -- sort key is a component, still covered
```

The rule is **exact-path match**: a referenced path is served only if it string-equals an indexed component or the pk. Covering therefore fires for any combination of indexed columns and the pk — including a *subset* of a compound index's columns — and a dotted index (`meta.note`) synthesizes the nested value the path reads, so `c.meta.note` resolves as it would against the fetched document. It **bails to a normal fetch** the moment a query touches anything the entry can't reproduce — the whole row (`SELECT c`), an unindexed field, or a parent / sibling / extension of an indexed path (`c.meta`, `c.meta.tag`, `c.meta.note.x` against an index on `meta.note`). A reference *anywhere* the query reads — projection, residual `WHERE`, `ORDER BY`, — counts, so a sort or filter on a non-indexed field keeps the fetch.

`EXPLAIN` surfaces the decision: a covered scan prints `covering` and has no `KeyLookup` line. Covering is a physical-plan choice, invisible to results — a covered query returns exactly what the same query returns without the index. The one exception is an integer beyond 2^53, which a covered scan returns [rounded](#large-integers).


### Vector Search

A **vector index** turns nearest-neighbour search over an embedding field into a seek. A vector is the numeric embedding an ML model produces for a piece of text or an image (an array of numbers); two pieces of similar content have embeddings that sit close together in that space. The application supplies the embeddings — Slate stores, indexes, and searches them, it never generates them.

Create one with `indexes().create(field, VectorIndexOptions::float32(dims, metric))`, declaring the field, dimensionality, and metric (or `::float16(...)` / `::int8(...)` for a smaller quantized index — see below):

```rust
use slate_db::VectorMetric;
use slate_db::v2::VectorIndexOptions;

// cosine-similarity index over the 1536-dim `embedding` field
db.collection("photos")
    .indexes()
    .create("embedding", VectorIndexOptions::float32(1536, VectorMetric::Cosine))
    .execute(&txn)?;
```

The index is a derived `doc_id → packed-vector` copy of the field (the document's array stays canonical, full-precision; the stored copy is `float32`, or a narrower quantized width), maintained on every write. Its components must be `Int32`, `Int64` or `Double`: writing a document whose indexed field holds any other element, a `Decimal128` included, fails with an invalid-document error. Without an index, `VECTORDISTANCE` reads a decimal element as its `f64` value, and the query vector `@q` may hold decimals with or without one. A kNN query orders by `VECTORDISTANCE` and caps the result with `TOP k` (the CosmosDB form) or a bare `LIMIT k`:

```text
vector index on `embedding` (cosine):
  SELECT c.id FROM c ORDER BY VECTORDISTANCE(c.embedding, @q) DESC LIMIT 5
    → VectorTopK (flat-index seek) → KeyLookup
  SELECT c.id FROM c WHERE c.tenant = 'acme'
                     ORDER BY VECTORDISTANCE(c.embedding, @q) DESC LIMIT 5
    → VectorTopK { source: tenant index } → KeyLookup    -- WHERE pre-filters first
```

The planner seeks the index only when the call's **metric matches** the index's declared metric and the **`ORDER BY` direction is the metric's nearest-first sense** — `DESC` for the similarity metrics (`cosine` / `dotproduct`, higher is closer), `ASC` for `euclidean` (lower is closer). Any mismatch falls back to a correct full `Sort` + `Limit`. An `OFFSET` (even `OFFSET 0`) also falls back to a full `Sort` + `Limit`.

The search is **exact** — a brute-force scan over the candidate vectors into a bounded top-k heap, not an approximate ANN graph — so it returns precisely the rows a full scan would. A `WHERE` is applied as a **pre-filter**: its matches constrain the candidate set *before* the top-k, so a filtered kNN never under-returns or silently loses recall (a guarantee approximate vector stores can't make).

**Quantized storage** trades footprint for a small, bounded amount of work. `VectorIndexOptions::float16` (2× smaller) and `::int8` (~4×, via a per-vector scale) store an *approximate* copy of each vector; the seek scans that, keeps an over-sampled shortlist, then **rescores** it against each document's exact `float32` and returns the top-k. The ranking is therefore identical to a full scan over the shortlist — quantization can only cost recall (measured ≈ 1.0 with the default rescore window), never mis-order what it returns. `int8` is also a touch faster (a smaller scan blob); `float16` trades some latency for the footprint. Approximate (ANN) indexes are deferred and not currently planned — see the [Vector Index RFC](./rfcs/vector-index.md) and the [benchmarks](./benchmarks.md#vector-search-knn).

## Plan Scenarios

The planner's source selection — when a filter becomes an `IndexScan`, an `IndexMerge`, or falls back to a `Scan` — is catalogued with worked examples (plus a full pipeline and limit placement) in **[Plan Scenarios](./plan-scenarios.md)**.

To see the plan a specific query lowers to, use `.explain <query>` in the `slate-cli` shell (or the `.explain(&txn)` terminal on a `find`/`query` builder in the library). It prints the chosen plan as an indented operator tree — the same lowering `query` uses, so the tree reflects what would actually run — without executing it. There is no SQL `EXPLAIN` keyword; plan inspection is a shell/library affair.

### EXPLAIN ANALYZE

To see what a run *actually did* — not just the plan shape — use `.explain analyze <query>` in the shell (or the `.analyze(&txn)` terminal in the library). It lowers exactly as `explain` (same parse, planner, and index choice), then **executes the query read-only**, collects and drops the rows, and renders the *same* operator tree annotated with per-node actuals:

- `rows=N` — the rows that node emitted.
- `examined=M` — for a non-source node, the rows that flowed *in* (its child's emitted count). Source nodes (`Scan`, `IndexScan`, `Values`) have no `examined=`.

```
Project c.name rows=8 examined=8
  Filter c.age > 21 rows=8 examined=120
    Scan default_cf.users rows=120
```

The gap between a node's `examined=` and `rows=` is exactly what it filtered out — so a `Filter` examining 120 to emit 8 (or an `IndexScan` that seeks instead of scanning) is visible at a glance, which is what makes this the instrument for debugging a slow query and for the bench loop's rows-scanned / index-hit-rate questions.

The `.analyze(&txn)` terminal honors any bound `@parameters`, so a parameterized query can be analyzed (the plan shape never depends on a parameter's *value*, only its presence). The instrumentation is on *only* for this path: the normal `query`/`find` execution never builds the counting wrappers, so ordinary queries pay zero per-row cost. For programmatic access to the raw counters, `Executor::execute_analyze(plan)` (which consumes the executor) returns `Result<(Vec<RawBson>, Rc<PlanStats>), ExecError>`.

A separate, off-by-default `trace` cargo feature (on `slate-executor` and `slate-db`) emits `tracing` spans/events at the execution seams for a host that wires its own subscriber; with it off, `tracing` is not even a dependency. See [Architecture — Query Stack](architecture-engine.md) and the [Observability RFC](rfcs/observability-and-introspection.md).

## Distinct Queries

Distinct queries find the unique values of a single field. The planner builds a `Scan`-based pipeline and adds `Project` → `Distinct` to extract and deduplicate the values.

### Query Model

```rust
db.collection("people")
    .find(doc! { /* filter */ })   // predicate — same as a find filter
    .distinct("city")              // the field to collect unique values of
    .sort(SortDirection::Asc)      // optional sort on the distinct values
    .offset(0)                     // optional skip
    .limit(10)                     // optional take
    .iter_raw(&txn)?;              // terminal — yields the unique values
```

### Pipeline

```
Scan → [Filter] → Project(field) → Distinct → [Sort] → [Limit]
```

`Project` extracts the target field (distributing over arrays when the path reaches into an array of sub-documents); `Distinct` deduplicates by value, with the same equality as `GROUP BY` (numbers by value, so `1`, `1.0` and a Decimal128 `1` are one value; arrays element by element; documents field by field in any key order), and streams the first occurrence of each value as its own row. It keeps each distinct value, bucketed by a hash that agrees with that equality, and compares values on a hash match, so a hash collision never merges two different values. The hash has a random key for each query, as `GROUP BY`'s does, so crafted values can't be made to collide and slow the query down. An array value is flattened one level, Mongo-style, so its elements are the distinct values (`["a","b"]` and `["b","c"]` yield `a`, `b`, `c`). The plan renderer labels this node `Distinct (flatten)`; SQL `SELECT DISTINCT` prints a plain `Distinct`. The id dedup after a multikey index scan prints `Distinct (ids)`: it compares document ids byte for byte, not by value.

### Plan Trees

**Distinct (no filter, no sort):**

```
Distinct
  └── Project(status)
        └── Scan
```

**Distinct (with filter):**

```
Distinct
  └── Project(status)
        └── Filter(score > 50)
              └── Scan
```

The filter is translated exactly as for `find()`, but distinct does **not** push it into an index — its source is always a full `Scan`.

**Distinct (with sort):**

```
Sort(value ASC)
  └── Distinct
        └── Project(status)
              └── Scan
```

Sort sits above Distinct and orders the distinct values themselves (the values are bound as the row, so the sort key is the bare value). It uses MongoDB's [sort order](#sort-order).

**Distinct (with sort and limit):**

```
Limit(skip: 1, take: 2)
  └── Sort(value ASC)
        └── Distinct
              └── Project(status)
                    └── Scan
```

Limit sits above Sort and applies skip/take to the stream of values.

### Deduplication

Distinct hashes each raw value to find repeats, without decoding the common types, and confirms each match by comparing the values (see `Distinct` above). Missing values are skipped; `null` is a distinct value of its own. A dotted path that reaches into an array of sub-documents distributes over the elements (the `Project` step emits each value the path resolves to), so distinct over an array field or a path like `items.sku` collects the element-level values.

## Subqueries

A subquery ranges over an **in-document array** (`FROM x IN <array>`) — never another container — so it isn't a second `Scan`. It's a *per-outer-row sub-pipeline*, modeled by two plan nodes that keep the single execution engine:

- **`Subquery { slot, kind, subplan, source }`** — a *correlated apply*. It has one real input (`source`) and a `subplan` it runs as a subroutine. For each row from `source` it runs `subplan`, reduces the subplan's rows by `kind` (`Scalar` → first value or undefined; `Exists` → a bool; `Array` → the values collected into an array), and emits the row extended with `{slot: value}`. So `subplan` is **not** a second input streaming tuples up — it's a function the node calls per row.
- **`CurrentRow`** — the subplan's leaf, in place of `Scan`. It yields the single outer row the apply is currently processing (carrying the accumulated environment), which the subplan's `Unwind` reads to resolve correlated fields.

The planner extracts each subquery out of the surrounding expression into a `$subN` slot (the same mechanism `Aggregate` uses for `$aggN`), so the surrounding `Project`/`Filter` just reads a slot and the evaluators never see a raw subquery.

### Runtime — yes, we pass the row in

For each outer row, the `Subquery` node:

1. **feeds the row in** as `CurrentRow` (this is the correlation — the subplan's array source like `c.tags` resolves against it),
2. runs `subplan` to completion (its own pull pipeline),
3. **reduces** the result rows by `kind` to a single value,
4. **attaches** that value to the row under `slot` and yields it up.

It runs eagerly (a blocking node) so the result stream borrows only the transaction. Mentally: the subplan is a compiled `fn(row) -> value`; **correlated** subqueries read the fed-in row, **uncorrelated** ones ignore it (and so could be hoisted — computed once). Data flows *down* (the row, into `CurrentRow`) then *up* (the reduced value, out to the slot); never sideways between siblings.

### Plan Trees

These trees are schematic: `.explain` prints the source child before the subplan, without the `subplan:`/`source:` labels, and names the nodes as `Subquery $sub0 (scalar)` and `Aggregate group=[] aggregates=[COUNT(1) AS $agg0]`.

**Scalar — `SELECT VALUE (SELECT VALUE COUNT(1) FROM t IN c.tags) FROM c`** (count each doc's tags):

```
Project($sub0)
  └── Subquery(slot=$sub0, kind=Scalar)
        ├── subplan:
        │     Project($agg0)
        │       └── Aggregate(COUNT(1) → $agg0)
        │             └── Unwind(t, c.tags)
        │                   └── CurrentRow          ← the outer row {c}
        └── source:
              Bind(c)
                └── Scan
```

The aggregate `COUNT(1)` lives *inside* the subplan as an ordinary `Aggregate` node — empty `c.tags` yields no `Unwind` rows, which the aggregate turns into `0`.

**EXISTS — `… WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t.key = "fabric")`** (the result is just a bool the `Filter` tests):

```
Project(c.name)
  └── Filter($sub0)
        └── Subquery(slot=$sub0, kind=Exists)
              ├── subplan:
              │     Project(t)
              │       └── Filter(t.key = "fabric")
              │             └── Unwind(t, c.tags)
              │                   └── CurrentRow
              └── source:
                    Bind(c)
                      └── Scan
```

**ARRAY — `SELECT VALUE ARRAY(SELECT VALUE t FROM t IN c.tags) FROM c`** (collect the rows into an array):

```
Project($sub0)
  └── Subquery(slot=$sub0, kind=Array)
        ├── subplan:
        │     Project(t)
        │       └── Unwind(t, c.tags)
        │             └── CurrentRow
        └── source:
              Bind(c)
                └── Scan
```

**Uncorrelated — `… (SELECT VALUE COUNT(1) FROM x IN [10, 20, 30]) …`**: identical shape, but the subplan's `Unwind` source is a literal array rather than `c.tags`, so it ignores `CurrentRow` and produces the same value (`3`) for every outer row.

**Nested** — a subquery's `subplan` is a full `Node` tree, so it can contain another `Subquery`, and `CurrentRow` carries the accumulated environment (`{c, g}`) down. `… (SELECT VALUE COUNT(1) FROM g IN c.groups WHERE EXISTS (SELECT VALUE i FROM i IN g.items WHERE i = "x"))`:

```
Project($sub0)
  └── Subquery(slot=$sub0, kind=Scalar)              ← outer apply: feeds {c}
        ├── subplan:
        │     Project($agg0)
        │       └── Aggregate(COUNT(1) → $agg0)
        │             └── Filter($sub0)              ← inner subplan's own slot
        │                   └── Subquery(slot=$sub0, kind=Exists)  ← inner apply: feeds {c, g}
        │                         ├── subplan:
        │                         │     Project(i)
        │                         │       └── Filter(i = "x")
        │                         │             └── Unwind(i, g.items)
        │                         │                   └── CurrentRow   ← {c, g}
        │                         └── source:
        │                               Unwind(g, c.groups)
        │                                 └── CurrentRow               ← {c}
        └── source:
              Bind(c)
                └── Scan
```

Nothing here is subquery-specific except the two new nodes — `Filter`, `Aggregate`, and `Unwind` are the same nodes used everywhere else, which is what lets subqueries nest to any depth.

## Dot-Notation Paths

Filters, sorts, and projections support nested field access via dot notation:

```
filter: address.city = "Austin"
sort: address.zip ASC
project: ["name", "address.city"]
```

Path resolution scans raw BSON bytes directly (via the `slate-rawbson` field scanner) — it walks `address` then `city` without deserializing the document.

A dotted projection column rebuilds the nested shape: `.project(["address.city"])` projects `{ address: { city } }`, not a flat `"address.city"` key. Columns sharing a prefix merge under one sub-object (matching Mongo). Unlike Mongo, a document with no `address` gets an empty sub-object (`{ address: {} }`) rather than no field.


## Performance Characteristics

**Zero deserialization** is the core optimization — the entire pipeline stays in raw bytes. The cost model:

| Scenario | Cost |
|----------|------|
| Record passes filter + included in result | Selective field copying (projection via `RawDocumentBuf::append`) or full raw copy |
| Record passes filter + excluded by Limit (with sort) | Sort key access only (raw bytes) |
| Record passes filter + excluded by Limit (no sort) | Zero — never touched |
| Record fails filter | Filter field access only (raw bytes) |
| No filter, no projection | Full raw copy (all fields) |

**Index acceleration** reduces the number of records entering the raw tier:

| Access pattern | Records entering raw tier |
|----------------|--------------------------|
| `Scan` (no index) | All records |
| `IndexScan` (single index) | Records matching the indexed condition |
| `IndexMerge(Or)` | Union of records from each index |

**Combined effect:** A query with an indexed filter that rejects 90% of candidates and a non-indexed filter that rejects another 50% of the remaining — only 5% of records pay the cost of selective field copying into the result set.
