# Swift / Apple Platforms

Slate can be embedded directly in macOS and iOS apps via [UniFFI](https://mozilla.github.io/uniffi-rs/). The `slate-uniffi` crate generates Swift bindings that wrap `slate-db` with a BSON-based API — no TCP server, no network round-trips.

## Storage Backends

Choose a backend at compile time via feature flags:

| Feature | Store | Use Case |
|---------|-------|----------|
| `memory` (default) | `MemoryStore` | Ephemeral data, caching |
| `redb` | `RedbStore` | Persistent, pure-Rust (no C deps) |
| `rocksdb` | `RocksStore` | Persistent, highest throughput |

For Apple platform distribution, `redb` is recommended — it's pure Rust with no C dependencies, compiles cleanly for all Apple targets, and produces smaller binaries. `rocksdb` requires a C toolchain and `libclang`.

## Build

### 1. Add Rust targets

```bash
# macOS (usually already installed)
rustup target add aarch64-apple-darwin

# iOS device
rustup target add aarch64-apple-ios

# iOS simulator (Apple Silicon)
rustup target add aarch64-apple-ios-sim
```

### 2. Build the library

```bash
# macOS
cargo build -p slate-uniffi --release --no-default-features --features redb

# iOS device
cargo build -p slate-uniffi --release --target aarch64-apple-ios \
  --no-default-features --features redb

# iOS simulator (Apple Silicon)
cargo build -p slate-uniffi --release --target aarch64-apple-ios-sim \
  --no-default-features --features redb
```

This produces `libslate_uniffi.a` in `target/<target>/release/` (`target/release/` for the host macOS build).

### 3. Generate Swift bindings

The bindings must be generated from a library built with the same features:

```bash
cargo run -p slate-uniffi --no-default-features --features redb \
  --bin uniffi-bindgen generate \
  --library target/release/libslate_uniffi.dylib \
  --language swift \
  --out-dir crates/slate-uniffi/bindings/swift
```

This generates three files:

| File | Purpose |
|------|---------|
| `slate_uniffi.swift` | Swift bindings |
| `slate_uniffiFFI.h` | C header for FFI |
| `slate_uniffiFFI.modulemap` | Module map |

Generated bindings are gitignored — regenerate them after building with your chosen feature.

### 4. Create an XCFramework

Bundle the two iOS static libraries (device and simulator) into an XCFramework.
This builds an iOS-only framework; the macOS library from step 2 is not included:

```bash
xcodebuild -create-xcframework \
  -library target/aarch64-apple-ios/release/libslate_uniffi.a \
  -headers crates/slate-uniffi/bindings/swift/slate_uniffiFFI.h \
  -library target/aarch64-apple-ios-sim/release/libslate_uniffi.a \
  -headers crates/slate-uniffi/bindings/swift/slate_uniffiFFI.h \
  -output SlateFFI.xcframework
```

### 5. Add to Xcode project

1. Drag `SlateFFI.xcframework` into your Xcode project
2. Add `slate_uniffi.swift` to your Swift sources
3. Add the modulemap so Swift can find the C header

## Usage

### Documents are BSON bytes

Every document, filter, update and option set crosses the FFI boundary as
BSON-encoded bytes, which Swift sees as `Data`. Results come back the same
way: `find` returns `[Data]`, one BSON document per match. The bindings don't
include a BSON encoder, so use a Swift BSON library, for example `swift-bson`:

```swift
import SwiftBSON

func bson(_ doc: BSONDocument) -> Data { doc.toData() }
func doc(_ data: Data) throws -> BSONDocument { try BSONDocument(fromBSON: data) }
```

The examples below use these two helpers.

### In-memory database

```swift
let db = try SlateDatabase.memory()
```

`memory()` is generated only in a `memory` build (the default), and `open(path:)` only in a `redb` or `rocksdb` build. Both throw `SlateError`.

### Persistent database (redb)

```swift
let path = FileManager.default.urls(for: .documentDirectory, in: .userDomainMask)[0]
    .appendingPathComponent("slate.redb").path
let db = try SlateDatabase.open(path: path)
```

### Collections and indexes

```swift
try db.createCollection(name: "users", indexes: ["status", "email"])
let collections: [String] = try db.listCollections()
try db.dropCollection(collection: "users")

try db.createIndex(collection: "users", field: "name")
try db.dropIndex(collection: "users", field: "name")
let indexes: [String] = try db.listIndexes(collection: "users") // includes the automatic "ttl" index
```

### Insert

Inserts return the number of documents written (`UInt64`). A document without
an `_id` gets a generated `ObjectId`.

```swift
let inserted = try db.insertOne(collection: "users", doc: bson([
    "_id": "user-1", "name": "Alice", "status": "active", "email": "alice@example.com",
]))

let insertedMany = try db.insertMany(collection: "users", docs: [
    bson(["name": "Bob", "status": "active"]),
    bson(["name": "Carol", "status": "rejected"]),
])
```

### Query

Filters are Mongo-style query documents; see
[Mongo Operators](./mongo-operators.md) for the supported operators.

```swift
// All documents
let all: [Data] = try db.find(collection: "users", filter: bson([:]), options: nil)

// With a filter
let active = try db.find(collection: "users", filter: bson(["status": "active"]), options: nil)
    .map(doc)

// With sort, skip, take and a projection
let page = try db.find(
    collection: "users",
    filter: bson(["status": ["$in": ["active", "pending"]]]),
    options: bson([
        "sort": [["field": "name", "direction": "asc"]],
        "skip": 0,
        "take": 20,
        "columns": ["name", "email"],
    ])
)

// Find one: the first match, or nil
let alice: Data? = try db.findOne(collection: "users", filter: bson(["_id": "user-1"]))

// Count (nil counts every document)
let count: UInt64 = try db.count(collection: "users", filter: bson(["status": "active"]))
```

`options` is an optional BSON document with these fields, all optional:

| Field | Type | Meaning |
|-------|------|---------|
| `sort` | array of `{field, direction}` | `direction` is `"asc"` or `"desc"`; values sort in [MongoDB's order](querying.md#sort-order) |
| `skip` | integer | Matches to skip |
| `take` | integer | Maximum matches to return |
| `columns` | array of strings | Fields to return |

### Update

Updates are Mongo-style update documents (`$set`, `$unset`, `$inc`, `$push`,
`$lpush`, `$pop`, `$rename`; see [Mongo Operators](./mongo-operators.md)). Each call
returns the number of documents it matched and wrote, including ones the update
left unchanged.

```swift
let filter = bson(["_id": "user-1"])

// Update the first match
let updated = try db.updateOne(
    collection: "users",
    filter: filter,
    update: bson(["$set": ["status": "archived"]])
)

// Update every match
let updatedMany = try db.updateMany(
    collection: "users",
    filter: bson(["status": "pending"]),
    update: bson(["$set": ["status": "active"]])
)

// Replace the whole document; `_id` is kept
let replaced = try db.replaceOne(
    collection: "users",
    filter: filter,
    replacement: bson(["name": "Alice", "status": "inactive"])
)
```

### Delete

```swift
let deleted = try db.deleteOne(collection: "users", filter: bson(["_id": "user-1"]))
// deleted == 1

let deletedMany = try db.deleteMany(collection: "users", filter: bson(["status": "rejected"]))
```

### Bulk operations

Both return the number of documents written.

```swift
// Upsert: insert, or replace the whole document with the same `_id`
let upserted = try db.upsertMany(collection: "users", docs: [
    bson(["_id": "user-1", "name": "Alice", "status": "active"]),
])

// Merge: insert, or set only the given fields on the document with the same `_id`
let merged = try db.mergeMany(collection: "users", docs: [
    bson(["_id": "user-1", "status": "archived"]),
])
```

### Error handling

```swift
do {
    _ = try db.insertOne(collection: "users", doc: bson(["_id": "user-1", "name": "Alice"]))
} catch SlateError.DuplicateKey(let message) {
    print("Duplicate: \(message)")
} catch SlateError.InvalidQuery(let message) {
    print("Bad query: \(message)")
} catch SlateError.Serialization(let message) {
    print("Malformed document: \(message)")
} catch SlateError.TypeMismatch(let message) {
    print("Update hit a field of the wrong type: \(message)")
} catch SlateError.NumericOverflow(let message) {
    print("$inc overflowed a 64-bit integer: \(message)")
}
```

Malformed BSON bytes throw instead of crashing the app, however deep the bad
length header sits: a malformed document (to insert, upsert or replace with)
throws `SlateError.Serialization`, as does a filter or update whose outer framing
is malformed; a malformed value nested inside a filter or update throws
`SlateError.InvalidQuery`. An update operator that meets a stored value of the
wrong type (`$inc` on a string, `$push` onto a non-array, a dotted path through a
scalar) throws `SlateError.TypeMismatch` and leaves the document unchanged. An
`$inc` whose sum doesn't fit a 64-bit integer throws `SlateError.NumericOverflow`
and leaves the document unchanged too.

A document nested more than 100 levels deep throws `SlateError.Serialization`,
and an update value that deep throws `SlateError.InvalidQuery`; see
[Querying → Document depth](./querying.md#document-depth).

`open(path:)` on a store written by a newer Slate, whose on-disk format this
build doesn't support, throws `SlateError.UnsupportedFormatVersion` and leaves
the store untouched; the message names the format and both versions. Open it
with a Slate build that supports that version.

## Design Notes

- **Auto-commit**: Each method runs in its own transaction. No multi-operation transactions across the FFI boundary.
- **BSON bytes**: Documents, filters, updates and options are passed as BSON-encoded `Data`, so values keep their BSON types (`ObjectId`, `DateTime`, `Decimal128`, 32- vs 64-bit integers) across the boundary, with no JSON round trip.
- **Thread safety**: `SlateDatabase` conforms to `Sendable` — safe to use from any thread or actor.
