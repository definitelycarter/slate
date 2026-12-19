//! Binary, Timestamp, regex and the other rarer BSON element types read as
//! present in queries (issue #116).
//!
//! The raw field scanner used to decode only the common types: Binary and
//! Timestamp read as missing, and regex, JavaScript code, Symbol, MinKey,
//! MaxKey, Undefined and DBPointer stopped the scan, so every field stored
//! *after* one of them read as missing too. Each check runs through SQL and
//! `find`, on the memory store and on redb.

use bson::{Bson, Document, doc, rawdoc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder};
use slate_store::{MemoryStore, RedbStore, Store};
use tempfile::TempDir;

/// A DBPointer. `bson::DbPointer` has no public constructor, so decode one from
/// hand-built bytes: `{p: DBPointer("db.c", ObjectId(ab…ab))}`.
fn db_pointer() -> Bson {
    let mut element = vec![0x0C, b'p', 0];
    element.extend_from_slice(&5_i32.to_le_bytes());
    element.extend_from_slice(b"db.c\0");
    element.extend_from_slice(&[0xAB; 12]);
    let mut bytes = ((4 + element.len() + 1) as i32).to_le_bytes().to_vec();
    bytes.extend_from_slice(&element);
    bytes.push(0);
    let doc: Document = bson::deserialize_from_slice(&bytes).unwrap();
    doc.get("p").unwrap().clone()
}

/// Every rarer element type, keyed by a short name.
fn rare_fields() -> Document {
    doc! {
        "bin": Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: vec![1, 2, 3],
        }),
        "ts": Bson::Timestamp(bson::Timestamp { time: 1, increment: 2 }),
        "re": Bson::RegularExpression(bson::Regex {
            pattern: "^a".to_string().try_into().unwrap(),
            options: "i".to_string().try_into().unwrap(),
        }),
        "js": Bson::JavaScriptCode("f()".into()),
        "js_scope": Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
            code: "f(x)".into(),
            scope: doc! { "x": 1 },
        }),
        "sym": Bson::Symbol("s".into()),
        "min": Bson::MinKey,
        "max": Bson::MaxKey,
        "undef": Bson::Undefined,
        "ptr": db_pointer(),
    }
}

/// The issue's document, widened to every rare type: `_id`, the rare fields,
/// the same again under `nested`, then `after` (stored last, so the scanner
/// must step over every rare type to reach it).
fn stored() -> Document {
    let mut d = doc! { "_id": "1" };
    d.extend(rare_fields());
    d.insert("nested", rare_fields());
    d.insert("after", 7);
    d
}

/// A database holding [`stored`]. With `indexed`, every rare field and `after`
/// get a single-field index first, `bin` and `re` a unique one, and
/// `(re, after)` a compound one, so the checks also run where the planner can
/// pick an index.
fn open<S: Store + Send + Sync + 'static>(store: S, indexed: bool) -> Database<S> {
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("c").execute(&txn).unwrap();
    if indexed {
        let collection = db.collection("c");
        let indexes = collection.indexes();
        for name in rare_names().iter().chain([&"after".to_string()]) {
            indexes
                .create(name.as_str(), IndexOptions::default())
                .execute(&txn)
                .unwrap();
        }
        for name in ["nested.bin", "nested.re"] {
            indexes
                .create(name, IndexOptions::unique())
                .execute(&txn)
                .unwrap();
        }
        indexes
            .create(["re", "after"], IndexOptions::default())
            .execute(&txn)
            .unwrap();
    }
    db.collection("c")
        .insert_one(stored())
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

type Opened<S> = (Database<S>, Option<TempDir>);

fn memory() -> Opened<MemoryStore> {
    (open(MemoryStore::new(), false), None)
}

fn memory_indexed() -> Opened<MemoryStore> {
    (open(MemoryStore::new(), true), None)
}

fn redb_at(indexed: bool) -> Opened<RedbStore> {
    let dir = tempfile::tempdir().unwrap();
    let store = RedbStore::open(&dir.path().join("db.redb")).unwrap();
    (open(store, indexed), Some(dir))
}

fn redb() -> Opened<RedbStore> {
    redb_at(false)
}

fn redb_indexed() -> Opened<RedbStore> {
    redb_at(true)
}

fn sql<S: Store + Send + Sync + 'static>(db: &Database<S>, query: &str) -> Vec<Bson> {
    let txn = db.begin(true).unwrap();
    let rows = db
        .collection("c")
        .query(query)
        .iter::<Bson>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    txn.rollback().unwrap();
    rows
}

fn find<S: Store + Send + Sync + 'static>(
    db: &Database<S>,
    filter: Document,
    project: Option<&[&str]>,
) -> Vec<Document> {
    let txn = db.begin(true).unwrap();
    let collection = db.collection("c");
    let mut builder = collection.find(filter);
    if let Some(fields) = project {
        builder = builder.project(fields.iter().map(|f| f.to_string()));
    }
    let rows = builder
        .iter_raw(&txn)
        .unwrap()
        .map(|r| bson::deserialize_from_slice(r.unwrap().as_bytes()).unwrap())
        .collect();
    txn.rollback().unwrap();
    rows
}

fn rare_names() -> Vec<String> {
    rare_fields().keys().cloned().collect()
}

/// `IS_DEFINED` is true for every rare field, top level and nested, and for
/// the field stored after them.
fn check_is_defined<S: Store + Send + Sync + 'static>(db: &Database<S>) {
    let mut paths = rare_names();
    paths.extend(rare_names().iter().map(|n| format!("nested.{n}")));
    paths.push("after".into());
    let select = paths
        .iter()
        .map(|p| format!("IS_DEFINED(c.{p}) AS {}", p.replace('.', "_")))
        .collect::<Vec<_>>()
        .join(", ");
    let rows = sql(db, &format!("SELECT {select} FROM c"));
    let [Bson::Document(row)] = &rows[..] else {
        panic!("expected one row: {rows:?}");
    };
    for p in &paths {
        assert_eq!(
            row.get_bool(p.replace('.', "_")).ok(),
            Some(true),
            "IS_DEFINED(c.{p})"
        );
    }
}

/// A projection returns each rare value as stored, not `{}`.
fn check_sql_projection<S: Store + Send + Sync + 'static>(db: &Database<S>) {
    let expected = rare_fields();
    for name in rare_names() {
        let rows = sql(db, &format!("SELECT c.{name}, c.nested.{name} AS n FROM c"));
        let [Bson::Document(row)] = &rows[..] else {
            panic!("expected one row: {rows:?}");
        };
        assert_eq!(row.get(&name), expected.get(&name), "c.{name}");
        assert_eq!(row.get("n"), expected.get(&name), "c.nested.{name}");
    }
    // The issue's exact query.
    let rows = sql(db, "SELECT c.bin, c.ts, c.re FROM c");
    let mut want = Document::new();
    for name in ["bin", "ts", "re"] {
        want.insert(name, expected.get(name).unwrap().clone());
    }
    assert_eq!(rows, vec![Bson::Document(want)]);
    assert_eq!(sql(db, "SELECT VALUE c.after FROM c"), vec![Bson::Int32(7)]);
}

/// `WHERE IS_DEFINED(...)` (SQL) and `$exists` (`find`) match the document.
fn check_exists<S: Store + Send + Sync + 'static>(db: &Database<S>) {
    let mut paths = rare_names();
    paths.extend(rare_names().iter().map(|n| format!("nested.{n}")));
    for p in &paths {
        let rows = sql(
            db,
            &format!("SELECT VALUE c._id FROM c WHERE IS_DEFINED(c.{p})"),
        );
        assert_eq!(rows, vec![Bson::String("1".into())], "IS_DEFINED(c.{p})");
        let rows = find(db, doc! { p.as_str(): { "$exists": true } }, None);
        assert_eq!(rows.len(), 1, "{{{p}: {{$exists: true}}}}");
        let rows = find(db, doc! { p.as_str(): { "$exists": false } }, None);
        assert!(rows.is_empty(), "{{{p}: {{$exists: false}}}}");
    }
    // A field stored after the rare ones is reachable by an equality filter.
    assert_eq!(find(db, doc! { "after": 7 }, None).len(), 1);
}

/// Equality matches by BSON value through both surfaces; ordering comparisons
/// are undefined (these types are not comparable scalars).
fn check_equality<S: Store + Send + Sync + 'static>(db: &Database<S>) {
    let values = rare_fields();
    for (name, value) in &values {
        // A bare regex is a pattern match (issue #94), which a stored regex
        // (not a string) never passes; `$eq` compares it by value.
        if matches!(value, Bson::RegularExpression(_)) {
            let rows = find(db, doc! { name.as_str(): value.clone() }, None);
            assert!(rows.is_empty(), "find {{{name}: {value}}}");
        }
        let rows = find(db, doc! { name.as_str(): { "$eq": value.clone() } }, None);
        assert_eq!(rows.len(), 1, "find {{{name}: {{$eq: {value}}}}}");
        if !matches!(value, Bson::RegularExpression(_)) {
            let rows = find(db, doc! { name.as_str(): value.clone() }, None);
            assert_eq!(rows.len(), 1, "find {{{name}: {value}}}");
        }
        let rows = sql(
            db,
            &format!("SELECT VALUE c._id FROM c WHERE c.{name} = c.nested.{name}"),
        );
        assert_eq!(rows.len(), 1, "c.{name} = c.nested.{name}");
        let rows = sql(
            db,
            &format!("SELECT VALUE c._id FROM c WHERE c.{name} < c.nested.{name}"),
        );
        assert!(rows.is_empty(), "c.{name} < c.nested.{name}");
    }
}

/// A `find` projection keeps each rare field.
fn check_find_projection<S: Store + Send + Sync + 'static>(db: &Database<S>) {
    let names = rare_names();
    let fields: Vec<&str> = names.iter().map(String::as_str).collect();
    let rows = find(db, doc! {}, Some(&fields));
    let [row] = &rows[..] else {
        panic!("expected one row: {rows:?}");
    };
    let expected = rare_fields();
    for name in &names {
        assert_eq!(row.get(name), expected.get(name), "{name}");
    }
}

/// An update of the field stored after the rare ones overwrites it. Before
/// #116 the in-place update path could not find it and appended a second
/// `after`.
fn check_update_after<S: Store + Send + Sync + 'static>(db: &Database<S>) {
    let txn = db.begin(false).unwrap();
    db.collection("c")
        .find(rawdoc! { "_id": "1" })
        .update(doc! { "$set": { "after": 8 } })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    let txn = db.begin(true).unwrap();
    let raw: Vec<_> = db
        .collection("c")
        .find(rawdoc! {})
        .iter_raw(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    let [row] = &raw[..] else {
        panic!("expected one row");
    };
    let afters: Vec<_> = row
        .iter()
        .map(|e| e.unwrap())
        .filter(|(k, _)| *k == "after")
        .map(|(_, v)| v.as_i32())
        .collect();
    assert_eq!(afters, vec![Some(8)]);
}

fn check_all<S: Store + Send + Sync + 'static>(make: fn() -> Opened<S>) {
    let (db, _dir) = make();
    check_is_defined(&db);
    check_sql_projection(&db);
    check_exists(&db);
    check_find_projection(&db);
    check_equality(&db);
    check_update_after(&db);
}

#[test]
fn rare_types_read_as_present_memory() {
    check_all(memory);
}

#[test]
fn rare_types_read_as_present_redb() {
    check_all(redb);
}

#[test]
fn rare_types_read_as_present_memory_indexed() {
    check_all(memory_indexed);
}

#[test]
fn rare_types_read_as_present_redb_indexed() {
    check_all(redb_indexed);
}
