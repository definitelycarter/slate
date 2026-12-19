//! Which documents a unique index lets coexist (issue #20): numbers compare as
//! query equality does, a missing field and `null` share one null slot, and a
//! `sparse` index skips a document missing the field (every field, for a
//! compound index) but not an explicit `null` — MongoDB's rules. A string
//! holding a type byte doesn't make two different compound values collide
//! (#115). Each pair runs through every write path: insert, update, replace, upsert and the backfill of
//! a new index over existing documents, on the memory store; insert, update and
//! backfill also run on redb.

use bson::{Bson, Document, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, DatabaseTransaction, DbError};
use slate_store::{MemoryStore, RedbStore, Store};
use tempfile::TempDir;

/// A fresh store, plus the directory that must outlive it (if any).
type MakeStore<S> = fn() -> (S, Option<TempDir>);

fn memory() -> (MemoryStore, Option<TempDir>) {
    (MemoryStore::new(), None)
}

fn redb() -> (RedbStore, Option<TempDir>) {
    let dir = tempfile::tempdir().unwrap();
    let store = RedbStore::open(&dir.path().join("db.redb")).unwrap();
    (store, Some(dir))
}

/// A write that must turn document 2 into the case's `b`.
type Write<S> = dyn Fn(&Case, &Database<S>, &DatabaseTransaction<'_, S>) -> Result<(), DbError>;

/// One pair of documents and whether a unique index on `fields` (sparse or
/// not) must reject the second.
struct Case {
    fields: &'static [&'static str],
    sparse: bool,
    a: Document,
    b: Document,
    clash: bool,
}

fn case(
    fields: &'static [&'static str],
    sparse: bool,
    a: Document,
    b: Document,
    clash: bool,
) -> Case {
    Case {
        fields,
        sparse,
        a,
        b,
        clash,
    }
}

/// The MongoDB behaviours from the issue, for single-field and compound
/// indexes, with and without `sparse`.
fn cases() -> Vec<Case> {
    let single: &'static [&'static str] = &["v"];
    let compound: &'static [&'static str] = &["v", "g"];
    let mut cases = Vec::new();
    for sparse in [false, true] {
        for fields in [single, compound] {
            // Numbers collapse across types and the sign of zero.
            for (x, y) in [
                (Bson::Int32(5), Bson::Double(5.0)),
                (Bson::Int32(5), Bson::Int64(5)),
                (Bson::Int64(5), Bson::Double(5.0)),
                (Bson::Double(-0.0), Bson::Int32(0)),
            ] {
                cases.push(case(
                    fields,
                    sparse,
                    doc! { "v": x.clone(), "g": "k" },
                    doc! { "v": y, "g": "k" },
                    true,
                ));
            }
            // Distinct values, and the string "5" is not the number 5.
            cases.push(case(
                fields,
                sparse,
                doc! { "v": 5, "g": "k" },
                doc! { "v": 6, "g": "k" },
                false,
            ));
            cases.push(case(
                fields,
                sparse,
                doc! { "v": 5, "g": "k" },
                doc! { "v": "5", "g": "k" },
                false,
            ));
            // Two explicit nulls always clash.
            cases.push(case(
                fields,
                sparse,
                doc! { "v": Bson::Null, "g": Bson::Null },
                doc! { "v": Bson::Null, "g": Bson::Null },
                true,
            ));
            // Arrays and sub-documents claim no slot.
            cases.push(case(
                fields,
                sparse,
                doc! { "v": [1], "g": "k" },
                doc! { "v": [1], "g": "k" },
                false,
            ));
            cases.push(case(
                fields,
                sparse,
                doc! { "v": { "x": 1 }, "g": "k" },
                doc! { "v": { "x": 1 }, "g": "k" },
                false,
            ));
            // Types unique keys don't cover claim no slot either, even when
            // equal (#116: they now read as present, not as missing).
            for v in unkeyable_values() {
                cases.push(case(
                    fields,
                    sparse,
                    doc! { "v": v.clone(), "g": "k" },
                    doc! { "v": v, "g": "k" },
                    false,
                ));
            }
        }
        // ...and so never share the null slot with a missing field.
        for v in unkeyable_values() {
            cases.push(case(single, sparse, doc! {}, doc! { "v": v }, false));
        }
        // Single field: two documents missing it clash unless sparse, and
        // missing clashes with null unless sparse.
        cases.push(case(single, sparse, doc! {}, doc! {}, !sparse));
        cases.push(case(
            single,
            sparse,
            doc! {},
            doc! { "v": Bson::Null },
            !sparse,
        ));
        // Compound, default: `{v: 1}` twice clashes, `{v: 1}` and `{v: 2}`
        // don't, `{v: 1, g: null}` and `{v: 1}` clash. Sparse changes none of
        // these: it skips only a document missing every field.
        cases.push(case(
            compound,
            sparse,
            doc! { "v": 1 },
            doc! { "v": 1 },
            true,
        ));
        cases.push(case(
            compound,
            sparse,
            doc! { "v": 1 },
            doc! { "v": 2 },
            false,
        ));
        cases.push(case(
            compound,
            sparse,
            doc! { "v": 1, "g": Bson::Null },
            doc! { "v": 1 },
            true,
        ));
        cases.push(case(
            compound,
            sparse,
            doc! { "g": 1 },
            doc! { "g": 1.0 },
            true,
        ));
        cases.push(case(compound, sparse, doc! {}, doc! {}, !sparse));
        cases.push(case(
            compound,
            sparse,
            doc! {},
            doc! { "v": Bson::Null },
            !sparse,
        ));
        cases.extend(type_byte_cases(sparse));
    }
    cases
}

/// Strings holding a type byte (#115). Before index-encoding v5 each pair of
/// different combinations below had the same compound key, because a string's
/// bytes ran straight into the next component's type byte; they must coexist,
/// while a real duplicate still clashes.
fn type_byte_cases(sparse: bool) -> Vec<Case> {
    let single: &'static [&'static str] = &["v"];
    let compound: &'static [&'static str] = &["v", "g"];
    // A negative double whose 8-byte key is `?AAAAAA\n` (`\n` is the Null
    // type byte): ASCII, so a string can hold the same bytes.
    let number = f64::from_bits(!u64::from_be_bytes(*b"?AAAAAA\n"));
    vec![
        // String then string, from the issue: both were `[2]a[2]b[2]c`.
        case(
            compound,
            sparse,
            doc! { "v": "a", "g": "b\u{2}c" },
            doc! { "v": "a\u{2}b", "g": "c" },
            false,
        ),
        // String then number: both were `[2]a[1]?AAAAAA[10]`, the second
        // ending in a null `g`.
        case(
            compound,
            sparse,
            doc! { "v": "a", "g": number },
            doc! { "v": "a\u{1}?AAAAAA", "g": Bson::Null },
            false,
        ),
        // String then a missing (null) component: both were `[2]a[2]b[10]`.
        case(
            compound,
            sparse,
            doc! { "v": "a", "g": "b\n" },
            doc! { "v": "a\u{2}b" },
            false,
        ),
        // Number first, string last: never ambiguous, and still distinct.
        case(
            compound,
            sparse,
            doc! { "v": 5, "g": "x\u{1}" },
            doc! { "v": 5, "g": "x" },
            false,
        ),
        // Equal combinations holding type bytes still clash.
        case(
            compound,
            sparse,
            doc! { "v": "a\u{2}b", "g": "c" },
            doc! { "v": "a\u{2}b", "g": "c" },
            true,
        ),
        case(
            compound,
            sparse,
            doc! { "v": "a\u{1}?AAAAAA", "g": number },
            doc! { "v": "a\u{1}?AAAAAA", "g": number },
            true,
        ),
        // Single field: the value is the whole key.
        case(
            single,
            sparse,
            doc! { "v": "a\u{2}" },
            doc! { "v": "a" },
            false,
        ),
        case(
            single,
            sparse,
            doc! { "v": "a\u{2}" },
            doc! { "v": "a\u{2}" },
            true,
        ),
    ]
}

/// One value of each type a unique key doesn't cover. Before #116, Binary,
/// Timestamp and Decimal128 already claimed no slot, while regex, JavaScript,
/// Symbol, MinKey, MaxKey, Undefined and DBPointer stopped the field scan and so
/// keyed as a missing field (the null slot).
fn unkeyable_values() -> Vec<Bson> {
    vec![
        Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: vec![1, 2, 3],
        }),
        Bson::Timestamp(bson::Timestamp {
            time: 1,
            increment: 2,
        }),
        Bson::Decimal128("1.5".parse().unwrap()),
        Bson::RegularExpression(bson::Regex {
            pattern: "^a".to_string().try_into().unwrap(),
            options: "i".to_string().try_into().unwrap(),
        }),
        Bson::JavaScriptCode("f()".into()),
        Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
            code: "f(x)".into(),
            scope: doc! { "x": 1 },
        }),
        Bson::Symbol("s".into()),
        Bson::MinKey,
        Bson::MaxKey,
        Bson::Undefined,
        db_pointer(),
    ]
}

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

impl Case {
    fn options(&self) -> IndexOptions {
        let options = IndexOptions::unique();
        if self.sparse {
            options.sparse()
        } else {
            options
        }
    }

    fn describe(&self) -> String {
        format!(
            "{:?} sparse={} a={} b={}",
            self.fields, self.sparse, self.a, self.b
        )
    }

    /// A fresh database with collection `t`, optionally with the index.
    fn db<S: Store + Send + Sync + 'static>(
        &self,
        make: MakeStore<S>,
        indexed: bool,
    ) -> (Database<S>, Option<TempDir>) {
        let (store, dir) = make();
        let db = DatabaseBuilder::new().open(store).unwrap();
        let txn = db.begin(false).unwrap();
        db.collections().create("t").execute(&txn).unwrap();
        if indexed {
            self.create_index(&db, &txn).unwrap();
        }
        txn.commit().unwrap();
        (db, dir)
    }

    fn create_index<S: Store>(
        &self,
        db: &Database<S>,
        txn: &DatabaseTransaction<'_, S>,
    ) -> Result<(), DbError> {
        db.collection("t")
            .indexes()
            .create(self.fields, self.options())
            .execute(txn)
    }

    /// `doc` with `_id: id` first.
    fn with_id(id: i32, doc: &Document) -> Document {
        let mut out = doc! { "_id": id };
        out.extend(doc.clone());
        out
    }

    /// A document no other document in any case clashes with.
    fn placeholder() -> Document {
        doc! { "_id": 2, "v": "placeholder", "g": "placeholder" }
    }

    /// Store `a` as document 1, then run `write` (which must make document 2
    /// equal to `b`) and check the outcome.
    fn check<S: Store + Send + Sync + 'static>(
        &self,
        make: MakeStore<S>,
        path: &str,
        write: &Write<S>,
    ) {
        let (db, _dir) = self.db(make, true);
        let txn = db.begin(false).unwrap();
        db.collection("t")
            .insert_one(Self::with_id(1, &self.a))
            .execute(&txn)
            .unwrap();
        let result = write(self, &db, &txn);
        self.assert_outcome(path, result);
    }

    fn assert_outcome(&self, path: &str, result: Result<(), DbError>) {
        if self.clash {
            assert!(
                matches!(result, Err(DbError::UniqueViolation { .. })),
                "{path}: expected a unique violation: {}: {result:?}",
                self.describe()
            );
        } else {
            assert!(
                result.is_ok(),
                "{path}: expected success: {}: {result:?}",
                self.describe()
            );
        }
    }

    /// The `$set` / `$unset` update that turns the placeholder into `b`.
    fn update_to_b(&self) -> Document {
        let mut update = Document::new();
        if !self.b.is_empty() {
            update.insert("$set", self.b.clone());
        }
        let mut unset = Document::new();
        for field in ["v", "g"] {
            if !self.b.contains_key(field) {
                unset.insert(field, "");
            }
        }
        if !unset.is_empty() {
            update.insert("$unset", unset);
        }
        update
    }
}

fn insert_b<S: Store>(
    case: &Case,
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
) -> Result<(), DbError> {
    db.collection("t")
        .insert_one(Case::with_id(2, &case.b))
        .execute(txn)
        .map(|_| ())
}

fn update_to_b<S: Store>(
    case: &Case,
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
) -> Result<(), DbError> {
    db.collection("t")
        .insert_one(Case::placeholder())
        .execute(txn)?;
    db.collection("t")
        .find(doc! { "_id": 2 })
        .update(case.update_to_b())
        .execute(txn)
        .map(|_| ())
}

fn replace_with_b<S: Store>(
    case: &Case,
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
) -> Result<(), DbError> {
    db.collection("t")
        .insert_one(Case::placeholder())
        .execute(txn)?;
    db.collection("t")
        .find(doc! { "_id": 2 })
        .replace(case.b.clone())
        .execute(txn)
        .map(|_| ())
}

fn upsert_b<S: Store>(
    case: &Case,
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
) -> Result<(), DbError> {
    db.collection("t")
        .upsert_many(vec![Case::with_id(2, &case.b)])
        .execute(txn)
        .map(|_| ())
}

fn upsert_over_placeholder<S: Store>(
    case: &Case,
    db: &Database<S>,
    txn: &DatabaseTransaction<'_, S>,
) -> Result<(), DbError> {
    db.collection("t")
        .insert_one(Case::placeholder())
        .execute(txn)?;
    upsert_b(case, db, txn)
}

/// Run `write` over every case on `make`'s store.
fn check_all<S: Store + Send + Sync + 'static>(make: MakeStore<S>, path: &str, write: &Write<S>) {
    for case in cases() {
        case.check(make, path, write);
    }
}

/// Create the index over both documents already stored.
fn check_backfill<S: Store + Send + Sync + 'static>(make: MakeStore<S>) {
    for case in cases() {
        let (db, _dir) = case.db(make, false);
        let txn = db.begin(false).unwrap();
        db.collection("t")
            .insert_many(vec![Case::with_id(1, &case.a), Case::with_id(2, &case.b)])
            .execute(&txn)
            .unwrap();
        let result = case.create_index(&db, &txn);
        case.assert_outcome("backfill", result);
    }
}

#[test]
fn insert_memory() {
    check_all(memory, "insert", &insert_b);
}

#[test]
fn insert_redb() {
    check_all(redb, "insert", &insert_b);
}

#[test]
fn update_memory() {
    check_all(memory, "update", &update_to_b);
}

#[test]
fn update_redb() {
    check_all(redb, "update", &update_to_b);
}

#[test]
fn replace_memory() {
    check_all(memory, "replace", &replace_with_b);
}

#[test]
fn upsert_memory() {
    check_all(memory, "upsert (insert)", &upsert_b);
    check_all(memory, "upsert (replace)", &upsert_over_placeholder);
}

#[test]
fn backfill_memory() {
    check_backfill(memory);
}

#[test]
fn backfill_redb() {
    check_backfill(redb);
}

/// Freeing a slot works for the null slot too: once the document missing the
/// field gains a value, another document may go without it.
#[test]
fn setting_the_field_frees_the_null_slot() {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let t = db.collection("t");
    t.indexes()
        .create("v", IndexOptions::unique())
        .execute(&txn)
        .unwrap();
    t.insert_one(doc! { "_id": 1 }).execute(&txn).unwrap();
    assert!(matches!(
        t.insert_one(doc! { "_id": 2 }).execute(&txn),
        Err(DbError::UniqueViolation { .. })
    ));
    t.find(doc! { "_id": 1 })
        .update(doc! { "$set": { "v": 1 } })
        .execute(&txn)
        .unwrap();
    t.insert_one(doc! { "_id": 2 }).execute(&txn).unwrap();
    txn.commit().unwrap();
}

/// `sparse` requires `unique`, and shows up in the collection schema.
#[test]
fn sparse_option_is_recorded_and_requires_unique() {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let t = db.collection("t");
    let indexes = t.indexes();
    let not_unique = IndexOptions {
        unique: false,
        sparse: true,
    };
    assert!(matches!(
        indexes.create("x", not_unique).execute(&txn),
        Err(DbError::InvalidDocument(_))
    ));
    indexes
        .create("s", IndexOptions::unique().sparse())
        .execute(&txn)
        .unwrap();
    indexes
        .create("u", IndexOptions::unique())
        .execute(&txn)
        .unwrap();
    let schema = db.collection("t").schema(&txn).unwrap();
    assert_eq!(schema.sparse_indexes, vec!["s".to_string()]);
    let mut unique = schema.unique_indexes.clone();
    unique.sort();
    assert_eq!(unique, vec!["s".to_string(), "u".to_string()]);
}
