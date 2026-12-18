//! Which documents a unique index lets coexist (issue #20): numbers compare as
//! query equality does, a missing field and `null` share one null slot, and a
//! `sparse` index skips a document missing the field (every field, for a
//! compound index) but not an explicit `null` — MongoDB's rules. Each pair runs
//! through every write path: insert, update, replace, upsert and the backfill of
//! a new index over existing documents.

use bson::{Bson, Document, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, DatabaseTransaction, DbError};
use slate_store::MemoryStore;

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
    }
    cases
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
    fn db(&self, indexed: bool) -> Database<MemoryStore> {
        let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
        let txn = db.begin(false).unwrap();
        db.collections().create("t").execute(&txn).unwrap();
        if indexed {
            self.create_index(&db, &txn).unwrap();
        }
        txn.commit().unwrap();
        db
    }

    fn create_index(
        &self,
        db: &Database<MemoryStore>,
        txn: &DatabaseTransaction<'_, MemoryStore>,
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
    fn check(
        &self,
        path: &str,
        write: impl FnOnce(
            &Database<MemoryStore>,
            &DatabaseTransaction<'_, MemoryStore>,
        ) -> Result<(), DbError>,
    ) {
        let db = self.db(true);
        let txn = db.begin(false).unwrap();
        db.collection("t")
            .insert_one(Self::with_id(1, &self.a))
            .execute(&txn)
            .unwrap();
        let result = write(&db, &txn);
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

#[test]
fn insert() {
    for case in cases() {
        case.check("insert", |db, txn| {
            db.collection("t")
                .insert_one(Case::with_id(2, &case.b))
                .execute(txn)
                .map(|_| ())
        });
    }
}

#[test]
fn update() {
    for case in cases() {
        case.check("update", |db, txn| {
            db.collection("t")
                .insert_one(Case::placeholder())
                .execute(txn)?;
            db.collection("t")
                .find(doc! { "_id": 2 })
                .update(case.update_to_b())
                .execute(txn)
                .map(|_| ())
        });
    }
}

#[test]
fn replace() {
    for case in cases() {
        case.check("replace", |db, txn| {
            db.collection("t")
                .insert_one(Case::placeholder())
                .execute(txn)?;
            db.collection("t")
                .find(doc! { "_id": 2 })
                .replace(case.b.clone())
                .execute(txn)
                .map(|_| ())
        });
    }
}

#[test]
fn upsert() {
    for case in cases() {
        case.check("upsert (insert)", |db, txn| {
            db.collection("t")
                .upsert_many(vec![Case::with_id(2, &case.b)])
                .execute(txn)
                .map(|_| ())
        });
        case.check("upsert (replace)", |db, txn| {
            db.collection("t")
                .insert_one(Case::placeholder())
                .execute(txn)?;
            db.collection("t")
                .upsert_many(vec![Case::with_id(2, &case.b)])
                .execute(txn)
                .map(|_| ())
        });
    }
}

#[test]
fn backfill() {
    for case in cases() {
        let db = case.db(false);
        let txn = db.begin(false).unwrap();
        db.collection("t")
            .insert_many(vec![Case::with_id(1, &case.a), Case::with_id(2, &case.b)])
            .execute(&txn)
            .unwrap();
        let result = case.create_index(&db, &txn);
        case.assert_outcome("backfill", result);
    }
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
