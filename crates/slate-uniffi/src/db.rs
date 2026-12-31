use std::sync::Arc;

use bson::RawDocumentBuf;
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, DatabaseTransaction, DbError, FindOptions};

use crate::error::SlateError;

fn parse_doc(bytes: Vec<u8>) -> Result<RawDocumentBuf, SlateError> {
    RawDocumentBuf::from_bytes(bytes).map_err(|e| SlateError::Serialization {
        message: e.to_string(),
    })
}

fn parse_docs(docs: Vec<Vec<u8>>) -> Result<Vec<RawDocumentBuf>, SlateError> {
    docs.into_iter().map(parse_doc).collect()
}

// --- Feature-gated store imports and type alias ---

#[cfg(feature = "memory")]
type StoreImpl = slate_store::MemoryStore;

#[cfg(feature = "redb")]
type StoreImpl = slate_store::RedbStore;

#[cfg(feature = "rocksdb")]
type StoreImpl = slate_store::RocksStore;

type Db = Database<StoreImpl>;
type Txn<'a> = DatabaseTransaction<'a, StoreImpl>;

// --- SlateDatabase ---

#[derive(uniffi::Object)]
pub struct SlateDatabase {
    db: Db,
}

// Auto-commit helpers (mirrors session.rs pattern)
impl SlateDatabase {
    fn read<F, R>(&self, f: F) -> Result<R, SlateError>
    where
        F: FnOnce(&mut Txn<'_>) -> Result<R, DbError>,
    {
        let mut txn = self.db.begin(true).map_err(SlateError::from)?;
        let result = f(&mut txn).map_err(SlateError::from)?;
        Ok(result)
    }

    fn write<F, R>(&self, f: F) -> Result<R, SlateError>
    where
        F: FnOnce(&mut Txn<'_>) -> Result<R, DbError>,
    {
        let mut txn = self.db.begin(false).map_err(SlateError::from)?;
        let result = f(&mut txn).map_err(SlateError::from)?;
        txn.commit().map_err(SlateError::from)?;
        Ok(result)
    }

    fn parse_options(options: Option<Vec<u8>>) -> Result<FindOptions, SlateError> {
        match options {
            Some(bytes) => {
                let invalid = |message| SlateError::InvalidQuery { message };
                let raw =
                    bson::RawDocument::from_bytes(&bytes).map_err(|e| invalid(e.to_string()))?;
                // Deserializing recurses, even through fields it ignores.
                slate_rawbson::check_depth(raw)
                    .map_err(|e| invalid(format!("find options are {e}")))?;
                bson::deserialize_from_slice(&bytes).map_err(|e| invalid(e.to_string()))
            }
            None => Ok(FindOptions::default()),
        }
    }
}

#[cfg(feature = "memory")]
#[uniffi::export]
impl SlateDatabase {
    /// Open an in-memory database. Throws like [`open`](Self::open) rather
    /// than aborting the host app if the database cannot be initialised.
    #[uniffi::constructor]
    pub fn memory() -> Result<Arc<Self>, SlateError> {
        let store = slate_store::MemoryStore::new();
        let db = DatabaseBuilder::new()
            .open(store)
            .map_err(SlateError::from)?;
        Ok(Arc::new(Self { db }))
    }
}

#[cfg(any(feature = "redb", feature = "rocksdb"))]
#[uniffi::export]
impl SlateDatabase {
    #[uniffi::constructor]
    pub fn open(path: String) -> Result<Arc<Self>, SlateError> {
        let store =
            StoreImpl::open(std::path::Path::new(&path)).map_err(|e| SlateError::Store {
                message: e.to_string(),
            })?;
        let db = DatabaseBuilder::new()
            .open(store)
            .map_err(SlateError::from)?;
        Ok(Arc::new(Self { db }))
    }
}

#[uniffi::export]
impl SlateDatabase {
    // --- Insert ---

    pub fn insert_one(&self, collection: String, doc: Vec<u8>) -> Result<u64, SlateError> {
        let doc = parse_doc(doc)?;
        self.write(|txn| {
            let affected = self
                .db
                .collection(&collection)
                .insert_one(doc)
                .execute(txn)?
                .affected;
            Ok(affected)
        })
    }

    pub fn insert_many(&self, collection: String, docs: Vec<Vec<u8>>) -> Result<u64, SlateError> {
        let docs = parse_docs(docs)?;
        self.write(|txn| {
            let affected = self
                .db
                .collection(&collection)
                .insert_many(docs)
                .execute(txn)?
                .affected;
            Ok(affected)
        })
    }

    // --- Query ---

    pub fn find(
        &self,
        collection: String,
        filter: Vec<u8>,
        options: Option<Vec<u8>>,
    ) -> Result<Vec<Vec<u8>>, SlateError> {
        let filter = parse_doc(filter)?;
        let options = Self::parse_options(options)?;
        self.read(|txn| {
            let coll = self.db.collection(&collection);
            let mut builder = coll.find(filter);
            for sort in options.sort {
                builder = builder.sort(&sort.field, sort.direction);
            }
            if let Some(skip) = options.skip {
                builder = builder.offset(skip);
            }
            if let Some(take) = options.take {
                builder = builder.limit(take);
            }
            if let Some(columns) = options.columns {
                builder = builder.project(columns);
            }
            let results: Vec<Vec<u8>> = builder
                .iter_raw(txn)?
                .map(|r| r.map(|doc| doc.into_bytes()))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(results)
        })
    }

    pub fn find_one(
        &self,
        collection: String,
        filter: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, SlateError> {
        let filter = parse_doc(filter)?;
        self.read(|txn| {
            let raw = self
                .db
                .collection(&collection)
                .find(filter)
                .iter_raw(txn)?
                .next()
                .transpose()?;
            Ok(raw.map(|r| r.into_bytes()))
        })
    }

    // --- Update ---

    pub fn update_one(
        &self,
        collection: String,
        filter: Vec<u8>,
        update: Vec<u8>,
    ) -> Result<u64, SlateError> {
        let filter = parse_doc(filter)?;
        let update = parse_doc(update)?;
        self.write(|txn| {
            let affected = self
                .db
                .collection(&collection)
                .find(filter)
                .update(update)
                .one()
                .execute(txn)?
                .affected;
            Ok(affected)
        })
    }

    pub fn update_many(
        &self,
        collection: String,
        filter: Vec<u8>,
        update: Vec<u8>,
    ) -> Result<u64, SlateError> {
        let filter = parse_doc(filter)?;
        let update = parse_doc(update)?;
        self.write(|txn| {
            let affected = self
                .db
                .collection(&collection)
                .find(filter)
                .update(update)
                .execute(txn)?
                .affected;
            Ok(affected)
        })
    }

    pub fn replace_one(
        &self,
        collection: String,
        filter: Vec<u8>,
        replacement: Vec<u8>,
    ) -> Result<u64, SlateError> {
        let filter = parse_doc(filter)?;
        let replacement = parse_doc(replacement)?;
        self.write(|txn| {
            let affected = self
                .db
                .collection(&collection)
                .find(filter)
                .replace(replacement)
                .execute(txn)?
                .affected;
            Ok(affected)
        })
    }

    // --- Delete ---

    pub fn delete_one(&self, collection: String, filter: Vec<u8>) -> Result<u64, SlateError> {
        let filter = parse_doc(filter)?;
        self.write(|txn| {
            let affected = self
                .db
                .collection(&collection)
                .find(filter)
                .delete()
                .one()
                .execute(txn)?
                .affected;
            Ok(affected)
        })
    }

    pub fn delete_many(&self, collection: String, filter: Vec<u8>) -> Result<u64, SlateError> {
        let filter = parse_doc(filter)?;
        self.write(|txn| {
            let affected = self
                .db
                .collection(&collection)
                .find(filter)
                .delete()
                .execute(txn)?
                .affected;
            Ok(affected)
        })
    }

    // --- Count ---

    pub fn count(&self, collection: String, filter: Option<Vec<u8>>) -> Result<u64, SlateError> {
        let filter = match filter {
            Some(bytes) => parse_doc(bytes)?,
            None => bson::rawdoc! {},
        };
        self.read(|txn| {
            let count = self
                .db
                .collection(&collection)
                .find(filter)
                .iter_raw(txn)?
                .count();
            Ok(count as u64)
        })
    }

    // --- Bulk ---

    pub fn upsert_many(&self, collection: String, docs: Vec<Vec<u8>>) -> Result<u64, SlateError> {
        let docs = parse_docs(docs)?;
        self.write(|txn| {
            let affected = self
                .db
                .collection(&collection)
                .upsert_many(docs)
                .execute(txn)?
                .affected;
            Ok(affected)
        })
    }

    pub fn merge_many(&self, collection: String, docs: Vec<Vec<u8>>) -> Result<u64, SlateError> {
        let docs = parse_docs(docs)?;
        self.write(|txn| {
            let affected = self
                .db
                .collection(&collection)
                .merge_many(docs)
                .execute(txn)?
                .affected;
            Ok(affected)
        })
    }

    // --- Collections ---

    pub fn create_collection(&self, name: String, indexes: Vec<String>) -> Result<(), SlateError> {
        self.write(|txn| {
            self.db.collections().create(&name).execute(txn)?;
            let coll = self.db.collection(&name);
            for field in &indexes {
                coll.indexes()
                    .create(field.as_str(), IndexOptions::default())
                    .execute(txn)?;
            }
            Ok(())
        })
    }

    pub fn drop_collection(&self, collection: String) -> Result<(), SlateError> {
        self.write(|txn| {
            self.db.collections().remove(&collection).execute(txn)?;
            Ok(())
        })
    }

    pub fn list_collections(&self) -> Result<Vec<String>, SlateError> {
        self.read(|txn| {
            // v2: no global list (collections().list() is cf-scoped); keep flat
            let collections = txn.list_collections()?;
            Ok(collections.into_iter().map(|(_, name)| name).collect())
        })
    }

    // --- Indexes ---

    pub fn create_index(&self, collection: String, field: String) -> Result<(), SlateError> {
        self.write(|txn| {
            self.db
                .collection(&collection)
                .indexes()
                .create(field.as_str(), IndexOptions::default())
                .execute(txn)?;
            Ok(())
        })
    }

    pub fn drop_index(&self, collection: String, field: String) -> Result<(), SlateError> {
        self.write(|txn| {
            self.db
                .collection(&collection)
                .indexes()
                .remove(field.as_str())
                .execute(txn)?;
            Ok(())
        })
    }

    pub fn list_indexes(&self, collection: String) -> Result<Vec<String>, SlateError> {
        self.read(|txn| {
            let indexes = self.db.collection(&collection).indexes().list(txn)?;
            Ok(indexes)
        })
    }
}

#[cfg(all(test, feature = "memory"))]
mod tests {
    use super::*;
    use bson::rawdoc;

    /// `{ "_id": "a", "n": { "x": 1 }, "after": 2 }` with `n`'s length header
    /// replaced by `len`. The outer header and trailing nul stay valid, so
    /// `RawDocumentBuf::from_bytes` (and so `parse_doc`) accepts it.
    fn nested_len(len: i32) -> Vec<u8> {
        let mut bytes = rawdoc! { "_id": "a", "n": { "x": 1_i32 }, "after": 2_i32 }.into_bytes();
        let needle = b"\x03n\x00";
        let at = bytes
            .windows(needle.len())
            .position(|w| w == needle)
            .unwrap()
            + needle.len();
        bytes[at..at + 4].copy_from_slice(&len.to_le_bytes());
        bytes
    }

    fn db_with_index() -> Arc<SlateDatabase> {
        let db = SlateDatabase::memory().unwrap();
        db.create_collection("c".into(), vec!["n.x".into()])
            .unwrap();
        db.insert_one(
            "c".into(),
            rawdoc! { "_id": "ok", "n": { "x": 1_i32 } }.into_bytes(),
        )
        .unwrap();
        db
    }

    const LENS: [i32; 6] = [i32::MIN, -1, 2, 5, 10_000, i32::MAX];

    #[test]
    fn memory_opens() {
        assert!(SlateDatabase::memory().is_ok());
    }

    #[test]
    fn insert_one_malformed_nested_throws() {
        let db = db_with_index();
        for len in LENS {
            let err = db.insert_one("c".into(), nested_len(len)).unwrap_err();
            assert!(
                matches!(err, SlateError::Serialization { .. }),
                "len {len}: {err:?}"
            );
        }
    }

    #[test]
    fn insert_many_malformed_nested_throws() {
        let db = db_with_index();
        for len in LENS {
            let good = rawdoc! { "_id": "b" }.into_bytes();
            assert!(db
                .insert_many("c".into(), vec![good, nested_len(len)])
                .is_err());
        }
        // Nothing from the failed batches was committed.
        let all = db.find("c".into(), rawdoc! {}.into_bytes(), None).unwrap();
        assert_eq!(all.len(), 1);
    }

    #[test]
    fn find_with_malformed_nested_filter_throws() {
        let db = db_with_index();
        for len in LENS {
            let err = db.find("c".into(), nested_len(len), None).unwrap_err();
            assert!(
                matches!(err, SlateError::InvalidQuery { .. }),
                "len {len}: {err:?}"
            );
            assert!(db.find_one("c".into(), nested_len(len)).is_err());
        }
    }

    /// A document nested `levels` levels.
    fn nested(levels: i32) -> Vec<u8> {
        let mut bytes = Vec::new();
        for inner in (1..levels).rev() {
            bytes.extend((5 + 8 * inner).to_le_bytes());
            bytes.extend(*b"\x03a\0");
        }
        bytes.extend(5_i32.to_le_bytes());
        bytes.extend((0..levels).map(|_| 0));
        bytes
    }

    #[test]
    fn too_deep_input_throws() {
        let db = db_with_index();
        db.insert_one("c".into(), nested(100)).unwrap();
        for levels in [101, 20_000] {
            let err = db.insert_one("c".into(), nested(levels)).unwrap_err();
            assert!(matches!(err, SlateError::Serialization { .. }), "{err:?}");
            // Options are deserialized, which recurses even into unknown fields.
            let all = rawdoc! {}.into_bytes();
            let err = db.find("c".into(), all, Some(nested(levels))).unwrap_err();
            assert!(matches!(err, SlateError::InvalidQuery { .. }), "{err:?}");
        }
    }

    #[test]
    fn arbitrary_bytes_never_panic() {
        // Every truncation of a valid document, and of the nested-corrupt
        // ones, through each entry point that takes raw bytes.
        let db = db_with_index();
        let valid =
            rawdoc! { "_id": "z", "n": { "x": 1_i32 }, "t": ["a", { "k": 1_i32 }] }.into_bytes();
        let mut inputs = Vec::new();
        for cut in 0..=valid.len() {
            inputs.push(valid[..cut].to_vec());
        }
        inputs.extend(LENS.map(nested_len));
        for bytes in inputs {
            let _ = db.insert_one("c".into(), bytes.clone());
            let _ = db.find("c".into(), bytes.clone(), None);
            let _ = db.find_one("c".into(), bytes.clone());
            let _ = db.count("c".into(), Some(bytes));
        }
    }
}
