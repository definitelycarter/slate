//! Malformed BSON reaching the public API must yield an error, never a panic.
//!
//! `RawDocumentBuf::from_bytes` checks only the outer length header and the
//! trailing nul, so bytes whose *nested* documents, arrays or strings carry a
//! bad length header pass it. These tests build such documents and feed them
//! through insert, find and import.

mod common;
use common::*;

use bson::{RawDocumentBuf, rawdoc};
use slate_db::DbError;
use slate_db::v2::IndexOptions;

/// Byte offset of the value of the first element named `name` (searched as
/// `<type byte><name>\0`) in `bytes`.
fn value_offset(bytes: &[u8], type_byte: u8, name: &str) -> usize {
    let mut needle = vec![type_byte];
    needle.extend_from_slice(name.as_bytes());
    needle.push(0);
    let at = bytes
        .windows(needle.len())
        .position(|w| w == needle.as_slice())
        .unwrap();
    at + needle.len()
}

/// Overwrite the 4-byte little-endian length header at `pos`.
fn set_len(bytes: &mut [u8], pos: usize, len: i32) {
    bytes[pos..pos + 4].copy_from_slice(&len.to_le_bytes());
}

/// A set of documents that pass `RawDocumentBuf::from_bytes` (outer length and
/// trailing nul intact) but are malformed below the top level.
fn malformed_docs() -> Vec<(&'static str, RawDocumentBuf)> {
    let mut out = Vec::new();

    let base = rawdoc! { "_id": "a", "n": { "x": 1_i32, "y": "s" }, "after": 2_i32 };
    for (label, len) in [
        ("nested doc length past end", 10_000),
        ("nested doc length negative", -1),
        ("nested doc length i32::MIN", i32::MIN),
        ("nested doc length too small", 5),
        ("nested doc length under header", 2),
    ] {
        let mut bytes = base.as_bytes().to_vec();
        let at = value_offset(&bytes, 0x03, "n");
        set_len(&mut bytes, at, len);
        out.push((label, RawDocumentBuf::from_bytes(bytes).unwrap()));
    }

    // The malformed field comes before `_id`, so the primary-key lookup has
    // to scan past it.
    let id_last = rawdoc! { "n": { "x": 1_i32 }, "_id": "c" };
    for (label, len) in [
        ("nested doc before _id, length negative", -1),
        ("nested doc before _id, length past end", 10_000),
        ("nested doc before _id, length too small", 5),
    ] {
        let mut bytes = id_last.as_bytes().to_vec();
        let at = value_offset(&bytes, 0x03, "n");
        set_len(&mut bytes, at, len);
        out.push((label, RawDocumentBuf::from_bytes(bytes).unwrap()));
    }

    // Nested string with a bogus length.
    let mut bytes = base.as_bytes().to_vec();
    let at = value_offset(&bytes, 0x02, "y");
    set_len(&mut bytes, at, 10_000);
    out.push((
        "nested string length past end",
        RawDocumentBuf::from_bytes(bytes).unwrap(),
    ));

    // A document inside an array with a bad length header.
    let arr = rawdoc! { "_id": "b", "tags": [{ "x": 1_i32 }, { "x": 2_i32 }] };
    for (label, len) in [
        ("array element doc length past end", 10_000),
        ("array element doc length negative", -7),
    ] {
        let mut bytes = arr.as_bytes().to_vec();
        let at = value_offset(&bytes, 0x03, "0");
        set_len(&mut bytes, at, len);
        out.push((label, RawDocumentBuf::from_bytes(bytes).unwrap()));
    }

    // The array's own length header.
    let mut bytes = arr.as_bytes().to_vec();
    let at = value_offset(&bytes, 0x04, "tags");
    set_len(&mut bytes, at, -1);
    out.push((
        "array length negative",
        RawDocumentBuf::from_bytes(bytes).unwrap(),
    ));

    out
}

/// A malformed *document* (something to store) is `InvalidDocument`.
fn assert_invalid(label: &str, result: Result<impl std::fmt::Debug, DbError>) {
    match result {
        Err(DbError::InvalidDocument(_)) => {}
        other => panic!("{label}: expected InvalidDocument, got {other:?}"),
    }
}

/// A malformed query argument (filter, update, replacement) is rejected as
/// either `InvalidQuery` (it failed to parse as a query) or `InvalidDocument`
/// (it parsed, and the document it would write failed validation).
fn assert_rejected(label: &str, result: Result<impl std::fmt::Debug, DbError>) {
    match result {
        Err(DbError::InvalidQuery(_) | DbError::InvalidDocument(_)) => {}
        other => panic!("{label}: expected InvalidQuery/InvalidDocument, got {other:?}"),
    }
}

#[test]
fn insert_one_malformed_nested_is_error() {
    for (label, doc) in malformed_docs() {
        let (db, _dir) = temp_db();
        create_collection(&db, COLLECTION);
        let txn = db.begin(false).unwrap();
        let result = db.collection(COLLECTION).insert_one(doc).execute(&txn);
        assert_invalid(label, result);
    }
}

#[test]
fn insert_one_malformed_nested_with_indexes_is_error() {
    for (label, doc) in malformed_docs() {
        let (db, _dir) = temp_db();
        create_collection(&db, COLLECTION);
        let txn = db.begin(false).unwrap();
        for field in ["n.x", "tags", "after"] {
            db.collection(COLLECTION)
                .indexes()
                .create(field, IndexOptions::default())
                .execute(&txn)
                .unwrap();
        }
        let result = db.collection(COLLECTION).insert_one(doc).execute(&txn);
        assert_invalid(label, result);
    }
}

#[test]
fn insert_many_malformed_nested_is_error() {
    for (label, doc) in malformed_docs() {
        let (db, _dir) = temp_db();
        create_collection(&db, COLLECTION);
        let txn = db.begin(false).unwrap();
        let result = db
            .collection(COLLECTION)
            .insert_many(vec![rawdoc! { "_id": "ok" }, doc])
            .execute(&txn);
        assert_invalid(label, result);
    }
}

#[test]
fn find_with_malformed_filter_is_error() {
    let (db, _dir) = temp_db();
    create_collection(&db, COLLECTION);
    let txn = db.begin(false).unwrap();
    db.collection(COLLECTION)
        .insert_one(rawdoc! { "_id": "a", "n": { "x": 1_i32 } })
        .execute(&txn)
        .unwrap();
    for (label, filter) in malformed_docs() {
        let result = db
            .collection(COLLECTION)
            .find(filter)
            .iter_raw(&txn)
            .and_then(|it| it.collect::<Result<Vec<_>, _>>());
        assert_rejected(label, result);
    }
}

#[test]
fn find_nested_path_over_valid_docs_still_matches() {
    // Guard against over-eager rejection: well-formed nested data still works.
    let (db, _dir) = temp_db();
    create_collection(&db, COLLECTION);
    let txn = db.begin(false).unwrap();
    db.collection(COLLECTION)
        .insert_one(rawdoc! { "_id": "a", "n": { "x": 1_i32 }, "tags": [{ "x": 2_i32 }] })
        .execute(&txn)
        .unwrap();
    let found = db
        .collection(COLLECTION)
        .find(rawdoc! { "n.x": 1_i32 })
        .iter_raw(&txn)
        .unwrap()
        .count();
    assert_eq!(found, 1);
}

#[test]
fn upsert_and_merge_with_malformed_nested_is_error() {
    for (label, doc) in malformed_docs() {
        let (db, _dir) = temp_db();
        create_collection(&db, COLLECTION);
        let txn = db.begin(false).unwrap();
        db.collection(COLLECTION)
            .indexes()
            .create("n.x", IndexOptions::default())
            .execute(&txn)
            .unwrap();
        let upsert = db
            .collection(COLLECTION)
            .upsert_many(vec![doc.clone()])
            .execute(&txn);
        assert_invalid(label, upsert);
        let merge = db
            .collection(COLLECTION)
            .merge_many(vec![doc])
            .execute(&txn);
        assert_invalid(label, merge);
    }
}

#[test]
fn import_of_dump_with_malformed_nested_doc_is_error() {
    use slate_db::{ExportOptions, ImportOptions, OnCollision};

    // A clean dump of one nested document, then its nested length corrupted.
    let src_dir = tempfile::tempdir().unwrap();
    let (src, _d) = temp_db();
    create_collection(&src, COLLECTION);
    let txn = src.begin(false).unwrap();
    src.collection(COLLECTION)
        .insert_one(rawdoc! { "_id": "a", "n": { "x": 1_i32, "y": "s" } })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    src.export(src_dir.path(), ExportOptions::default())
        .unwrap();

    let stream = std::fs::read_dir(src_dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(&format!("{COLLECTION}.bson")))
        })
        .unwrap();
    let mut bytes = std::fs::read(&stream).unwrap();
    let at = value_offset(&bytes, 0x03, "n");
    set_len(&mut bytes, at, -1);
    std::fs::write(&stream, bytes).unwrap();

    for on_collision in [
        OnCollision::Error,
        OnCollision::Overwrite,
        OnCollision::Skip,
    ] {
        let (dst, _d) = temp_db();
        let result = dst.import(
            src_dir.path(),
            ImportOptions {
                only: None,
                on_collision,
            },
        );
        assert_invalid(&format!("import {on_collision:?}"), result);
    }
}

#[test]
fn replace_and_update_with_malformed_nested_is_error() {
    for (label, doc) in malformed_docs() {
        let (db, _dir) = temp_db();
        create_collection(&db, COLLECTION);
        let txn = db.begin(false).unwrap();
        db.collection(COLLECTION)
            .insert_many(vec![
                rawdoc! { "_id": "a", "n": { "x": 1_i32 } },
                rawdoc! { "_id": "b", "n": { "x": 1_i32 } },
            ])
            .execute(&txn)
            .unwrap();
        let replace = db
            .collection(COLLECTION)
            .find(rawdoc! { "_id": "a" })
            .replace(doc.clone())
            .execute(&txn);
        assert_rejected(label, replace);
        let set = db
            .collection(COLLECTION)
            .find(rawdoc! { "_id": "a" })
            .update(rawdoc! { "$set": { "m": doc } })
            .execute(&txn);
        assert_rejected(label, set);
    }
}

// ── Corrupt records already in storage ─────────────────────────
//
// Writes validate the whole document, so malformed bytes can only be in
// storage through disk corruption or a bug. Reading them must not panic: a
// query either errors or does not match the corrupt record.

mod stored {
    use super::*;
    use slate_db::{DEFAULT_CF, Database, DatabaseBuilder};
    use slate_store::{RedbStore, Store, Transaction};
    use std::path::Path;

    const MARKER: &[u8] = b"corrupt-me";

    fn open(path: &Path) -> Database<RedbStore> {
        DatabaseBuilder::new()
            .open(RedbStore::open(path).unwrap())
            .unwrap()
    }

    /// Create a database with two collections (one with indexes on the
    /// nested path, the array and a field after them) holding one target
    /// document and one healthy neighbour each.
    fn seed(path: &Path) {
        let db = open(path);
        let txn = db.begin(false).unwrap();
        for (name, indexed) in [("plain", false), ("indexed", true)] {
            db.collections().create(name).execute(&txn).unwrap();
            if indexed {
                for field in ["n.x", "tags.[]", "after"] {
                    db.collection(name)
                        .indexes()
                        .create(field, IndexOptions::default())
                        .execute(&txn)
                        .unwrap();
                }
            }
            db.collection(name)
                .insert_many(vec![
                    rawdoc! {
                        "_id": "target",
                        "n": { "x": 1_i32, "y": "corrupt-me" },
                        "tags": ["a", { "k": 2_i32 }],
                        "after": 2_i32,
                    },
                    rawdoc! { "_id": "ok", "n": { "x": 1_i32 }, "tags": ["a"], "after": 2_i32 },
                ])
                .execute(&txn)
                .unwrap();
        }
        txn.commit().unwrap();
    }

    /// Rewrite every stored record containing `MARKER` with `f(bson_bytes)`,
    /// leaving the 1-byte record tag (no TTL here) in front.
    fn corrupt(path: &Path, f: &dyn Fn(&[u8]) -> Vec<u8>) {
        let store = RedbStore::open(path).unwrap();
        let txn = store.begin(false).unwrap();
        let cf = txn.cf(DEFAULT_CF).unwrap();
        let targets: Vec<(Vec<u8>, Vec<u8>)> = txn
            .scan_prefix(&cf, &[])
            .unwrap()
            .map(Result::unwrap)
            .filter(|(_, v)| v.windows(MARKER.len()).any(|w| w == MARKER))
            .collect();
        assert_eq!(targets.len(), 2, "one target per collection");
        for (key, value) in targets {
            let mut rewritten = vec![value[0]];
            rewritten.extend(f(&value[1..]));
            txn.put(&cf, &key, &rewritten).unwrap();
        }
        txn.commit().unwrap();
    }

    /// Run every read and write path over the (possibly corrupt) database.
    /// Errors are fine; panics fail the test. The healthy neighbour must still
    /// be readable by `_id`.
    fn exercise(path: &Path, label: &str) {
        let db = open(path);
        for name in ["plain", "indexed"] {
            let coll = db.collection(name);
            let txn = db.begin(true).unwrap();
            for filter in [
                rawdoc! {},
                rawdoc! { "_id": "target" },
                rawdoc! { "n.x": 1_i32 },
                rawdoc! { "n.y": "corrupt-me" },
                rawdoc! { "tags": "a" },
                rawdoc! { "tags.k": 2_i32 },
                rawdoc! { "after": 2_i32 },
                rawdoc! { "after": { "$gt": 0_i32 } },
            ] {
                let _ = coll
                    .find(filter)
                    .iter_raw(&txn)
                    .map(|it| it.collect::<Vec<_>>());
            }
            let ok = coll
                .find(rawdoc! { "_id": "ok" })
                .iter_raw(&txn)
                .unwrap()
                .count();
            assert_eq!(ok, 1, "{label}/{name}: healthy neighbour lost");
            drop(txn);

            let txn = db.begin(false).unwrap();
            let _ = coll
                .find(rawdoc! { "after": 2_i32 })
                .update(rawdoc! { "$set": { "z": 1_i32 } })
                .execute(&txn);
            let _ = coll
                .find(rawdoc! { "_id": "target" })
                .replace(rawdoc! { "_id": "target", "n": { "x": 3_i32 } })
                .execute(&txn);
            let _ = coll
                .merge_many(vec![rawdoc! { "_id": "target", "after": 5_i32 }])
                .execute(&txn);
            let _ = coll
                .upsert_many(vec![rawdoc! { "_id": "target", "after": 6_i32 }])
                .execute(&txn);
            let _ = coll
                .find(rawdoc! { "_id": "target" })
                .delete()
                .execute(&txn);
            drop(txn);
        }
        let _ = db.export(
            tempfile::tempdir().unwrap().path(),
            slate_db::ExportOptions::default(),
        );
    }

    fn round(label: &str, f: &dyn Fn(&[u8]) -> Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.redb");
        seed(&path);
        corrupt(&path, f);
        exercise(&path, label);
    }

    #[test]
    fn nested_length_headers() {
        for len in [i32::MIN, -1, 5, 10_000] {
            round(&format!("n len {len}"), &|bson| {
                let mut b = bson.to_vec();
                let at = value_offset(&b, 0x03, "n");
                set_len(&mut b, at, len);
                b
            });
            round(&format!("tags len {len}"), &|bson| {
                let mut b = bson.to_vec();
                let at = value_offset(&b, 0x04, "tags");
                set_len(&mut b, at, len);
                b
            });
            round(&format!("outer len {len}"), &|bson| {
                let mut b = bson.to_vec();
                set_len(&mut b, 0, len);
                b
            });
        }
    }

    #[test]
    fn every_truncation() {
        let len = rawdoc! {
            "_id": "target",
            "n": { "x": 1_i32, "y": "corrupt-me" },
            "tags": ["a", { "k": 2_i32 }],
            "after": 2_i32,
        }
        .as_bytes()
        .len();
        // Every 7th offset keeps the redb reopen count (and runtime) down while
        // still cutting inside each header, name and value.
        for cut in (0..len).step_by(7) {
            round(&format!("cut {cut}"), &|bson| bson[..cut].to_vec());
        }
    }
}
