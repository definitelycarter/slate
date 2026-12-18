#![cfg(feature = "redb")]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use slate_store::{BackupStore, Durability, RedbStore, Store, StoreError, Transaction};

fn temp_store() -> (RedbStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.redb");
    let store = RedbStore::open(&path).unwrap();
    store.create_cf("test").unwrap();
    (store, dir)
}

const CF: &str = "test";

#[test]
fn put_and_get() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"key1", b"value1").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.get(&cf, b"key1").unwrap().unwrap();
    assert_eq!(&*result, b"value1");
}

#[test]
fn get_missing_key_returns_none() {
    let (store, _dir) = temp_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.get(&cf, b"nonexistent").unwrap();
    assert!(result.is_none());
}

#[test]
fn put_and_delete() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"key1", b"value1").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.delete(&cf, b"key1").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.get(&cf, b"key1").unwrap();
    assert!(result.is_none());
}

#[test]
fn put_batch() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put_batch(
        &cf,
        &[
            (b"accounts:1:email" as &[u8], b"a@test.com" as &[u8]),
            (b"accounts:1:name", b"Alice"),
            (b"accounts:1:status", b"active"),
        ],
    )
    .unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(
        &*txn.get(&cf, b"accounts:1:email").unwrap().unwrap(),
        b"a@test.com"
    );
    assert_eq!(
        &*txn.get(&cf, b"accounts:1:name").unwrap().unwrap(),
        b"Alice"
    );
    assert_eq!(
        &*txn.get(&cf, b"accounts:1:status").unwrap().unwrap(),
        b"active"
    );
}

#[test]
fn scan_prefix_returns_matching_pairs() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"accounts:1:email", b"a@test.com").unwrap();
    txn.put(&cf, b"accounts:1:name", b"Alice").unwrap();
    txn.put(&cf, b"accounts:2:email", b"b@test.com").unwrap();
    txn.put(&cf, b"other:1:foo", b"bar").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let entries: Vec<_> = txn
        .scan_prefix(&cf, b"accounts:1:")
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(entries.len(), 2);
    assert_eq!(&*entries[0].0, b"accounts:1:email");
    assert_eq!(&*entries[0].1, b"a@test.com");
    assert_eq!(&*entries[1].0, b"accounts:1:name");
    assert_eq!(&*entries[1].1, b"Alice");
}

#[test]
fn scan_prefix_no_matches() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"accounts:1:email", b"a@test.com").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let entries: Vec<_> = txn
        .scan_prefix(&cf, b"contacts:")
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(entries.is_empty());
}

#[test]
fn scan_prefix_broader() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"accounts:1:email", b"a@test.com").unwrap();
    txn.put(&cf, b"accounts:1:name", b"Alice").unwrap();
    txn.put(&cf, b"accounts:2:email", b"b@test.com").unwrap();
    txn.put(&cf, b"accounts:2:name", b"Bob").unwrap();
    txn.put(&cf, b"other:1:foo", b"bar").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let entries: Vec<_> = txn
        .scan_prefix(&cf, b"accounts:")
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(entries.len(), 4);
}

#[test]
fn scan_prefix_rev_returns_reverse_order() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"accounts:1:email", b"a@test.com").unwrap();
    txn.put(&cf, b"accounts:1:name", b"Alice").unwrap();
    txn.put(&cf, b"accounts:2:email", b"b@test.com").unwrap();
    txn.put(&cf, b"other:1:foo", b"bar").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let entries: Vec<_> = txn
        .scan_prefix_rev(&cf, b"accounts:1:")
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(entries.len(), 2);
    // Reverse order: name before email
    assert_eq!(&*entries[0].0, b"accounts:1:name");
    assert_eq!(&*entries[0].1, b"Alice");
    assert_eq!(&*entries[1].0, b"accounts:1:email");
    assert_eq!(&*entries[1].1, b"a@test.com");
}

#[test]
fn scan_prefix_rev_no_matches() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"accounts:1:email", b"a@test.com").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let entries: Vec<_> = txn
        .scan_prefix_rev(&cf, b"contacts:")
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(entries.is_empty());
}

// ── scan_range ──────────────────────────────────────────────

fn seeded_range_store() -> (RedbStore, tempfile::TempDir) {
    let (store, dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    // Out-of-range keys on both sides to prove the bounds clamp the scan.
    txn.put(&cf, b"j:z", b"0").unwrap();
    txn.put(&cf, b"k:a", b"1").unwrap();
    txn.put(&cf, b"k:b", b"2").unwrap();
    txn.put(&cf, b"k:c", b"3").unwrap();
    txn.put(&cf, b"k:d", b"4").unwrap();
    txn.put(&cf, b"k:e", b"5").unwrap();
    txn.put(&cf, b"l:a", b"6").unwrap();
    txn.commit().unwrap();
    (store, dir)
}

#[test]
fn scan_range_half_open() {
    // [k:b, k:d) → k:b, k:c (k:d excluded).
    let (store, _dir) = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let keys: Vec<_> = txn
        .scan_range(&cf, b"k:b".to_vec()..b"k:d".to_vec(), false)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(keys, vec![b"k:b".to_vec(), b"k:c".to_vec()]);
}

#[test]
fn scan_range_inclusive_end() {
    // [k:b, k:d] → k:b, k:c, k:d (k:d included).
    let (store, _dir) = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let keys: Vec<_> = txn
        .scan_range(&cf, b"k:b".to_vec()..=b"k:d".to_vec(), false)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(
        keys,
        vec![b"k:b".to_vec(), b"k:c".to_vec(), b"k:d".to_vec()]
    );
}

#[test]
fn scan_range_unbounded_start() {
    // k:c.. → k:c, k:d, k:e, l:a (start inclusive, no upper bound).
    let (store, _dir) = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let keys: Vec<_> = txn
        .scan_range(&cf, b"k:c".to_vec().., false)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(
        keys,
        vec![
            b"k:c".to_vec(),
            b"k:d".to_vec(),
            b"k:e".to_vec(),
            b"l:a".to_vec(),
        ]
    );
}

#[test]
fn scan_range_unbounded_end() {
    // ..k:c → j:z, k:a, k:b (end exclusive, no lower bound).
    let (store, _dir) = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let keys: Vec<_> = txn
        .scan_range(&cf, ..b"k:c".to_vec(), false)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(
        keys,
        vec![b"j:z".to_vec(), b"k:a".to_vec(), b"k:b".to_vec()]
    );
}

#[test]
fn scan_range_full() {
    // .. → every key, ascending (including the out-of-`k:` sentinels).
    let (store, _dir) = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let keys: Vec<_> = txn
        .scan_range(&cf, .., false)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(
        keys,
        vec![
            b"j:z".to_vec(),
            b"k:a".to_vec(),
            b"k:b".to_vec(),
            b"k:c".to_vec(),
            b"k:d".to_vec(),
            b"k:e".to_vec(),
            b"l:a".to_vec(),
        ]
    );
}

#[test]
fn scan_range_reverse_descending() {
    // [k:b, k:e) reversed → k:d, k:c, k:b (same set, descending).
    let (store, _dir) = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let keys: Vec<_> = txn
        .scan_range(&cf, b"k:b".to_vec()..b"k:e".to_vec(), true)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(
        keys,
        vec![b"k:d".to_vec(), b"k:c".to_vec(), b"k:b".to_vec()]
    );
}

#[test]
fn scan_range_reverse_inclusive_end() {
    // [k:b, k:d] reversed → k:d, k:c, k:b (inclusive end is the first yielded).
    let (store, _dir) = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let keys: Vec<_> = txn
        .scan_range(&cf, b"k:b".to_vec()..=b"k:d".to_vec(), true)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(
        keys,
        vec![b"k:d".to_vec(), b"k:c".to_vec(), b"k:b".to_vec()]
    );
}

#[test]
fn scan_range_empty_range() {
    let (store, _dir) = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    // start == end → nothing, both directions.
    let entries: Vec<_> = txn
        .scan_range(&cf, b"k:b".to_vec()..b"k:b".to_vec(), false)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(entries.is_empty());
    let entries_rev: Vec<_> = txn
        .scan_range(&cf, b"k:b".to_vec()..b"k:b".to_vec(), true)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(entries_rev.is_empty());
}

#[test]
fn scan_range_covers_no_keys() {
    let (store, _dir) = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    // Range past all keys.
    let entries: Vec<_> = txn
        .scan_range(&cf, b"m:x".to_vec()..b"m:z".to_vec(), false)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(entries.is_empty());
}

#[test]
fn scan_range_write_path_sees_own_writes() {
    // Exercise the eager write-path collection (collect_range_write): scan a
    // range over uncommitted writes within an open write transaction.
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"k:a", b"1").unwrap();
    txn.put(&cf, b"k:b", b"2").unwrap();
    txn.put(&cf, b"k:c", b"3").unwrap();
    txn.put(&cf, b"k:d", b"4").unwrap();
    txn.put(&cf, b"k:e", b"5").unwrap();

    // [k:b, k:d) → k:b, k:c (k:d excluded), ascending.
    let keys: Vec<_> = txn
        .scan_range(&cf, b"k:b".to_vec()..b"k:d".to_vec(), false)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(keys, vec![b"k:b".to_vec(), b"k:c".to_vec()]);

    // Same range, reverse.
    let keys_rev: Vec<_> = txn
        .scan_range(&cf, b"k:b".to_vec()..b"k:d".to_vec(), true)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(keys_rev, vec![b"k:c".to_vec(), b"k:b".to_vec()]);

    // Inclusive end on the write path: [k:b, k:d] → k:b, k:c, k:d.
    let keys_incl: Vec<_> = txn
        .scan_range(&cf, b"k:b".to_vec()..=b"k:d".to_vec(), false)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(
        keys_incl,
        vec![b"k:b".to_vec(), b"k:c".to_vec(), b"k:d".to_vec()]
    );
}

#[test]
fn read_only_rejects_put() {
    let (store, _dir) = temp_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.put(&cf, b"key1", b"value1");
    assert!(result.is_err());
}

#[test]
fn read_only_rejects_put_batch() {
    let (store, _dir) = temp_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.put_batch(&cf, &[(b"key1" as &[u8], b"value1" as &[u8])]);
    assert!(result.is_err());
}

#[test]
fn read_only_rejects_delete() {
    let (store, _dir) = temp_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.delete(&cf, b"key1");
    assert!(result.is_err());
}

#[test]
fn read_own_writes() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"key1", b"value1").unwrap();

    // Should see the write through the same CF handle.
    let result = txn.get(&cf, b"key1").unwrap();
    assert!(result.is_some(), "transaction should read its own writes");
    assert_eq!(&*result.unwrap(), b"value1");
}

#[test]
fn read_own_writes_scan() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"prefix:a", b"1").unwrap();
    txn.put(&cf, b"prefix:b", b"2").unwrap();

    // Scan should see uncommitted writes.
    let entries: Vec<_> = txn
        .scan_prefix(&cf, b"prefix:")
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(entries.len(), 2, "scan should see own writes");
}

#[test]
fn overwrite_key() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"key1", b"old").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"key1", b"new").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.get(&cf, b"key1").unwrap().unwrap();
    assert_eq!(&*result, b"new");
}

#[test]
fn rollback_discards_writes() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"key1", b"value1").unwrap();
    txn.rollback().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.get(&cf, b"key1").unwrap();
    assert!(result.is_none());
}

#[test]
fn rollback_does_not_affect_committed_data() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"key1", b"value1").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"key2", b"value2").unwrap();
    txn.delete(&cf, b"key1").unwrap();
    txn.rollback().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert!(txn.get(&cf, b"key1").unwrap().is_some());
    assert!(txn.get(&cf, b"key2").unwrap().is_none());
}

#[test]
fn empty_value() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"index:key", b"").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.get(&cf, b"index:key").unwrap().unwrap();
    assert_eq!(&*result, b"");
}

// --- Column family tests ---

#[test]
fn create_and_use_cf() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.redb");
    let store = RedbStore::open(&path).unwrap();
    store.create_cf("accounts").unwrap();

    let txn = store.begin(false).unwrap();
    let cf = txn.cf("accounts").unwrap();
    txn.put(&cf, b"key1", b"value1").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf("accounts").unwrap();
    let result = txn.get(&cf, b"key1").unwrap().unwrap();
    assert_eq!(&*result, b"value1");
}

#[test]
fn cf_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.redb");
    let store = RedbStore::open(&path).unwrap();
    store.create_cf("cf_a").unwrap();
    store.create_cf("cf_b").unwrap();

    let txn = store.begin(false).unwrap();
    let cf_a = txn.cf("cf_a").unwrap();
    let cf_b = txn.cf("cf_b").unwrap();
    txn.put(&cf_a, b"key1", b"value_a").unwrap();
    txn.put(&cf_b, b"key1", b"value_b").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf_a = txn.cf("cf_a").unwrap();
    let cf_b = txn.cf("cf_b").unwrap();
    assert_eq!(&*txn.get(&cf_a, b"key1").unwrap().unwrap(), b"value_a");
    assert_eq!(&*txn.get(&cf_b, b"key1").unwrap().unwrap(), b"value_b");
}

#[test]
fn get_on_missing_cf_returns_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.redb");
    let store = RedbStore::open(&path).unwrap();

    let txn = store.begin(true).unwrap();
    let result = txn.cf("nonexistent");
    assert!(result.is_err());
}

#[test]
fn drop_cf_removes_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.redb");
    let store = RedbStore::open(&path).unwrap();
    store.create_cf("temp").unwrap();

    let txn = store.begin(false).unwrap();
    let cf = txn.cf("temp").unwrap();
    txn.put(&cf, b"key1", b"value1").unwrap();
    txn.commit().unwrap();

    store.drop_cf("temp").unwrap();

    let txn = store.begin(true).unwrap();
    let result = txn.cf("temp");
    assert!(result.is_err()); // CF no longer exists
}

#[test]
fn delete_range_clears_matching_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.redb");
    let store = RedbStore::open(&path).unwrap();
    store.create_cf("data").unwrap();

    let txn = store.begin(false).unwrap();
    let cf = txn.cf("data").unwrap();
    txn.put(&cf, b"a", b"1").unwrap();
    txn.put(&cf, b"b", b"2").unwrap();
    txn.put(&cf, b"c", b"3").unwrap();
    txn.put(&cf, b"d", b"4").unwrap();
    txn.put(&cf, b"e", b"5").unwrap();
    txn.commit().unwrap();

    // Delete range [b, d) — should remove b and c
    store
        .delete_range("data", b"b".to_vec()..b"d".to_vec())
        .unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf("data").unwrap();
    assert!(txn.get(&cf, b"a").unwrap().is_some());
    assert!(txn.get(&cf, b"b").unwrap().is_none());
    assert!(txn.get(&cf, b"c").unwrap().is_none());
    assert!(txn.get(&cf, b"d").unwrap().is_some());
    assert!(txn.get(&cf, b"e").unwrap().is_some());
}

#[test]
fn delete_range_unbounded_clears_all() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.redb");
    let store = RedbStore::open(&path).unwrap();
    store.create_cf("cache").unwrap();

    let txn = store.begin(false).unwrap();
    let cf = txn.cf("cache").unwrap();
    txn.put(&cf, b"x", b"1").unwrap();
    txn.put(&cf, b"y", b"2").unwrap();
    txn.put(&cf, b"z", b"3").unwrap();
    txn.commit().unwrap();

    store.delete_range("cache", ..).unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf("cache").unwrap();
    assert!(txn.get(&cf, b"x").unwrap().is_none());
    assert!(txn.get(&cf, b"y").unwrap().is_none());
    assert!(txn.get(&cf, b"z").unwrap().is_none());
}

#[test]
fn delete_range_inclusive_end() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.redb");
    let store = RedbStore::open(&path).unwrap();
    store.create_cf("data").unwrap();

    let txn = store.begin(false).unwrap();
    let cf = txn.cf("data").unwrap();
    txn.put(&cf, b"a", b"1").unwrap();
    txn.put(&cf, b"b", b"2").unwrap();
    txn.put(&cf, b"c", b"3").unwrap();
    txn.commit().unwrap();

    // Delete range [a, b] inclusive — should remove a and b
    store
        .delete_range("data", b"a".to_vec()..=b"b".to_vec())
        .unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf("data").unwrap();
    assert!(txn.get(&cf, b"a").unwrap().is_none());
    assert!(txn.get(&cf, b"b").unwrap().is_none());
    assert!(txn.get(&cf, b"c").unwrap().is_some());
}

#[test]
fn cfs_persist_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.redb");

    {
        let store = RedbStore::open(&path).unwrap();
        store.create_cf("persistent").unwrap();
        let txn = store.begin(false).unwrap();
        let cf = txn.cf("persistent").unwrap();
        txn.put(&cf, b"key", b"value").unwrap();
        txn.commit().unwrap();
    }

    // Reopen — CF and data should still be there
    let store = RedbStore::open(&path).unwrap();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf("persistent").unwrap();
    let result = txn.get(&cf, b"key").unwrap().unwrap();
    assert_eq!(&*result, b"value");
}

#[test]
fn multi_get_returns_matching_values() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"k1", b"v1").unwrap();
    txn.put(&cf, b"k2", b"v2").unwrap();
    txn.put(&cf, b"k3", b"v3").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let keys: Vec<&[u8]> = vec![b"k1", b"k2", b"missing", b"k3"];
    let results = txn.multi_get(&cf, &keys).unwrap();
    assert_eq!(results.len(), 4);
    assert_eq!(&**results[0].as_ref().unwrap(), b"v1");
    assert_eq!(&**results[1].as_ref().unwrap(), b"v2");
    assert!(results[2].is_none());
    assert_eq!(&**results[3].as_ref().unwrap(), b"v3");
}

// ── Backup ──────────────────────────────────────────────────

#[test]
fn backup_and_restore() {
    let (store, _dir) = temp_store();

    // Write some data
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"name", b"Alice").unwrap();
    txn.put(&cf, b"score", b"100").unwrap();
    txn.commit().unwrap();

    // Backup to a new file
    let backup_dir = tempfile::tempdir().unwrap();
    let backup_path = backup_dir.path().join("backup.redb");
    store.backup(&backup_path).unwrap();

    // Open the backup as a new store and verify data
    let restored = RedbStore::open(&backup_path).unwrap();
    let txn = restored.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(&*txn.get(&cf, b"name").unwrap().unwrap(), b"Alice");
    assert_eq!(&*txn.get(&cf, b"score").unwrap().unwrap(), b"100");
}

/// The generation every key of a `write_generation` commit carries, or a panic
/// if the keys disagree (a torn backup) or any are missing.
fn assert_one_generation(store: &RedbStore, keys: u32) -> Vec<u8> {
    let txn = store.begin(true).unwrap();
    let mut generation: Option<Vec<u8>> = None;
    for name in [CF, "other"] {
        let cf = txn.cf(name).unwrap();
        let rows: Vec<_> = txn
            .scan_prefix(&cf, b"")
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rows.len(), keys as usize, "{name} lost rows");
        for (_, value) in rows {
            let expected = generation.get_or_insert_with(|| value.clone());
            assert_eq!(expected, &value, "{name} mixes two commits");
        }
    }
    generation.unwrap()
}

/// Rewrite every key in both column families to `generation`, in one commit.
fn write_generation(store: &RedbStore, keys: u32, generation: u64) {
    let txn = store.begin(false).unwrap();
    for name in [CF, "other"] {
        let cf = txn.cf(name).unwrap();
        for key in 0..keys {
            txn.put(
                &cf,
                &key.to_be_bytes(),
                &generation.to_be_bytes().repeat(16),
            )
            .unwrap();
        }
    }
    txn.commit().unwrap();
}

/// `backup` is documented as safe on a live database: with another thread
/// committing throughout, every backup must open and hold exactly one commit.
#[test]
fn backup_is_consistent_while_a_writer_commits() {
    const KEYS: u32 = 3;
    const BACKUPS: usize = 16;

    let (store, _dir) = temp_store();
    store.create_cf("other").unwrap();
    write_generation(&store, KEYS, 0);

    // Grow the file, then free the pages. A byte-for-byte copy of a file this size
    // overlaps several commits, which is what tears it, while there is little live
    // data to slow the test down. Shrinking this stops the test catching that.
    store.create_cf("bulk").unwrap();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf("bulk").unwrap();
    for key in 0..8000u32 {
        txn.put(&cf, &key.to_be_bytes(), &[7; 4096]).unwrap();
    }
    txn.commit().unwrap();
    store.drop_cf("bulk").unwrap();

    let backup_dir = tempfile::tempdir().unwrap();
    let path = |i: usize| backup_dir.path().join(format!("backup-{i}.redb"));
    let stop = AtomicBool::new(false);
    let commits = AtomicU64::new(0);

    std::thread::scope(|scope| {
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                let generation = commits.load(Ordering::Relaxed) + 1;
                write_generation(&store, KEYS, generation);
                commits.store(generation, Ordering::Relaxed);
            }
        });
        // Collected rather than unwrapped, so a failure can't leave the writer
        // running and hang the scope.
        let results: Vec<_> = (0..BACKUPS).map(|i| store.backup(&path(i))).collect();
        stop.store(true, Ordering::Relaxed);
        for result in results {
            result.unwrap();
        }
    });

    let mut unopenable = 0;
    let mut generations = std::collections::HashSet::new();
    for i in 0..BACKUPS {
        match RedbStore::open(&path(i)) {
            Ok(backup) => {
                generations.insert(assert_one_generation(&backup, KEYS));
            }
            Err(e) => {
                eprintln!("backup {i}: {e}");
                unopenable += 1;
            }
        }
    }
    assert_eq!(
        unopenable, 0,
        "{unopenable} of {BACKUPS} backups won't open"
    );
    assert!(
        generations.len() > 1,
        "the writer never ran between backups"
    );
}

/// Everything in `dir`, to prove a failed backup left nothing behind.
fn file_names(dir: &std::path::Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect()
}

/// A backup that fails partway (here, on a table slate can't read) must not
/// leave a file that could pass for a backup, nor damage an earlier good one.
#[test]
fn failed_backup_leaves_no_file_and_keeps_the_previous_backup() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live.redb");
    {
        let store = RedbStore::open(&live).unwrap();
        store.create_cf(CF).unwrap();
        let txn = store.begin(false).unwrap();
        let cf = txn.cf(CF).unwrap();
        txn.put(&cf, b"k", b"v").unwrap();
        txn.commit().unwrap();
    }

    let backups = tempfile::tempdir().unwrap();
    let previous = backups.path().join("previous.redb");
    RedbStore::open(&live).unwrap().backup(&previous).unwrap();
    assert_eq!(file_names(backups.path()), ["previous.redb"]);

    // Sorts after `test`, so the copy has already written a table when it fails.
    {
        let raw = redb::Database::create(&live).unwrap();
        let txn = raw.begin_write().unwrap();
        txn.open_table(redb::TableDefinition::<&str, u64>::new("zzz"))
            .unwrap();
        txn.commit().unwrap();
    }
    let store = RedbStore::open(&live).unwrap();
    store
        .backup(&backups.path().join("new.redb"))
        .expect_err("a foreign table can't be copied");
    store
        .backup(&previous)
        .expect_err("a foreign table can't be copied");

    assert_eq!(file_names(backups.path()), ["previous.redb"]);
    let restored = RedbStore::open(&previous).unwrap();
    let txn = restored.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(txn.get(&cf, b"k").unwrap().unwrap(), b"v");
}

#[test]
fn backup_replaces_an_existing_backup() {
    let (store, dir) = temp_store();
    let dest = dir.path().join("backup.redb");
    for value in [b"old", b"new"] {
        let txn = store.begin(false).unwrap();
        let cf = txn.cf(CF).unwrap();
        txn.put(&cf, b"k", value).unwrap();
        txn.commit().unwrap();
        store.backup(&dest).unwrap();
    }
    let restored = RedbStore::open(&dest).unwrap();
    let txn = restored.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(txn.get(&cf, b"k").unwrap().unwrap(), b"new");
}

#[test]
fn backup_onto_the_live_file_is_refused() {
    let (store, dir) = temp_store();
    let live = dir.path().join("test.redb");
    store
        .backup(&live)
        .expect_err("must not replace the live file");
    assert_eq!(file_names(dir.path()), ["test.redb"]);
    drop(store);
    RedbStore::open(&live)
        .unwrap()
        .begin(true)
        .unwrap()
        .cf(CF)
        .unwrap();
}

/// The backup holds the same data, so it must not be readable by more users.
#[cfg(unix)]
#[test]
fn backup_keeps_the_database_file_mode() {
    use std::os::unix::fs::PermissionsExt;

    let (store, dir) = temp_store();
    let mode = |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode();
    let live = dir.path().join("test.redb");
    std::fs::set_permissions(&live, std::fs::Permissions::from_mode(0o600)).unwrap();

    let dest = dir.path().join("backup.redb");
    store.backup(&dest).unwrap();
    assert_eq!(mode(&dest), mode(&live));
}

// ── Durability ───────────────────────────────────────────────

#[test]
fn default_durability_is_buffered() {
    let (store, _dir) = temp_store();
    assert_eq!(store.default_durability(), Durability::Buffered);
}

#[test]
fn open_with_durability_sets_default() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d.redb");
    let store = RedbStore::open_with_durability(&path, Durability::Strict).unwrap();
    assert_eq!(store.default_durability(), Durability::Strict);
}

/// Every durability level must round-trip a committed write through a reopen.
/// (`None` only loses durability if no *higher*-durability commit follows; a
/// clean reopen sees the committed root regardless.)
#[test]
fn each_durability_level_commits_and_reopens() {
    for level in [
        Durability::Strict,
        Durability::Buffered,
        Durability::Relaxed,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("d.redb");
        {
            let store = RedbStore::open_with_durability(&path, level).unwrap();
            store.create_cf(CF).unwrap();
            let txn = store.begin(false).unwrap();
            let cf = txn.cf(CF).unwrap();
            txn.put(&cf, b"k", b"v").unwrap();
            txn.commit().unwrap();
        }
        let store = RedbStore::open(&path).unwrap();
        let txn = store.begin(true).unwrap();
        let cf = txn.cf(CF).unwrap();
        assert_eq!(
            txn.get(&cf, b"k").unwrap().as_deref(),
            Some(b"v".as_slice()),
            "level {level:?} did not round-trip"
        );
    }
}

/// The per-transaction override writes at the requested level over a looser
/// store default.
#[test]
fn per_transaction_override_commits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d.redb");
    let store = RedbStore::open_with_durability(&path, Durability::Relaxed).unwrap();
    store.create_cf(CF).unwrap();

    let txn = store.begin_with_durability(Durability::Strict).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"money", b"moved").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(
        txn.get(&cf, b"money").unwrap().as_deref(),
        Some(b"moved".as_slice())
    );
}

/// `set_durability` after `begin` re-targets the live write transaction's
/// commit, which still lands.
#[test]
fn set_durability_after_begin_commits() {
    let (store, _dir) = temp_store();
    let mut txn = store.begin(false).unwrap();
    txn.set_durability(Durability::Strict).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"a", b"b").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(
        txn.get(&cf, b"a").unwrap().as_deref(),
        Some(b"b".as_slice())
    );
}

/// A level other than the store's default, so a change is a real change.
fn other_level(store: &RedbStore) -> Durability {
    match store.default_durability() {
        Durability::Strict => Durability::Relaxed,
        _ => Durability::Strict,
    }
}

/// Changing the level after a `put` is refused, as on RocksDB (#96), and the
/// transaction keeps its write and its original level.
#[test]
fn set_durability_after_put_errors_and_keeps_write() {
    let (store, _dir) = temp_store();
    let mut txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"a", b"b").unwrap();
    assert!(matches!(
        txn.set_durability(other_level(&store)),
        Err(StoreError::DurabilityAfterUse)
    ));
    // The level it already has is always fine.
    txn.set_durability(store.default_durability()).unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(
        txn.get(&cf, b"a").unwrap().as_deref(),
        Some(b"b".as_slice())
    );
}

/// A read counts as use too.
#[test]
fn set_durability_after_read_errors() {
    let (store, _dir) = temp_store();
    let mut txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(txn.get(&cf, b"a").unwrap(), None);
    assert!(matches!(
        txn.set_durability(other_level(&store)),
        Err(StoreError::DurabilityAfterUse)
    ));
}

/// Looking up a column family is not a read of data: the level can still change.
#[test]
fn set_durability_after_cf_lookup_is_ok() {
    let (store, _dir) = temp_store();
    let mut txn = store.begin(false).unwrap();
    let _cf = txn.cf(CF).unwrap();
    txn.set_durability(other_level(&store)).unwrap();
}

/// A read-only transaction makes no durability promise: a no-op `Ok`.
#[test]
fn set_durability_on_read_only_is_ok() {
    let (store, _dir) = temp_store();
    let mut txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(txn.get(&cf, b"a").unwrap(), None);
    txn.set_durability(Durability::Strict).unwrap();
}

// ── has_prefix ──────────────────────────────────────────────

#[test]
fn has_prefix_empty_cf_is_false() {
    let (store, _dir) = temp_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert!(!txn.has_prefix(&cf, b"ab").unwrap());
    assert!(!txn.has_prefix(&cf, b"").unwrap());
}

#[test]
fn has_prefix_matches_exact_key_and_longer_keys() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"ab", b"v").unwrap();
    txn.put(&cf, b"cd\x00\x01", b"v").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert!(
        txn.has_prefix(&cf, b"ab").unwrap(),
        "key equal to the prefix"
    );
    assert!(txn.has_prefix(&cf, b"a").unwrap());
    assert!(
        txn.has_prefix(&cf, b"cd").unwrap(),
        "longer key under the prefix"
    );
    assert!(txn.has_prefix(&cf, b"cd\x00").unwrap());
    assert!(
        txn.has_prefix(&cf, b"").unwrap(),
        "empty prefix matches any key"
    );
}

#[test]
fn has_prefix_ignores_neighbouring_keys() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    // Just before the prefix (a shorter key) and just past it.
    txn.put(&cf, b"a", b"v").unwrap();
    txn.put(&cf, b"ac", b"v").unwrap();
    txn.put(&cf, b"ab\xff", b"v").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert!(!txn.has_prefix(&cf, b"ab\x00").unwrap());
    assert!(!txn.has_prefix(&cf, b"ab\xff\x00").unwrap());
    assert!(!txn.has_prefix(&cf, b"aa").unwrap());
    assert!(!txn.has_prefix(&cf, b"b").unwrap());
    assert!(txn.has_prefix(&cf, b"ab").unwrap());
}

#[test]
fn has_prefix_all_ff_prefix() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"\xff\xfe", b"v").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert!(!txn.has_prefix(&cf, b"\xff\xff").unwrap());
    assert!(txn.has_prefix(&cf, b"\xff").unwrap());
}

#[test]
fn has_prefix_sees_delete_in_open_transaction() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"ab1", b"v").unwrap();
    txn.put(&cf, b"ac", b"v").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert!(txn.has_prefix(&cf, b"ab").unwrap());
    txn.delete(&cf, b"ab1").unwrap();
    assert!(
        !txn.has_prefix(&cf, b"ab").unwrap(),
        "a key deleted in this transaction is gone to it"
    );
    txn.rollback().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert!(
        txn.has_prefix(&cf, b"ab").unwrap(),
        "rollback keeps the key"
    );
}

#[test]
fn has_prefix_reads_own_writes() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"ac", b"v").unwrap();
    assert!(!txn.has_prefix(&cf, b"ab").unwrap());
    txn.put(&cf, b"ab1", b"v").unwrap();
    assert!(
        txn.has_prefix(&cf, b"ab").unwrap(),
        "an uncommitted put is visible to its own transaction"
    );
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert!(txn.has_prefix(&cf, b"ab").unwrap());
}
