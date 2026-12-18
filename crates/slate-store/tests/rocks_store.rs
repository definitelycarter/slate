#![cfg(feature = "rocksdb")]

use slate_store::{BackupStore, Durability, RocksStore, Store, StoreError, Transaction};

fn temp_store() -> (RocksStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = RocksStore::open(dir.path()).unwrap();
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

fn seeded_range_store() -> (RocksStore, tempfile::TempDir) {
    let (store, dir) = temp_store();
    {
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
    }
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
    // [k:b, k:e) reversed → k:d, k:c, k:b (same set, descending). Exercises the
    // reverse seek dropping a key == end.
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
fn scan_range_reverse_unbounded_end() {
    // ..k:c reversed → k:b, k:a, j:z (end exclusive seeks from End downward).
    let (store, _dir) = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let keys: Vec<_> = txn
        .scan_range(&cf, ..b"k:c".to_vec(), true)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(
        keys,
        vec![b"k:b".to_vec(), b"k:a".to_vec(), b"j:z".to_vec()]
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
    let store = RocksStore::open(dir.path()).unwrap();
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
    let store = RocksStore::open(dir.path()).unwrap();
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
    let store = RocksStore::open(dir.path()).unwrap();

    let txn = store.begin(true).unwrap();
    let result = txn.cf("nonexistent");
    assert!(result.is_err());
}

#[test]
fn drop_cf_removes_data() {
    let dir = tempfile::tempdir().unwrap();
    let store = RocksStore::open(dir.path()).unwrap();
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
    let store = RocksStore::open(dir.path()).unwrap();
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
    let store = RocksStore::open(dir.path()).unwrap();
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
    let store = RocksStore::open(dir.path()).unwrap();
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

    {
        let store = RocksStore::open(dir.path()).unwrap();
        store.create_cf("persistent").unwrap();
        let txn = store.begin(false).unwrap();
        let cf = txn.cf("persistent").unwrap();
        txn.put(&cf, b"key", b"value").unwrap();
        txn.commit().unwrap();
    }

    // Reopen — CF and data should still be there
    let store = RocksStore::open(dir.path()).unwrap();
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

    // Backup to a new directory
    let backup_dir = tempfile::tempdir().unwrap();
    let backup_path = backup_dir.path().join("backup");
    store.backup(&backup_path).unwrap();

    // Open the backup as a new store and verify data
    let restored = RocksStore::open(&backup_path).unwrap();
    let txn = restored.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(&*txn.get(&cf, b"name").unwrap().unwrap(), b"Alice");
    assert_eq!(&*txn.get(&cf, b"score").unwrap().unwrap(), b"100");
}

#[test]
fn backup_to_existing_path_fails() {
    let (store, _dir) = temp_store();
    let backup_dir = tempfile::tempdir().unwrap();
    // RocksDB checkpoint fails if the destination already exists
    assert!(store.backup(backup_dir.path()).is_err());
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
    let store = RocksStore::open_with_durability(dir.path(), Durability::Strict).unwrap();
    assert_eq!(store.default_durability(), Durability::Strict);
}

/// Every durability level must round-trip a committed write through a reopen
/// (Relaxed disables the WAL but a clean close still flushes the memtable).
#[test]
fn each_durability_level_commits_and_reopens() {
    for level in [
        Durability::Strict,
        Durability::Buffered,
        Durability::Relaxed,
    ] {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = RocksStore::open_with_durability(dir.path(), level).unwrap();
            store.create_cf(CF).unwrap();
            let txn = store.begin(false).unwrap();
            let cf = txn.cf(CF).unwrap();
            txn.put(&cf, b"k", b"v").unwrap();
            txn.commit().unwrap();
        }
        let store = RocksStore::open(dir.path()).unwrap();
        let txn = store.begin(true).unwrap();
        let cf = txn.cf(CF).unwrap();
        assert_eq!(
            txn.get(&cf, b"k").unwrap().as_deref(),
            Some(b"v".as_slice()),
            "level {level:?} did not round-trip"
        );
    }
}

/// The per-transaction override (`begin_with_durability`) writes durably even
/// when the store default is the loosest level.
#[test]
fn per_transaction_override_commits() {
    let dir = tempfile::tempdir().unwrap();
    let store = RocksStore::open_with_durability(dir.path(), Durability::Relaxed).unwrap();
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

/// Two concurrent write transactions that touch the same key conflict at
/// commit: the first wins, the second's `commit()` returns the distinct,
/// retryable [`StoreError::Conflict`] (RocksDB's optimistic `Busy`), not a
/// generic `Storage` error a caller couldn't tell apart from I/O.
#[test]
fn concurrent_writers_conflict_at_commit() {
    let (store, _dir) = temp_store();

    // Seed the contended key so both writers start from a committed value.
    let seed = store.begin(false).unwrap();
    let cf = seed.cf(CF).unwrap();
    seed.put(&cf, b"k", b"v0").unwrap();
    seed.commit().unwrap();

    // Two writers begin against the same snapshot and both stage the same key.
    let a = store.begin(false).unwrap();
    let b = store.begin(false).unwrap();
    let cf_a = a.cf(CF).unwrap();
    let cf_b = b.cf(CF).unwrap();
    a.put(&cf_a, b"k", b"va").unwrap();
    b.put(&cf_b, b"k", b"vb").unwrap();

    // First commit wins.
    a.commit().unwrap();

    // Second sees the key moved under it → a first-class Conflict.
    let err = b.commit().unwrap_err();
    assert!(
        matches!(err, StoreError::Conflict),
        "expected StoreError::Conflict, got {err:?}"
    );
}

/// With a begin snapshot, reads are repeatable: a transaction that reads a key,
/// while a *concurrent* transaction commits a new value for it, still sees its
/// begin-snapshot value on a re-read — snapshot isolation, not read-committed.
#[test]
fn reads_observe_a_stable_begin_snapshot() {
    let (store, _dir) = temp_store();

    // Seed k = v0.
    let seed = store.begin(false).unwrap();
    let cf = seed.cf(CF).unwrap();
    seed.put(&cf, b"k", b"v0").unwrap();
    seed.commit().unwrap();

    // Reader begins and observes v0.
    let reader = store.begin(true).unwrap();
    let rcf = reader.cf(CF).unwrap();
    assert_eq!(
        reader.get(&rcf, b"k").unwrap().as_deref(),
        Some(b"v0".as_slice())
    );

    // A concurrent writer commits k = v1 while the reader is still open.
    let writer = store.begin(false).unwrap();
    let wcf = writer.cf(CF).unwrap();
    writer.put(&wcf, b"k", b"v1").unwrap();
    writer.commit().unwrap();

    // The reader re-reads and STILL sees its begin snapshot (v0), not v1.
    assert_eq!(
        reader.get(&rcf, b"k").unwrap().as_deref(),
        Some(b"v0".as_slice()),
        "a repeatable read must not observe a concurrent commit"
    );
}

/// Read-your-writes survives the begin snapshot: a write staged in this
/// transaction is visible to its own reads even though reads are pinned to the
/// begin snapshot (the snapshot is associated with the transaction, so its
/// write batch layers on top of the snapshot view).
#[test]
fn snapshot_reads_still_see_own_writes() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    // Never committed anywhere — purely this transaction's staged write.
    txn.put(&cf, b"k", b"mine").unwrap();
    assert_eq!(
        txn.get(&cf, b"k").unwrap().as_deref(),
        Some(b"mine".as_slice())
    );
}

/// A snapshot-pinned scan still reflects the transaction's own staged writes —
/// the begin snapshot must not hide them from an iterator either.
#[test]
fn snapshot_scan_still_sees_own_writes() {
    let (store, _dir) = temp_store();
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"p:1", b"a").unwrap();
    txn.put(&cf, b"p:2", b"b").unwrap();
    let found: Vec<_> = txn
        .scan_prefix(&cf, b"p:")
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(found.len(), 2, "scan must see this txn's own staged writes");
}

/// `set_durability` after `begin` (before any writes) recreates the inner txn
/// with the new level, and the commit still lands.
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

/// Changing the level after a `put` would mean re-creating the inner txn and
/// dropping the put (#96), so it errors instead, and the put still commits.
#[test]
fn set_durability_after_put_errors_and_keeps_write() {
    let (store, _dir) = temp_store();
    let mut txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"a", b"b").unwrap();

    let err = txn.set_durability(Durability::Strict).unwrap_err();
    assert!(
        matches!(err, StoreError::DurabilityAfterUse),
        "expected StoreError::DurabilityAfterUse, got {err:?}"
    );
    // The transaction is untouched: it still sees its own write.
    assert_eq!(
        txn.get(&cf, b"a").unwrap().as_deref(),
        Some(b"b".as_slice())
    );
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(
        txn.get(&cf, b"a").unwrap().as_deref(),
        Some(b"b".as_slice())
    );
}

/// A read pins the begin snapshot; re-creating the inner txn would move it, so
/// changing the level after a read errors too, and the snapshot stays put.
#[test]
fn set_durability_after_read_errors_and_keeps_snapshot() {
    let (store, _dir) = temp_store();
    let mut txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(txn.get(&cf, b"a").unwrap(), None);

    // Another writer commits after this txn's snapshot was taken.
    let other = store.begin(false).unwrap();
    let other_cf = other.cf(CF).unwrap();
    other.put(&other_cf, b"a", b"later").unwrap();
    other.commit().unwrap();

    let err = txn.set_durability(Durability::Strict).unwrap_err();
    assert!(
        matches!(err, StoreError::DurabilityAfterUse),
        "expected StoreError::DurabilityAfterUse, got {err:?}"
    );
    assert_eq!(
        txn.get(&cf, b"a").unwrap(),
        None,
        "the read snapshot must not move"
    );
    txn.rollback().unwrap();
}

/// Asking for the level the transaction already has is a no-op `Ok`, even
/// after writes.
#[test]
fn set_durability_same_level_after_put_is_ok() {
    let (store, _dir) = temp_store();
    let mut txn = store.begin_with_durability(Durability::Strict).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"a", b"b").unwrap();
    txn.set_durability(Durability::Strict).unwrap();
    txn.commit().unwrap();

    let mut txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"c", b"d").unwrap();
    txn.set_durability(store.default_durability()).unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(
        txn.get(&cf, b"a").unwrap().as_deref(),
        Some(b"b".as_slice())
    );
    assert_eq!(
        txn.get(&cf, b"c").unwrap().as_deref(),
        Some(b"d".as_slice())
    );
}

/// A read-only transaction makes no durability promise, so the call stays a
/// no-op `Ok` even after it has read.
#[test]
fn set_durability_on_read_only_after_read_is_ok() {
    let (store, _dir) = temp_store();
    let mut txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(txn.get(&cf, b"a").unwrap(), None);
    txn.set_durability(Durability::Strict).unwrap();
    assert_eq!(txn.get(&cf, b"a").unwrap(), None);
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
