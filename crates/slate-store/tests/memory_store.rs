#![cfg(feature = "memory")]

use slate_store::{BackupStore, MemoryStore, Store, Transaction};

fn mem_store() -> MemoryStore {
    let store = MemoryStore::new();
    store.create_cf("test").unwrap();
    store
}

const CF: &str = "test";

#[test]
fn put_and_get() {
    let store = mem_store();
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
    let store = mem_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.get(&cf, b"nonexistent").unwrap();
    assert!(result.is_none());
}

#[test]
fn put_and_delete() {
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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

fn seeded_range_store() -> MemoryStore {
    let store = mem_store();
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
    store
}

#[test]
fn scan_range_half_open() {
    // [k:b, k:d) → k:b, k:c (k:d excluded).
    let store = seeded_range_store();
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
    let store = seeded_range_store();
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
    let store = seeded_range_store();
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
    let store = seeded_range_store();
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
    let store = seeded_range_store();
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
    let store = seeded_range_store();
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
    let store = seeded_range_store();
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
fn scan_range_reverse_unbounded() {
    // .. reversed → every key, descending (including the out-of-`k:` sentinels).
    let store = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let keys: Vec<_> = txn
        .scan_range(&cf, .., true)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(
        keys,
        vec![
            b"l:a".to_vec(),
            b"k:e".to_vec(),
            b"k:d".to_vec(),
            b"k:c".to_vec(),
            b"k:b".to_vec(),
            b"k:a".to_vec(),
            b"j:z".to_vec(),
        ]
    );
}

#[test]
fn scan_range_empty_range() {
    let store = seeded_range_store();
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
    let store = seeded_range_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    // Range past all keys.
    let entries: Vec<_> = txn
        .scan_range(&cf, b"k:x".to_vec()..b"k:z".to_vec(), false)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(entries.is_empty());
}

#[test]
fn read_only_rejects_put() {
    let store = mem_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.put(&cf, b"key1", b"value1");
    assert!(result.is_err());
}

#[test]
fn read_only_rejects_put_batch() {
    let store = mem_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.put_batch(&cf, &[(b"key1" as &[u8], b"value1" as &[u8])]);
    assert!(result.is_err());
}

#[test]
fn read_only_rejects_delete() {
    let store = mem_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    let result = txn.delete(&cf, b"key1");
    assert!(result.is_err());
}

#[test]
fn read_own_writes() {
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
    let store = MemoryStore::new();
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
    let store = MemoryStore::new();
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
    let store = MemoryStore::new();

    let txn = store.begin(true).unwrap();
    let result = txn.cf("nonexistent");
    assert!(result.is_err());
}

#[test]
fn drop_cf_removes_data() {
    let store = MemoryStore::new();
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
    let store = MemoryStore::new();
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
    let store = MemoryStore::new();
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
    let store = MemoryStore::new();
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
fn multi_get_returns_matching_values() {
    let store = mem_store();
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

// ── create_cf must not clobber committed data ────────────────

#[test]
fn create_cf_on_existing_preserves_committed_data() {
    // Regression: a transaction's create_cf used to insert a blank CF into the
    // snapshot, shadowing committed data and wiping it on commit. Engine
    // collections share one column family (separated by key-prefix), so the
    // second collection's create_cf would delete the first's rows. create_cf
    // must be idempotent over an existing, populated CF.
    let store = mem_store();

    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"existing", b"value").unwrap();
    txn.commit().unwrap();

    // A later writer re-creates the same CF (as a second collection would) and
    // adds its own key. The original key must survive.
    let txn = store.begin(false).unwrap();
    txn.create_cf(CF).unwrap();
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"sibling", b"value2").unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(&*txn.get(&cf, b"existing").unwrap().unwrap(), b"value");
    assert_eq!(&*txn.get(&cf, b"sibling").unwrap().unwrap(), b"value2");
}

// ── Backup ──────────────────────────────────────────────────

#[test]
fn backup_returns_error() {
    let store = mem_store();
    let dir = tempfile::tempdir().unwrap();
    let result = store.backup(dir.path());
    assert!(result.is_err());
}

/// MemoryStore is ephemeral, so the durability knob is inert: the default is
/// `Buffered`, `set_durability` is a harmless no-op, and a commit still works.
#[test]
fn durability_is_inert_for_memory_store() {
    use slate_store::Durability;

    let store = mem_store();
    assert_eq!(store.default_durability(), Durability::Buffered);

    let mut txn = store.begin(false).unwrap();
    txn.set_durability(Durability::Strict).unwrap(); // no-op, must not error
    let cf = txn.cf(CF).unwrap();
    txn.put(&cf, b"k", b"v").unwrap();
    // Still a no-op after a write: nothing staged is touched.
    txn.set_durability(Durability::Relaxed).unwrap();
    txn.commit().unwrap();

    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert_eq!(
        txn.get(&cf, b"k").unwrap().as_deref(),
        Some(b"v".as_slice())
    );
}

// ── has_prefix ──────────────────────────────────────────────

#[test]
fn has_prefix_empty_cf_is_false() {
    let store = mem_store();
    let txn = store.begin(true).unwrap();
    let cf = txn.cf(CF).unwrap();
    assert!(!txn.has_prefix(&cf, b"ab").unwrap());
    assert!(!txn.has_prefix(&cf, b"").unwrap());
}

#[test]
fn has_prefix_matches_exact_key_and_longer_keys() {
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
    let store = mem_store();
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
