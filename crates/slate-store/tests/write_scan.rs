//! Scans inside a write transaction, run identically on every backend that
//! builds without RocksDB.
//!
//! Two halves of one rule: a scan sees the writes the transaction made *before*
//! it was opened (read-your-writes), and yields its range as it stood when it
//! was opened, even if the caller writes into that range while it iterates.
//! redb reads write-transaction scans in chunks (issue #95), so the ranges here
//! span several chunks.

use slate_store::{Store, Transaction};

const CF: &str = "t";
/// More keys than redb's largest scan chunk, so every scan crosses chunks.
const N: u32 = 3000;

fn key(i: u32) -> Vec<u8> {
    format!("k{i:05}").into_bytes()
}

/// Commit keys `k00000..k{N}` with value `b"v"`.
fn seed<S: Store>(store: &S) {
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    for i in 0..N {
        txn.put(&cf, &key(i), b"v").unwrap();
    }
    txn.commit().unwrap();
}

fn keys(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<Vec<u8>> {
    rows.iter().map(|(k, _)| k.clone()).collect()
}

fn all_keys() -> Vec<Vec<u8>> {
    (0..N).map(key).collect()
}

fn collect(
    iter: impl Iterator<Item = Result<(Vec<u8>, Vec<u8>), slate_store::StoreError>>,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    iter.collect::<Result<_, _>>().unwrap()
}

/// Puts and deletes staged before a scan opens show up in it, for prefix and
/// range scans in both directions.
fn scans_see_earlier_writes<S: Store>(store: S) {
    seed(&store);
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    // Overwrite one key, delete another, add one past the end, all mid-range.
    txn.put(&cf, &key(1500), b"new").unwrap();
    txn.delete(&cf, &key(2500)).unwrap();
    txn.put(&cf, &key(N), b"added").unwrap();

    let mut expected: Vec<Vec<u8>> = (0..=N).filter(|&i| i != 2500).map(key).collect();
    let check = |rows: Vec<(Vec<u8>, Vec<u8>)>, expected: &[Vec<u8>]| {
        assert_eq!(keys(&rows), expected);
        let value = |i: u32| rows.iter().find(|(k, _)| *k == key(i)).map(|(_, v)| v);
        assert_eq!(value(1500).unwrap(), b"new");
        assert_eq!(value(N).unwrap(), b"added");
    };

    check(collect(txn.scan_prefix(&cf, b"k").unwrap()), &expected);
    check(collect(txn.scan_range(&cf, .., false).unwrap()), &expected);
    expected.reverse();
    check(collect(txn.scan_prefix_rev(&cf, b"k").unwrap()), &expected);
    check(collect(txn.scan_range(&cf, .., true).unwrap()), &expected);
}

/// Writes into the part of the range a scan has yet to reach don't show up in
/// it: inserted keys stay out, deleted keys stay in, overwritten keys keep
/// their old value.
fn scan_ignores_writes_ahead_of_it<S: Store>(store: S) {
    for reverse in [false, true] {
        seed(&store);
        let txn = store.begin(false).unwrap();
        let cf = txn.cf(CF).unwrap();
        let mut scan = txn.scan_range(&cf, key(0)..key(N), reverse).unwrap();
        let first = scan.next().unwrap().unwrap();

        // The far end of the range from where the scan started.
        let (ahead, other) = if reverse { (10, 5) } else { (N - 10, N - 5) };
        txn.put(&cf, &key(ahead), b"changed").unwrap();
        txn.delete(&cf, &key(ahead + 1)).unwrap();
        txn.put_batch(&cf, &[(b"k01000x", b"batch")]).unwrap();
        txn.delete_batch(&cf, &[&key(1001)]).unwrap();
        // One more overwrite, further from the scan.
        txn.put(&cf, &key(other), b"changed").unwrap();

        let mut rows = vec![first];
        rows.extend(scan.map(Result::unwrap));
        let mut expected = all_keys();
        if reverse {
            expected.reverse();
        }
        assert_eq!(keys(&rows), expected, "reverse={reverse}");
        assert!(rows.iter().all(|(_, v)| v == b"v"), "reverse={reverse}");
        txn.rollback().unwrap();
    }
}

/// Rewriting each row as the scan yields it (an in-place update) visits every
/// row exactly once and leaves every row rewritten.
fn rewrite_each_row_during_scan<S: Store>(store: S) {
    seed(&store);
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    let mut seen = Vec::new();
    for row in txn.scan_prefix(&cf, b"k").unwrap() {
        let (k, v) = row.unwrap();
        assert_eq!(v, b"v");
        txn.put(&cf, &k, b"updated").unwrap();
        seen.push(k);
    }
    assert_eq!(seen, all_keys());
    let after = collect(txn.scan_prefix(&cf, b"k").unwrap());
    assert_eq!(keys(&after), all_keys());
    assert!(after.iter().all(|(_, v)| v == b"updated"));
}

/// Deleting each row as the scan yields it removes every row exactly once.
fn delete_each_row_during_scan<S: Store>(store: S) {
    seed(&store);
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    let mut seen = Vec::new();
    for row in txn.scan_prefix_rev(&cf, b"k").unwrap() {
        let (k, _) = row.unwrap();
        txn.delete(&cf, &k).unwrap();
        seen.push(k);
    }
    let mut expected = all_keys();
    expected.reverse();
    assert_eq!(seen, expected);
    assert!(!txn.has_prefix(&cf, b"k").unwrap());
}

/// Moving each row to a key ahead of the scan (the shape of an update that
/// raises an indexed value while scanning that index) moves each row once,
/// rather than chasing the moved rows forever.
fn move_each_row_ahead_during_scan<S: Store>(store: S) {
    seed(&store);
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    let mut moved = 0;
    for row in txn.scan_range(&cf, key(0).., false).unwrap() {
        let (k, v) = row.unwrap();
        txn.delete(&cf, &k).unwrap();
        // `k` + 'z' sorts after every original key starting with `k`.
        let mut ahead = k.clone();
        ahead.splice(0..1, *b"z");
        txn.put(&cf, &ahead, &v).unwrap();
        moved += 1;
    }
    assert_eq!(moved, N);
    assert!(!txn.has_prefix(&cf, b"k").unwrap());
    assert_eq!(
        collect(txn.scan_prefix(&cf, b"z").unwrap()).len(),
        N as usize
    );
}

/// Dropping the column family mid-scan doesn't cut the scan short.
fn drop_cf_during_scan<S: Store>(store: S) {
    seed(&store);
    let txn = store.begin(false).unwrap();
    let cf = txn.cf(CF).unwrap();
    let mut scan = txn.scan_prefix(&cf, b"k").unwrap();
    let first = scan.next().unwrap().unwrap();
    txn.drop_cf(CF).unwrap();
    let rest: Vec<_> = scan.map(Result::unwrap).collect();
    assert_eq!(rest.len() + 1, N as usize);
    assert_eq!(first.0, key(0));
}

macro_rules! write_scan_tests {
    ($open:expr; $($test:ident),+ $(,)?) => {$(
        #[test]
        fn $test() {
            let (store, _dir) = $open;
            store.create_cf(super::CF).unwrap();
            super::$test(store);
        }
    )+};
}

macro_rules! all_write_scan_tests {
    ($open:expr) => {
        write_scan_tests!(
            $open;
            scans_see_earlier_writes,
            scan_ignores_writes_ahead_of_it,
            rewrite_each_row_during_scan,
            delete_each_row_during_scan,
            move_each_row_ahead_during_scan,
            drop_cf_during_scan,
        );
    };
}

#[cfg(feature = "memory")]
mod memory {
    use slate_store::{MemoryStore, Store};

    all_write_scan_tests!((MemoryStore::new(), ()));
}

#[cfg(feature = "redb")]
mod redb {
    use slate_store::{RedbStore, Store};

    all_write_scan_tests!({
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(&dir.path().join("test.redb")).unwrap();
        (store, dir)
    });
}
