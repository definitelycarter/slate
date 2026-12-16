//! The begin-snapshot half of the transaction contract
//! (`book/src/architecture-database.md`), run identically on every backend that
//! builds without RocksDB. A backend that takes its snapshot any later than
//! `begin` fails here.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use slate_store::{Store, Transaction};

const A: &str = "a";
const B: &str = "b";

fn put<S: Store>(store: &S, rows: &[(&str, &[u8], &[u8])]) {
    let txn = store.begin(false).unwrap();
    for (cf, key, value) in rows {
        let cf = txn.cf(cf).unwrap();
        txn.put(&cf, key, value).unwrap();
    }
    txn.commit().unwrap();
}

fn get<T: Transaction>(txn: &T, cf: &str, key: &[u8]) -> Option<Vec<u8>> {
    let cf = txn.cf(cf).unwrap();
    txn.get(&cf, key).unwrap()
}

fn read<S: Store>(store: &S, cf: &str, key: &[u8]) -> Option<Vec<u8>> {
    get(&store.begin(true).unwrap(), cf, key)
}

/// The snapshot is taken at `begin`, not when a column family is first used.
fn reader_ignores_a_commit_after_begin<S: Store>(store: S) {
    put(&store, &[(A, b"k", b"old")]);

    let reader = store.begin(true).unwrap();
    put(&store, &[(A, b"k", b"new"), (A, b"added", b"x")]);

    assert_eq!(get(&reader, A, b"k").unwrap(), b"old");
    assert_eq!(get(&reader, A, b"added"), None);
    assert_eq!(read(&store, A, b"k").unwrap(), b"new");
}

/// A commit spanning two column families is seen whole or not at all, even when
/// the reader touches one before the commit and the other after it.
fn reader_never_sees_half_a_commit<S: Store>(store: S) {
    put(&store, &[(A, b"k", b"old"), (B, b"k", b"old")]);

    let reader = store.begin(true).unwrap();
    assert_eq!(get(&reader, A, b"k").unwrap(), b"old");
    put(&store, &[(A, b"k", b"new"), (B, b"k", b"new")]);
    assert_eq!(get(&reader, B, b"k").unwrap(), b"old");
}

/// The same guarantee with commits landing while readers begin.
fn concurrent_readers_never_see_half_a_commit<S: Store + Sync>(store: S) {
    put(&store, &[(A, b"k", b"0"), (B, b"k", b"0")]);
    let done = AtomicBool::new(false);

    let torn = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut torn = 0;
            while !done.load(Ordering::Relaxed) {
                let txn = store.begin(true).unwrap();
                if get(&txn, A, b"k") != get(&txn, B, b"k") {
                    torn += 1;
                }
            }
            torn
        });
        for i in 1..=500u32 {
            let value = i.to_be_bytes();
            put(&store, &[(A, b"k", &value), (B, b"k", &value)]);
        }
        done.store(true, Ordering::Relaxed);
        reader.join().unwrap()
    });
    assert_eq!(torn, 0, "{torn} reads mixed two commits");
}

/// A column family created in a transaction is usable there at once, and reaches
/// other transactions together with its data, at commit.
fn cf_created_in_a_transaction<S: Store + Sync>(store: S) {
    let before = store.begin(true).unwrap();

    let writer = store.begin(false).unwrap();
    writer.create_cf("new").unwrap();
    let cf = writer.cf("new").unwrap();
    writer.put(&cf, b"k", b"v").unwrap();
    assert_eq!(get(&writer, "new", b"k").unwrap(), b"v");

    let during = store.begin(true).unwrap();
    assert!(during.cf("new").is_err(), "visible before its commit");
    writer.commit().unwrap();

    assert!(before.cf("new").is_err());
    assert!(during.cf("new").is_err());
    assert_eq!(read(&store, "new", b"k").unwrap(), b"v");
}

fn rolled_back_cf_changes_leave_no_trace<S: Store>(store: S) {
    put(&store, &[(A, b"k", b"v")]);

    let writer = store.begin(false).unwrap();
    writer.create_cf("new").unwrap();
    writer.drop_cf(A).unwrap();
    writer.rollback().unwrap();

    assert!(store.begin(true).unwrap().cf("new").is_err());
    assert_eq!(read(&store, A, b"k").unwrap(), b"v");
}

fn cf_dropped_in_a_transaction<S: Store>(store: S) {
    put(&store, &[(A, b"k", b"v")]);

    let reader = store.begin(true).unwrap();
    let writer = store.begin(false).unwrap();
    writer.drop_cf(A).unwrap();
    writer.commit().unwrap();

    assert_eq!(get(&reader, A, b"k").unwrap(), b"v");
    assert!(store.begin(true).unwrap().cf(A).is_err());
}

/// `delete_range` runs outside any transaction, but it must not undo commits that
/// land while it works.
fn delete_range_keeps_concurrent_commits<S: Store + Sync>(store: S) {
    let mut commits = 0u32;
    for _ in 0..20 {
        // Enough doomed rows that the prune takes long enough to be overtaken.
        let txn = store.begin(false).unwrap();
        let cf = txn.cf(A).unwrap();
        for i in 0..500u32 {
            txn.put(&cf, &[b"x".as_slice(), &i.to_be_bytes()].concat(), b"v")
                .unwrap();
        }
        txn.commit().unwrap();

        std::thread::scope(|scope| {
            let prune = scope.spawn(|| store.delete_range(A, b"x".to_vec()..b"y".to_vec()));
            while !prune.is_finished() {
                put(&store, &[(A, &commits.to_be_bytes(), b"v")]);
                commits += 1;
                // The write lock isn't fair: without a gap, this loop can keep
                // the prune waiting for seconds.
                std::thread::sleep(Duration::from_micros(50));
            }
            prune.join().unwrap().unwrap();
        });
    }

    let lost = (0..commits)
        .filter(|i| read(&store, A, &i.to_be_bytes()).is_none())
        .count();
    assert_eq!(lost, 0, "delete_range erased {lost} of {commits} commits");
}

/// A writer already open when the range is deleted must not bring it back by
/// committing an unrelated key.
fn open_writer_does_not_undo_delete_range<S: Store + Sync>(store: S) {
    put(&store, &[(A, b"x", b"v")]);

    std::thread::scope(|scope| {
        let writer = store.begin(false).unwrap();
        let cf = writer.cf(A).unwrap();
        writer.put(&cf, b"keep", b"v").unwrap();

        let delete = scope.spawn(|| store.delete_range(A, b"x".to_vec()..b"y".to_vec()));
        // Let the delete run, or block on the writer, before the commit.
        std::thread::sleep(Duration::from_millis(50));
        writer.commit().unwrap();
        delete.join().unwrap().unwrap();
    });

    assert_eq!(read(&store, A, b"x"), None);
    assert_eq!(read(&store, A, b"keep").unwrap(), b"v");
}

macro_rules! snapshot_tests {
    ($open:expr; $($test:ident),+ $(,)?) => {$(
        #[test]
        fn $test() {
            let (store, _dir) = $open;
            store.create_cf(super::A).unwrap();
            store.create_cf(super::B).unwrap();
            super::$test(store);
        }
    )+};
}

macro_rules! all_snapshot_tests {
    ($open:expr) => {
        snapshot_tests!(
            $open;
            reader_ignores_a_commit_after_begin,
            reader_never_sees_half_a_commit,
            concurrent_readers_never_see_half_a_commit,
            cf_created_in_a_transaction,
            rolled_back_cf_changes_leave_no_trace,
            cf_dropped_in_a_transaction,
            delete_range_keeps_concurrent_commits,
            open_writer_does_not_undo_delete_range,
        );
    };
}

#[cfg(feature = "memory")]
mod memory {
    use slate_store::{MemoryStore, Store};

    all_snapshot_tests!((MemoryStore::new(), ()));
}

#[cfg(feature = "redb")]
mod redb {
    use slate_store::{RedbStore, Store};

    all_snapshot_tests!({
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(&dir.path().join("test.redb")).unwrap();
        (store, dir)
    });
}
