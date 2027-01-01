//! Transaction isolation at the slate-db boundary — that a transaction observes
//! a consistent snapshot taken at `begin` (snapshot isolation), as the
//! Transaction & Concurrency Contract documents for every backend. The
//! serialize-writers backends provide this by construction; the optimistic
//! backend (RocksDB) earns it by pinning a begin snapshot and threading it into
//! every read, so the repeatable-read assertion runs on RocksDB — where, before
//! this was wired, reads were read-committed and the re-read below would observe
//! the concurrent commit.

#![cfg(feature = "rocksdb")]

use bson::doc;
use slate_db::{Database, DatabaseBuilder, DatabaseTransaction};
use slate_store::RocksStore;

/// Read `c[id].n` through the given transaction.
fn read_n(db: &Database<RocksStore>, txn: &DatabaseTransaction<'_, RocksStore>, id: &str) -> i64 {
    db.collection("c")
        .find(doc! { "_id": id })
        .iter_raw(txn)
        .unwrap()
        .next()
        .transpose()
        .unwrap()
        .unwrap()
        .get_i64("n")
        .unwrap()
}

#[test]
fn rocksdb_reads_observe_a_consistent_begin_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new()
        .open(RocksStore::open(dir.path()).unwrap())
        .unwrap();

    // Seed { _id: "x", n: 0 }.
    {
        let txn = db.begin(false).unwrap();
        db.collections().create("c").execute(&txn).unwrap();
        db.collection("c")
            .insert_one(doc! { "_id": "x", "n": 0i64 })
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
    }

    // Open a read transaction and observe n = 0.
    let reader = db.begin(true).unwrap();
    assert_eq!(read_n(&db, &reader, "x"), 0);

    // A concurrent writer commits n = 1 while the reader is still open.
    {
        let w = db.begin(false).unwrap();
        db.collection("c")
            .find(doc! { "_id": "x" })
            .update(doc! { "$set": { "n": 1i64 } })
            .one()
            .execute(&w)
            .unwrap();
        w.commit().unwrap();
    }

    // The reader re-reads and STILL sees its begin snapshot (n = 0), not the
    // concurrent commit — the snapshot-isolation guarantee.
    assert_eq!(
        read_n(&db, &reader, "x"),
        0,
        "a repeatable read must not observe a concurrent commit"
    );

    // A fresh read transaction does see the new value — confirming the write
    // landed and only the in-flight transaction's begin snapshot is frozen.
    let after = db.begin(true).unwrap();
    assert_eq!(read_n(&db, &after, "x"), 1);
}

/// Whether any document in `c` still has `n = 1`, other than `id` itself.
fn another_is_set(
    db: &Database<RocksStore>,
    txn: &DatabaseTransaction<'_, RocksStore>,
    id: &str,
) -> bool {
    ["x", "y"]
        .into_iter()
        .filter(|other| *other != id)
        .any(|other| read_n(db, txn, other) == 1)
}

fn update(
    db: &Database<RocksStore>,
    txn: &DatabaseTransaction<'_, RocksStore>,
    id: &str,
    spec: bson::Document,
) {
    let result = db
        .collection("c")
        .find(doc! { "_id": id })
        .update(spec)
        .execute(txn)
        .unwrap();
    assert_eq!(result.affected, 1);
}

/// `x` and `y` both set, under the rule "at least one stays set", plus a `guard`.
fn write_skew_db() -> (Database<RocksStore>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new()
        .open(RocksStore::open(dir.path()).unwrap())
        .unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("c").execute(&txn).unwrap();
    db.collection("c")
        .insert_many(vec![
            doc! { "_id": "x", "n": 1i64 },
            doc! { "_id": "y", "n": 1i64 },
            doc! { "_id": "guard", "n": 0i64 },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    (db, dir)
}

/// Documents a limit, not a goal: only writes are checked at commit, so two
/// transactions that each read what the other changes both succeed, and together
/// break a rule each of them checked.
#[test]
fn rocksdb_allows_write_skew() {
    let (db, _dir) = write_skew_db();

    let a = db.begin(false).unwrap();
    let b = db.begin(false).unwrap();
    assert!(another_is_set(&db, &a, "x"));
    assert!(another_is_set(&db, &b, "y"));
    update(&db, &a, "x", doc! { "$set": { "n": 0i64 } });
    update(&db, &b, "y", doc! { "$set": { "n": 0i64 } });
    a.commit().unwrap();
    b.commit().unwrap();

    let after = db.begin(true).unwrap();
    assert_eq!(read_n(&db, &after, "x"), 0);
    assert_eq!(read_n(&db, &after, "y"), 0);
}

/// The documented remedy: have both transactions change one shared document, which
/// turns the read dependency into a write-write conflict.
#[test]
fn rocksdb_write_skew_is_caught_by_a_shared_write() {
    let (db, _dir) = write_skew_db();

    let a = db.begin(false).unwrap();
    let b = db.begin(false).unwrap();
    for (txn, id) in [(&a, "x"), (&b, "y")] {
        assert!(another_is_set(&db, txn, id));
        update(&db, txn, id, doc! { "$set": { "n": 0i64 } });
        update(&db, txn, "guard", doc! { "$inc": { "n": 1i64 } });
    }
    a.commit().unwrap();
    assert!(b.commit().unwrap_err().is_conflict());
}

/// Two transactions that insert equal ids of different number types write
/// different keys, so nothing they *write* conflicts. An insert also reads the
/// equal keys for update, which makes the second commit fail (#144).
#[test]
fn rocksdb_concurrent_inserts_of_equal_ids_conflict() {
    let equal = [
        (bson::Bson::Int32(1), bson::Bson::Int64(1)),
        (bson::Bson::Int64(1), bson::Bson::Double(1.0)),
        (bson::Bson::Double(0.0), bson::Bson::Double(-0.0)),
    ];
    for (first, second) in equal {
        let (db, _dir) = write_skew_db();
        let insert = |txn: &DatabaseTransaction<'_, RocksStore>, id: &bson::Bson| {
            db.collection("c")
                .insert_one(doc! { "_id": id.clone() })
                .execute(txn)
                .unwrap();
        };
        let a = db.begin(false).unwrap();
        let b = db.begin(false).unwrap();
        insert(&a, &first);
        insert(&b, &second);
        a.commit().unwrap();
        let err = b.commit().unwrap_err();
        assert!(err.is_conflict(), "{first:?}, {second:?}: {err:?}");
    }
}
