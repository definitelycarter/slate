//! Queries inside a redb write transaction (issue #95).
//!
//! redb reads write-transaction scans in chunks instead of copying the whole
//! range up front, so `LIMIT`, the deadline and the materialization cap see the
//! scan as it goes. These tests pin the behaviour the chunking must keep:
//! read-your-writes, and write queries that touch every row exactly once even
//! when each write lands in the range being scanned.
//!
//! They are end-to-end guards, not the proof that a scan is bounded: the limit,
//! deadline and cap tests here would also pass with the old eager copy, since
//! those checks run in the executor after the store returns. That a `LIMIT 1`
//! reads only one small chunk is proven by the store's own unit tests
//! (`first_row_reads_one_small_chunk` in `redb_store/transaction.rs`).

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use bson::{RawDocumentBuf, doc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder, DbError, SortDirection};
use slate_store::RedbStore;

const C: &str = "items";
/// More documents than redb's largest scan chunk, so scans cross chunks.
const N: i64 = 3000;

fn open(builder: DatabaseBuilder) -> (Database<RedbStore>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let db = builder
        .open(RedbStore::open(&dir.path().join("db.redb")).unwrap())
        .unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create(C).execute(&txn).unwrap();
    db.collection(C)
        .indexes()
        .create("n", IndexOptions::default())
        .execute(&txn)
        .unwrap();
    let docs: Vec<_> = (0..N)
        .map(|i| doc! { "_id": format!("{i:05}"), "n": i, "v": N - i })
        .collect();
    db.collection(C).insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    (db, dir)
}

fn seeded() -> (Database<RedbStore>, tempfile::TempDir) {
    open(DatabaseBuilder::new())
}

fn all(
    db: &Database<RedbStore>,
    txn: &slate_db::DatabaseTransaction<'_, RedbStore>,
) -> Vec<RawDocumentBuf> {
    db.collection(C)
        .find(doc! {})
        .iter_raw(txn)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A clock whose consecutive reads differ by `step` ms.
fn advancing_clock(step: i64) -> impl Fn() -> i64 + Send + Sync + 'static {
    let now = Arc::new(AtomicI64::new(0));
    move || now.fetch_add(step, Ordering::Relaxed)
}

#[test]
fn write_txn_limit_one_streams() {
    let (db, _dir) = seeded();
    let txn = db.begin(false).unwrap();
    let rows: Vec<_> = db
        .collection(C)
        .find(doc! {})
        .limit(1)
        .materialization_cap(10)
        .iter_raw(&txn)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get_str("_id").unwrap(), "00000");
}

#[test]
fn write_txn_scan_sees_its_own_writes() {
    let (db, _dir) = seeded();
    let txn = db.begin(false).unwrap();
    db.collection(C)
        .insert_one(doc! { "_id": "99999", "n": -1_i64, "v": 0_i64 })
        .execute(&txn)
        .unwrap();
    db.collection(C)
        .find(doc! { "_id": "01500" })
        .delete()
        .execute(&txn)
        .unwrap();

    let rows = all(&db, &txn);
    assert_eq!(rows.len(), N as usize);
    assert_eq!(rows.last().unwrap().get_str("_id").unwrap(), "99999");
    assert!(rows.iter().all(|r| r.get_str("_id").unwrap() != "01500"));

    // Through the index too, in both directions.
    for direction in [SortDirection::Asc, SortDirection::Desc] {
        let rows: Vec<_> = db
            .collection(C)
            .find(doc! { "n": { "$lt": 1 } })
            .sort("n", direction)
            .iter_raw(&txn)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let ids: Vec<_> = rows.iter().map(|r| r.get_str("_id").unwrap()).collect();
        match direction {
            SortDirection::Asc => assert_eq!(ids, ["99999", "00000"]),
            SortDirection::Desc => assert_eq!(ids, ["00000", "99999"]),
        }
    }
}

#[test]
fn write_txn_scan_trips_the_deadline() {
    let (db, _dir) = open(DatabaseBuilder::new().with_clock(advancing_clock(1000)));
    let txn = db.begin(false).unwrap();
    let result: Result<Vec<_>, _> = db
        .collection(C)
        .find(doc! {})
        .deadline(Duration::from_millis(1))
        .iter_raw(&txn)
        .unwrap()
        .collect();
    assert!(
        matches!(result, Err(DbError::Timeout)),
        "expected Timeout, got {result:?}"
    );
}

#[test]
fn write_txn_sort_trips_the_cap() {
    let (db, _dir) = seeded();
    let txn = db.begin(false).unwrap();
    let result = db
        .collection(C)
        .find(doc! {})
        .sort("v", SortDirection::Asc)
        .materialization_cap(10)
        .iter_raw(&txn)
        .and_then(|it| it.collect::<Result<Vec<_>, _>>());
    assert!(
        matches!(result, Err(DbError::LimitExceeded(_))),
        "expected LimitExceeded, got {result:?}"
    );
}

#[test]
fn update_over_a_full_scan_updates_each_row_once() {
    let (db, _dir) = seeded();
    let txn = db.begin(false).unwrap();
    let affected = db
        .collection(C)
        .find(doc! {})
        .update(doc! { "$inc": { "v": 1 } })
        .execute(&txn)
        .unwrap()
        .affected;
    assert_eq!(affected, N as u64);
    let rows = all(&db, &txn);
    assert_eq!(rows.len(), N as usize);
    for row in rows {
        assert_eq!(row.get_i64("v").unwrap(), N - row.get_i64("n").unwrap() + 1);
    }
}

/// Raising the indexed field while scanning its index moves each index entry
/// ahead of the scan; each document must still be updated exactly once.
#[test]
fn update_moving_rows_ahead_of_an_index_scan_updates_each_row_once() {
    let (db, _dir) = seeded();
    let txn = db.begin(false).unwrap();
    let items = db.collection(C);
    let update = items
        .find(doc! { "n": { "$gte": 0 } })
        .update(doc! { "$inc": { "n": N } });
    assert!(
        update.explain(&txn).unwrap().contains("IndexScan"),
        "the update should read through the index: {}",
        update.explain(&txn).unwrap()
    );
    assert_eq!(update.execute(&txn).unwrap().affected, N as u64);
    for row in all(&db, &txn) {
        let i: i64 = row.get_str("_id").unwrap().parse().unwrap();
        assert_eq!(row.get_i64("n").unwrap(), i + N);
    }
}

#[test]
fn delete_over_a_full_scan_deletes_every_row() {
    let (db, _dir) = seeded();
    let txn = db.begin(false).unwrap();
    let affected = db
        .collection(C)
        .find(doc! {})
        .delete()
        .execute(&txn)
        .unwrap()
        .affected;
    assert_eq!(affected, N as u64);
    assert!(all(&db, &txn).is_empty());
}
