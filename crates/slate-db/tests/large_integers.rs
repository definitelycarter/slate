//! Pins what the book says about integers beyond 2^53 ("Numbers and comparison"
//! in `book/src/querying.md`). Numbers compare as `f64`, so such integers can
//! match their neighbours. That is deliberate; these tests exist so the docs stay
//! true, not because the edge is desirable.

mod common;
use common::*;

use bson::{Bson, RawDocumentBuf, doc};
use slate_db::Database;
use slate_db::v2::IndexOptions;
use slate_store::MemoryStore;

/// The first integer an `f64` can't hold: it rounds to [`NEIGHBOUR`].
const BIG: i64 = (1 << 53) + 1;
const NEIGHBOUR: i64 = 1 << 53;

/// Two documents whose `n` (and `s`, the same value as a string) differ by one.
fn seeded(index: Option<IndexOptions>) -> (Database<MemoryStore>, tempfile::TempDir) {
    let (db, dir) = temp_db();
    create_collection(&db, COLLECTION);
    let txn = db.begin(false).unwrap();
    let c = db.collection(COLLECTION);
    if let Some(options) = index {
        c.indexes().create("n", options).execute(&txn).unwrap();
    }
    c.insert_many(vec![
        doc! { "_id": "neighbour", "n": NEIGHBOUR, "s": NEIGHBOUR.to_string() },
        doc! { "_id": "big", "n": BIG, "s": BIG.to_string() },
    ])
    .execute(&txn)
    .unwrap();
    txn.commit().unwrap();
    (db, dir)
}

fn ids(db: &Database<MemoryStore>, filter: bson::Document) -> Vec<Bson> {
    let txn = db.begin(true).unwrap();
    let mut ids: Vec<Bson> = db
        .collection(COLLECTION)
        .find(filter)
        .iter_raw(&txn)
        .unwrap()
        .map(|row: Result<RawDocumentBuf, _>| {
            let row = row.unwrap();
            Bson::try_from(row.get("_id").unwrap().unwrap()).unwrap()
        })
        .collect();
    ids.sort_by_key(|id| id.to_string());
    ids
}

#[test]
fn filters_match_the_neighbour_with_or_without_an_index() {
    for index in [None, Some(IndexOptions::default())] {
        let (db, _dir) = seeded(index);
        let both = [Bson::from("big"), Bson::from("neighbour")];
        assert_eq!(ids(&db, doc! { "n": BIG }), both);
        assert_eq!(ids(&db, doc! { "n": NEIGHBOUR }), both);
        // A strict bound can't separate them either.
        assert!(ids(&db, doc! { "n": { "$gt": NEIGHBOUR } }).is_empty());
    }
}

#[test]
fn updates_and_deletes_reach_the_neighbour() {
    for index in [None, Some(IndexOptions::default())] {
        let (db, _dir) = seeded(index);
        let txn = db.begin(false).unwrap();
        let c = db.collection(COLLECTION);
        let updated = c
            .find(doc! { "n": BIG })
            .update(doc! { "$set": { "hit": true } })
            .execute(&txn)
            .unwrap();
        assert_eq!(updated.affected, 2);
        let deleted = c.find(doc! { "n": BIG }).delete().execute(&txn).unwrap();
        assert_eq!(deleted.affected, 2);
    }
}

#[test]
fn strings_stay_exact() {
    let (db, _dir) = seeded(None);
    assert_eq!(ids(&db, doc! { "s": BIG.to_string() }), [Bson::from("big")]);
}

/// Stored values are never rounded, but a covered scan answers from the index,
/// which holds only the `f64`.
#[test]
fn stored_values_are_exact_but_covered_projections_round() {
    let values = |db: &Database<MemoryStore>| -> Vec<i64> {
        let txn = db.begin(true).unwrap();
        db.collection(COLLECTION)
            .query(&format!("SELECT VALUE c.n FROM c WHERE c.n = {BIG}"))
            .iter::<i64>(&txn)
            .unwrap()
            .map(|v| v.unwrap())
            .collect()
    };
    let (db, _dir) = seeded(None);
    assert_eq!(values(&db), [BIG, NEIGHBOUR]);
    let (db, _dir) = seeded(Some(IndexOptions::default()));
    assert_eq!(values(&db), [NEIGHBOUR, NEIGHBOUR]);

    let txn = db.begin(true).unwrap();
    let stored: Vec<i64> = db
        .collection(COLLECTION)
        .find(doc! { "_id": "big" })
        .iter_raw(&txn)
        .unwrap()
        .map(|row| row.unwrap().get_i64("n").unwrap())
        .collect();
    assert_eq!(stored, [BIG]);
}

/// A unique index compares as a filter does (`f64`), so it rejects the second
/// neighbour as a duplicate: the accepted cost of the f64 model past 2^53.
#[test]
fn unique_index_rejects_the_second_neighbour() {
    let (db, _dir) = temp_db();
    create_collection(&db, COLLECTION);
    let txn = db.begin(false).unwrap();
    let c = db.collection(COLLECTION);
    c.indexes()
        .create("n", IndexOptions::unique())
        .execute(&txn)
        .unwrap();
    c.insert_one(doc! { "_id": "neighbour", "n": NEIGHBOUR })
        .execute(&txn)
        .unwrap();
    let err = c.insert_one(doc! { "_id": "big", "n": BIG }).execute(&txn);
    assert!(
        matches!(err, Err(slate_db::DbError::UniqueViolation { .. })),
        "{err:?}"
    );
    // As strings the two values are distinct.
    c.insert_one(doc! { "_id": "s", "n": NEIGHBOUR.to_string() })
        .execute(&txn)
        .unwrap();
    c.insert_one(doc! { "_id": "t", "n": BIG.to_string() })
        .execute(&txn)
        .unwrap();
}

/// `_id` equality is a key lookup on the exact stored bytes. Every other `_id`
/// filter compares as `f64`, like any field.
#[test]
fn id_equality_is_exact_but_other_id_filters_are_not() {
    let (db, _dir) = temp_db();
    create_collection(&db, COLLECTION);
    let txn = db.begin(false).unwrap();
    db.collection(COLLECTION)
        .insert_many(vec![doc! { "_id": NEIGHBOUR }, doc! { "_id": BIG }])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    let both = [Bson::from(NEIGHBOUR), Bson::from(BIG)];
    assert_eq!(ids(&db, doc! {}), both);
    assert_eq!(ids(&db, doc! { "_id": BIG }), [Bson::from(BIG)]);
    assert_eq!(ids(&db, doc! { "_id": { "$eq": BIG } }), [Bson::from(BIG)]);
    assert_eq!(ids(&db, doc! { "_id": { "$gte": BIG } }), both);
    assert_eq!(
        ids(&db, doc! { "$or": [{ "_id": BIG }, { "_id": "x" }] }),
        both
    );

    let txn = db.begin(false).unwrap();
    let deleted = db
        .collection(COLLECTION)
        .find(doc! { "_id": BIG })
        .delete()
        .execute(&txn)
        .unwrap();
    assert_eq!(deleted.affected, 1);
    txn.commit().unwrap();
    assert_eq!(ids(&db, doc! {}), [Bson::from(NEIGHBOUR)]);
}

/// Exact means the value, not the type: an `_id` lookup matches across numeric
/// types like any other field (#88).
#[test]
fn id_equality_matches_across_number_types() {
    let (db, _dir) = temp_db();
    create_collection(&db, COLLECTION);
    let txn = db.begin(false).unwrap();
    db.collection(COLLECTION)
        .insert_one(doc! { "_id": 5_i32, "n": 5_i32 })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    for field in ["n", "_id"] {
        for five in [Bson::Int32(5), Bson::Int64(5), Bson::Double(5.0)] {
            assert_eq!(ids(&db, doc! { field: five }), [Bson::Int32(5)]);
        }
    }
}
