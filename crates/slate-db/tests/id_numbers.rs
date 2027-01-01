//! Numeric `_id`s (#88). A stored key includes the BSON type, but `=` compares
//! numbers by value, so a lookup has to try every type the id could be stored as:
//! from `find` and SQL, in lists, and in updates and deletes, without reaching a
//! neighbouring integer past 2^53.

use bson::{Bson, Document, doc};
use slate_db::{Database, DatabaseBuilder};
use slate_store::MemoryStore;

const TWO_53: i64 = 1 << 53;
/// 2^63, which `i64::MAX` rounds to as an `f64`.
const TWO_63: f64 = 9_223_372_036_854_775_808.0;

type Db = Database<MemoryStore>;

/// One document per id, in order: `n` is its position.
fn seed(ids: &[Bson]) -> Db {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    let docs: Vec<_> = ids
        .iter()
        .enumerate()
        .map(|(n, id)| doc! { "_id": id.clone(), "n": n as i32 })
        .collect();
    db.collection("t").insert_many(docs).execute(&txn).unwrap();
    txn.commit().unwrap();
    db
}

/// The sorted `n` of every match. Keeps repeats, so a document returned twice shows.
fn find(db: &Db, filter: Document) -> Vec<i32> {
    let txn = db.begin(true).unwrap();
    let rows = db.collection("t").find(filter).iter_raw(&txn).unwrap();
    let mut ns: Vec<i32> = rows.map(|r| r.unwrap().get_i32("n").unwrap()).collect();
    ns.sort();
    ns
}

fn sql(db: &Db, filter: &str) -> Vec<i32> {
    let txn = db.begin(true).unwrap();
    let query = format!("SELECT VALUE c.n FROM c WHERE {filter}");
    let c = db.collection("t");
    let query = c.query(query.as_str());
    let rows = query.iter::<i32>(&txn).unwrap();
    let mut ns: Vec<i32> = rows.map(|r| r.unwrap()).collect();
    ns.sort();
    ns
}

/// The same filter answered by a scan, forced by an unindexed branch that is never
/// true.
fn scan(db: &Db, filter: Document) -> Vec<i32> {
    let forced = doc! { "$or": [filter, { "nope": true }] };
    assert!(!is_key_lookup(&explain(db, forced.clone())));
    find(db, forced)
}

fn explain(db: &Db, filter: Document) -> String {
    let txn = db.begin(true).unwrap();
    db.collection("t").find(filter).explain(&txn).unwrap()
}

fn explain_sql(db: &Db, filter: &str) -> String {
    let txn = db.begin(true).unwrap();
    let query = format!("SELECT VALUE c.n FROM c WHERE {filter}");
    db.collection("t")
        .query(query.as_str())
        .explain(&txn)
        .unwrap()
}

/// `id` as a SQL literal, where that is planned as an equality: a negative number is
/// a negation, and a `@param` isn't planned at all (#23), so both scan.
fn literal(id: &Bson) -> Option<String> {
    match id {
        Bson::Int32(n) if *n >= 0 => Some(n.to_string()),
        Bson::Int64(n) if *n >= 0 => Some(n.to_string()),
        Bson::Double(f) if f.is_finite() && f.is_sign_positive() => Some(format!("{f:?}")),
        Bson::Boolean(b) => Some(b.to_string()),
        Bson::String(s) => Some(format!("'{s}'")),
        _ => None,
    }
}

fn is_key_lookup(plan: &str) -> bool {
    plan.contains("KeyLookup") && !plan.lines().any(|l| l.trim_start().starts_with("Scan"))
}

fn delete(db: &Db, filter: Document) -> u64 {
    let txn = db.begin(false).unwrap();
    let result = db
        .collection("t")
        .find(filter)
        .delete()
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    result.affected
}

/// `n` as each type that holds it.
fn forms(n: i32) -> [Bson; 3] {
    [
        Bson::Int32(n),
        Bson::Int64(n.into()),
        Bson::Double(n.into()),
    ]
}

#[test]
fn an_id_is_found_whichever_type_it_was_stored_as() {
    for n in [1, 0, -7, i32::MAX, i32::MIN] {
        for stored in forms(n) {
            let db = seed(&["other".into(), stored.clone(), Bson::Int32(2)]);
            for asked in forms(n) {
                let what = format!("stored {stored:?}, asked {asked:?}");
                let filter = doc! { "_id": asked.clone() };
                assert!(is_key_lookup(&explain(&db, filter.clone())), "{what}");
                assert_eq!(find(&db, filter), [1], "{what}");
                assert_eq!(delete(&db_of(&stored), doc! { "_id": asked }), 1, "{what}");
            }
            for literal in [format!("{n}"), format!("{n}.0")] {
                for filter in [
                    format!("c._id = {literal}"),
                    format!("{literal} = c._id"),
                    format!("c._id IN ('x', {literal})"),
                ] {
                    assert_eq!(sql(&db, &filter), [1], "{stored:?}: {filter}");
                    // A negative literal is a negation, so it scans.
                    let plan = explain_sql(&db, &filter);
                    assert_eq!(is_key_lookup(&plan), n >= 0, "{filter}: {plan}");
                }
            }
        }
    }
}

fn db_of(id: &Bson) -> Db {
    seed(std::slice::from_ref(id))
}

/// Every id a store can hold around the edges, each as its own document.
fn awkward() -> Vec<Bson> {
    let mut ids: Vec<Bson> = forms(1).into();
    ids.extend(forms(0));
    ids.extend([
        Bson::Double(-0.0),
        Bson::Double(1.5),
        Bson::Double(f64::NAN),
        Bson::Double(f64::INFINITY),
        Bson::Double(f64::NEG_INFINITY),
        Bson::Double(1e300),
        Bson::Int64(TWO_53 - 1),
        Bson::Double((TWO_53 - 1) as f64),
        Bson::Int64(TWO_53),
        Bson::Double(TWO_53 as f64),
        Bson::Int64(TWO_53 + 1),
        Bson::Int64(-TWO_53),
        Bson::Int64(-TWO_53 - 1),
        Bson::Int64(i64::MAX),
        Bson::Int64(i64::MAX - 1),
        Bson::Double(TWO_63),
        Bson::Int64(i64::MIN),
        Bson::Int64(i64::MIN + 1),
        Bson::Double(-TWO_63),
        Bson::Boolean(true),
        Bson::DateTime(bson::DateTime::from_millis(1)),
        "1".into(),
    ]);
    ids
}

/// Every pair of awkward ids as a list returns what a scan returns, each document
/// once, whether it is looked up or not.
#[test]
fn every_list_matches_a_scan() {
    let ids = awkward();
    let db = seed(&ids);
    let mut looked_up = 0;
    for x in &ids {
        for y in &ids {
            let filter = doc! { "_id": { "$in": [x.clone(), y.clone()] } };
            let plan = explain(&db, filter.clone());
            looked_up += usize::from(is_key_lookup(&plan));
            let expected = scan(&db, filter.clone());
            assert_eq!(find(&db, filter), expected, "{x:?}, {y:?}");
            let (Some(x), Some(y)) = (literal(x), literal(y)) else {
                continue;
            };
            for list in [
                format!("c._id IN ({x}, {y})"),
                format!("c._id = {x} OR {y} = c._id"),
            ] {
                assert_eq!(sql(&db, &list), expected, "{list}");
                let sql_plan = explain_sql(&db, &list);
                assert_eq!(is_key_lookup(&sql_plan), is_key_lookup(&plan), "{list}");
            }
        }
    }
    // The 11 values from 2^53 to 2^63 in size keep any list they are in scanning,
    // and so does NaN, which `find` doesn't plan as an equality.
    let exact = ids.len() - 12;
    assert_eq!(looked_up, exact * exact);
}

/// A lone equality matches a scan below 2^53, and past every `i64`. In between it
/// returns only documents whose id is exactly that value.
#[test]
fn a_single_equality_is_exact() {
    let ids = awkward();
    let db = seed(&ids);
    let at = |wanted: &[Bson]| -> Vec<i32> {
        let found = wanted.iter().map(|w| ids.iter().position(|id| id == w));
        found.map(|n| n.unwrap() as i32).collect()
    };
    let two_53 = [Bson::Int64(TWO_53), Bson::Double(TWO_53 as f64)];
    let min = [Bson::Int64(i64::MIN), Bson::Double(-TWO_63)];
    for id in &ids {
        let got = find(&db, doc! { "_id": id.clone() });
        let expected = match id {
            id if two_53.contains(id) => at(&two_53),
            id if min.contains(id) => at(&min),
            Bson::Int64(n) if n.unsigned_abs() >= TWO_53 as u64 => at(std::slice::from_ref(id)),
            Bson::Double(f) if *f == TWO_63 => at(std::slice::from_ref(id)),
            _ => scan(&db, doc! { "_id": id.clone() }),
        };
        assert_eq!(got, expected, "{id:?}");
        if let Some(literal) = literal(id) {
            assert_eq!(sql(&db, &format!("c._id = {literal}")), expected, "{id:?}");
        }
        // `find` doesn't plan an equality with NaN as one, so it scans.
        let nan = matches!(id, Bson::Double(f) if f.is_nan());
        let plan = explain(&db, doc! { "_id": id.clone() });
        assert_eq!(is_key_lookup(&plan), !nan, "{id:?}");
    }
    assert!(find(&db, doc! { "_id": f64::NAN }).is_empty());
}

#[test]
fn a_delete_past_2_53_spares_the_neighbours() {
    let ids = [
        Bson::Int64(TWO_53),
        Bson::Int64(TWO_53 + 1),
        Bson::Int64(i64::MAX - 1),
        Bson::Int64(i64::MAX),
    ];
    for (asked, left) in [
        (Bson::Int64(TWO_53), vec![1, 2, 3]),
        (Bson::Double(TWO_53 as f64), vec![1, 2, 3]),
        (Bson::Int64(TWO_53 + 1), vec![0, 2, 3]),
        (Bson::Int64(i64::MAX), vec![0, 1, 2]),
        (Bson::Double(TWO_63), vec![0, 1, 2, 3]),
    ] {
        let db = seed(&ids);
        delete(&db, doc! { "_id": asked.clone() });
        assert_eq!(find(&db, doc! {}), left, "{asked:?}");
    }
}

/// A `Decimal128` can't be an id, so an equality with one is answered by a scan.
#[test]
fn a_decimal_equality_scans_and_matches() {
    let db = seed(&forms(1));
    let one: Bson = Bson::Decimal128("1.0".parse().unwrap());
    let filter = doc! { "_id": one.clone() };
    assert!(!is_key_lookup(&explain(&db, filter.clone())));
    assert_eq!(find(&db, filter), [0, 1, 2]);

    let txn = db.begin(false).unwrap();
    let insert = db
        .collection("t")
        .insert_one(doc! { "_id": one })
        .execute(&txn);
    assert!(insert.is_err());
}

/// Ids that differ only in type are separate documents, and one equality or list
/// changes each of them once.
#[test]
fn update_and_delete_reach_every_type_once() {
    for filter in [
        doc! { "_id": 1_i64 },
        doc! { "_id": { "$in": [1, 1.0, 1_i64, "gone"] } },
    ] {
        let mut ids: Vec<Bson> = forms(1).into();
        ids.push(Bson::Int32(2));
        let db = seed(&ids);

        let txn = db.begin(false).unwrap();
        let c = db.collection("t");
        let update = c.find(filter.clone()).update(doc! { "$inc": { "n": 10 } });
        assert!(is_key_lookup(&update.explain(&txn).unwrap()));
        assert_eq!(update.execute(&txn).unwrap().affected, 3);
        txn.commit().unwrap();
        assert_eq!(find(&db, doc! {}), [3, 10, 11, 12]);

        assert_eq!(delete(&db, filter), 3);
        assert_eq!(find(&db, doc! {}), [3]);
    }
}

/// A write limited to one document takes the id with the type as given, when there
/// is one.
#[test]
fn a_single_document_write_prefers_the_type_as_given() {
    let mut ids: Vec<Bson> = forms(0).into();
    ids.push(Bson::Double(-0.0));
    for (n, id) in ids.iter().enumerate() {
        let db = seed(&ids);
        let txn = db.begin(false).unwrap();
        let c = db.collection("t");
        let find_id = || c.find(doc! { "_id": id.clone() });
        let update = find_id().update(doc! { "$set": { "hit": true } }).one();
        assert_eq!(update.execute(&txn).unwrap().affected, 1);
        assert_eq!(find_id().delete().one().execute(&txn).unwrap().affected, 1);
        txn.commit().unwrap();
        let left: Vec<i32> = (0..4).filter(|other| *other != n as i32).collect();
        assert_eq!(find(&db, doc! {}), left, "{id:?}");
        assert!(find(&db, doc! { "hit": true }).is_empty(), "{id:?}");
    }
}

/// Replacing through an equal id of another type keeps the stored id, and so
/// doesn't leave a second document behind.
#[test]
fn replace_keeps_the_stored_id_type() {
    let db = seed(&[Bson::Int32(1)]);
    let txn = db.begin(false).unwrap();
    db.collection("t")
        .find(doc! { "_id": 1_i64 })
        .replace(doc! { "_id": 1_i64, "n": 5 })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    let txn = db.begin(true).unwrap();
    let rows = db.collection("t").find(doc! {}).iter_raw(&txn).unwrap();
    let rows: Vec<_> = rows.map(|r| r.unwrap()).collect();
    assert_eq!(rows, [bson::rawdoc! { "_id": 1_i32, "n": 5 }]);
}

/// Beside another `_id` condition, whichever is looked up, the other filters.
#[test]
fn a_numeric_id_inside_an_and() {
    let db = seed(&awkward());
    for other in [
        doc! { "_id": { "$in": [1, 1.5] } },
        doc! { "_id": { "$gte": 1 } },
        doc! { "_id": "1" },
        doc! { "n": { "$gte": 1 } },
        doc! { "_id": f64::NAN },
    ] {
        let filter = doc! { "$and": [{ "_id": 1 }, other] };
        assert!(is_key_lookup(&explain(&db, filter.clone())));
        assert_eq!(
            find(&db, filter.clone()),
            scan(&db, filter.clone()),
            "{filter}"
        );
    }
}
