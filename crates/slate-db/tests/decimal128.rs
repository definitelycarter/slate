//! `Decimal128` (`$numberDecimal`) is readable through eval, not just stored.
//!
//! Regression for the bug where a stored decimal was invisible to per-field
//! evaluation: it projected as missing, never matched a comparison, and made
//! aggregates return nothing — even though `find` (raw passthrough) returned it
//! fine. slate evaluates numbers in one f64 tower, so a decimal participates by
//! its f64 value (comparisons/sorts exact for these magnitudes; SUM/AVG return a
//! double). The stored value stays a real `Decimal128` — `find` round-trips it.

use bson::{Bson, Decimal128, doc, rawdoc};
use slate_db::{Database, DatabaseBuilder};
use slate_store::MemoryStore;

fn dec(s: &str) -> Decimal128 {
    s.parse().unwrap()
}

fn seeded() -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("items").execute(&txn).unwrap();
    db.collection("items")
        .insert_many(vec![
            doc! { "_id": "1", "price": dec("10.00") },
            doc! { "_id": "2", "price": dec("25.50") },
            doc! { "_id": "3", "price": dec("100.00") },
        ])
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn ids(db: &Database<MemoryStore>, sql: &str) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    let out = db
        .collection("items")
        .query(sql)
        .iter::<String>(&txn)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    txn.rollback().unwrap();
    out
}

fn one_f64(db: &Database<MemoryStore>, sql: &str) -> f64 {
    let txn = db.begin(true).unwrap();
    let v = db
        .collection("items")
        .query(sql)
        .iter::<f64>(&txn)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    txn.rollback().unwrap();
    v
}

fn one_bson(db: &Database<MemoryStore>, sql: &str) -> Bson {
    let txn = db.begin(true).unwrap();
    let v = db
        .collection("items")
        .query(sql)
        .iter::<Bson>(&txn)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    txn.rollback().unwrap();
    v
}

#[test]
fn projection_returns_the_decimal_not_undefined() {
    let db = seeded();
    // The headline regression: a bare projected decimal field used to vanish.
    assert_eq!(
        one_bson(&db, r#"SELECT VALUE c.price FROM c WHERE c._id = "2""#),
        Bson::Decimal128(dec("25.50"))
    );
}

#[test]
fn comparison_filters_on_decimal_value() {
    let db = seeded();
    // Used to return zero rows because the decimal read as undefined.
    assert_eq!(
        ids(&db, "SELECT VALUE c._id FROM c WHERE c.price > 20"),
        vec!["2", "3"]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT VALUE c._id FROM c WHERE c.price > 20 AND c.price < 100"
        ),
        vec!["2"]
    );
    // Decimal compared against a double literal, too.
    assert_eq!(
        ids(&db, "SELECT VALUE c._id FROM c WHERE c.price >= 25.5"),
        vec!["2", "3"]
    );
}

#[test]
fn order_by_sorts_decimals() {
    let db = seeded();
    assert_eq!(
        ids(&db, "SELECT VALUE c._id FROM c ORDER BY c.price DESC"),
        vec!["3", "2", "1"]
    );
    assert_eq!(
        ids(&db, "SELECT VALUE c._id FROM c ORDER BY c.price"),
        vec!["1", "2", "3"]
    );
}

#[test]
fn aggregates_over_decimals() {
    let db = seeded();
    // SUM/AVG collapse to a documented double.
    assert!((one_f64(&db, "SELECT VALUE SUM(c.price) FROM c") - 135.5).abs() < 1e-9);
    assert!((one_f64(&db, "SELECT VALUE AVG(c.price) FROM c") - 135.5 / 3.0).abs() < 1e-9);
    // MIN/MAX preserve the winning value's original type (Decimal128).
    assert_eq!(
        one_bson(&db, "SELECT VALUE MIN(c.price) FROM c"),
        Bson::Decimal128(dec("10.00"))
    );
    assert_eq!(
        one_bson(&db, "SELECT VALUE MAX(c.price) FROM c"),
        Bson::Decimal128(dec("100.00"))
    );
}

#[test]
fn find_still_round_trips_the_raw_decimal() {
    let db = seeded();
    let txn = db.begin(true).unwrap();
    // find returns the stored document untouched — the decimal is intact.
    let found = db
        .collection("items")
        .find(rawdoc! { "_id": "3" })
        .iter_raw(&txn)
        .unwrap()
        .next()
        .transpose()
        .unwrap()
        .expect("doc 3");
    assert_eq!(
        found.get("price").unwrap(),
        Some(bson::raw::RawBsonRef::Decimal128(dec("100.00")))
    );
    // and the Mongo filter surface compares decimals just like SQL does.
    let n = db
        .collection("items")
        .find(rawdoc! { "price": { "$gt": 20 } })
        .iter_raw(&txn)
        .unwrap()
        .count();
    assert_eq!(n, 2);
    txn.rollback().unwrap();
}

/// One document with an integer-valued, fractional, NaN and Infinity decimal.
fn seeded_scalars() -> Database<MemoryStore> {
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("items").execute(&txn).unwrap();
    db.collection("items")
        .insert_one(doc! {
            "_id": "s",
            "int": dec("4"),
            "frac": dec("-2.5"),
            "nan": dec("NaN"),
            "inf": dec("Infinity"),
        })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();
    db
}

fn one(db: &Database<MemoryStore>, expr: &str) -> Bson {
    one_bson(db, &format!("SELECT VALUE {expr} FROM c"))
}

fn is_nan_double(b: &Bson) -> bool {
    matches!(b, Bson::Double(f) if f.is_nan())
}

#[test]
fn scalar_functions_read_a_decimal_as_its_f64_value() {
    // Regression for #80: these used to return undefined (no rows) while
    // `c.frac + 1` read the same decimal as a number.
    let db = seeded_scalars();
    assert_eq!(one(&db, "c.frac + 1"), Bson::Double(-1.5));

    assert_eq!(one(&db, "ABS(c.int)"), Bson::Double(4.0));
    assert_eq!(one(&db, "ABS(c.frac)"), Bson::Double(2.5));
    assert_eq!(one(&db, "ABS(c.inf)"), Bson::Double(f64::INFINITY));
    assert!(is_nan_double(&one(&db, "ABS(c.nan)")));

    assert_eq!(one(&db, "FLOOR(c.int)"), Bson::Double(4.0));
    assert_eq!(one(&db, "FLOOR(c.frac)"), Bson::Double(-3.0));
    assert_eq!(one(&db, "FLOOR(c.inf)"), Bson::Double(f64::INFINITY));
    assert!(is_nan_double(&one(&db, "FLOOR(c.nan)")));

    assert_eq!(one(&db, "SQRT(c.int)"), Bson::Double(2.0));
    assert!(is_nan_double(&one(&db, "SQRT(c.frac)")));
    assert_eq!(one(&db, "SQRT(c.inf)"), Bson::Double(f64::INFINITY));
    assert!(is_nan_double(&one(&db, "SQRT(c.nan)")));

    // TOSTRING keeps the decimal's own string rather than its f64 form.
    assert_eq!(one(&db, "TOSTRING(c.int)"), Bson::String("4".into()));
    assert_eq!(one(&db, "TOSTRING(c.frac)"), Bson::String("-2.5".into()));
    assert_eq!(one(&db, "TOSTRING(c.nan)"), Bson::String("NaN".into()));
    assert_eq!(one(&db, "TOSTRING(c.inf)"), Bson::String("Infinity".into()));

    for field in ["int", "frac", "nan", "inf"] {
        assert_eq!(
            one(&db, &format!("IS_PRIMITIVE(c.{field})")),
            Bson::Boolean(true),
            "{field}"
        );
        assert_eq!(
            one(&db, &format!("IS_NUMBER(c.{field})")),
            Bson::Boolean(true),
            "{field}"
        );
    }
}

#[test]
fn vector_and_geo_functions_read_decimal_numbers() {
    // Regression for #119: a decimal vector element or GeoJSON coordinate made
    // `VECTORDISTANCE` and the `ST_*` functions undefined.
    let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("items").execute(&txn).unwrap();
    db.collection("items")
        .insert_one(doc! {
            "_id": "g",
            "v": [dec("1"), dec("2"), dec("3")],
            "vnan": [dec("NaN"), dec("1"), dec("1")],
            "here": { "type": "Point", "coordinates": [dec("-84.388"), dec("33.756")] },
            "there": { "type": "Point", "coordinates": [dec("-122.335"), dec("47.608")] },
            "bad": { "type": "Point", "coordinates": [dec("Infinity"), dec("0")] },
            "box": { "type": "Polygon", "coordinates": [[
                [dec("-85"), dec("33")], [dec("-84"), dec("33")], [dec("-84"), dec("34")],
                [dec("-85"), dec("34")], [dec("-85"), dec("33")],
            ]] },
        })
        .execute(&txn)
        .unwrap();
    txn.commit().unwrap();

    assert_eq!(
        one(&db, "VECTORDISTANCE(c.v, [4, 5, 6], 'dotproduct')"),
        Bson::Double(32.0)
    );
    assert_eq!(
        one(&db, "VECTORDISTANCE(c.v, [1.0, 2.0, 3.0], 'euclidean')"),
        Bson::Double(0.0)
    );
    assert!(is_nan_double(&one(
        &db,
        "VECTORDISTANCE(c.vnan, [1, 1, 1], 'dotproduct')"
    )));

    let as_doubles = "{'type': 'Point', 'coordinates': [-122.335, 47.608]}";
    assert_eq!(
        one(&db, "ST_DISTANCE(c.here, c.there)"),
        one(
            &db,
            &format!(
                "ST_DISTANCE({{'type': 'Point', 'coordinates': [-84.388, 33.756]}}, {as_doubles})"
            )
        )
    );
    assert_eq!(one(&db, "ST_WITHIN(c.here, c.box)"), Bson::Boolean(true));
    assert_eq!(
        one(&db, "ST_INTERSECTS(c.box, c.here)"),
        Bson::Boolean(true)
    );
    assert_eq!(one(&db, "ST_ISVALID(c.box)"), Bson::Boolean(true));
    assert!(matches!(one(&db, "ST_AREA(c.box)"), Bson::Double(a) if a > 0.0));
    // An infinite decimal coordinate is out of range, as an infinite double is.
    assert_eq!(one(&db, "ST_ISVALID(c.bad)"), Bson::Boolean(false));
}
