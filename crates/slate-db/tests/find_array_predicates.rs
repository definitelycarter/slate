//! Mongo `find` predicates that, like equality, match a field's value **or any
//! element of an array value**: regex (`{s: /x/}`, `$regex`; issue #94) and the
//! range operators (`{n: {$gt: 10}}`; issue #93).
//!
//! A scalar index on the field holds no entry for a document whose value is an
//! array, so an index alone can't find the documents only an element matches.
//! Every filter here must give the same answer with and without an index —
//! scalar, compound (leading the field), scalar plus the `.[]` element index,
//! and the element index alone — on the memory and the redb store. The EXPLAIN
//! tests pin which plan each shape gets.

use bson::{Bson, Document, RawDocumentBuf, doc, rawdoc};
use slate_db::v2::IndexOptions;
use slate_db::{Database, DatabaseBuilder};
use slate_store::{MemoryStore, RedbStore, Store};

/// How the filtered field `f` (`s` or `n`) is indexed.
#[derive(Clone, Copy, Debug)]
enum Setup {
    None,
    Scalar,
    /// Compound index on `[f, "g"]`.
    Compound,
    /// A scalar index on `f` and the element index `f.[]`.
    ScalarAndElements,
    /// The element index `f.[]` alone.
    Elements,
}

const SETUPS: [Setup; 5] = [
    Setup::None,
    Setup::Scalar,
    Setup::Compound,
    Setup::ScalarAndElements,
    Setup::Elements,
];

fn re(pattern: &str, options: &str) -> bson::Regex {
    bson::Regex {
        pattern: pattern.to_string().try_into().unwrap(),
        options: options.to_string().try_into().unwrap(),
    }
}

/// One document per shape `s` can take: strings, arrays of strings (and of
/// mixed types), a stored regex value, and the non-matching shapes.
fn docs() -> Vec<Document> {
    vec![
        doc! { "_id": "str_x", "s": "x", "g": 1 },
        doc! { "_id": "str_X", "s": "aXb", "g": 2 },
        doc! { "_id": "str_other", "s": "abc", "g": 3 },
        doc! { "_id": "arr_x", "s": ["no", "xylophone"], "g": 4 },
        doc! { "_id": "arr_X", "s": ["Xenon"], "g": 5 },
        doc! { "_id": "arr_other", "s": ["abc", 7], "g": 6 },
        doc! { "_id": "arr_nested", "s": [["x"]], "g": 7 },
        doc! { "_id": "num", "s": 7, "g": 8 },
        doc! { "_id": "null", "s": Bson::Null, "g": 9 },
        doc! { "_id": "missing", "g": 10 },
        doc! { "_id": "empty", "s": [], "g": 11 },
        doc! { "_id": "regex_value", "s": re("x", "i"), "g": 12 },
    ]
}

fn create_indexes<S: Store>(
    db: &Database<S>,
    txn: &slate_db::DatabaseTransaction<'_, S>,
    setup: Setup,
    field: &str,
) {
    let coll = db.collection("t");
    let idx = coll.indexes();
    let create = |name: &str| {
        idx.create(name, IndexOptions::default())
            .execute(txn)
            .unwrap()
    };
    let elements = format!("{field}.[]");
    match setup {
        Setup::None => {}
        Setup::Scalar => create(field),
        Setup::Compound => idx
            .create([field, "g"], IndexOptions::default())
            .execute(txn)
            .unwrap(),
        Setup::ScalarAndElements => {
            create(field);
            create(&elements);
        }
        Setup::Elements => create(&elements),
    }
}

/// `t` holding `docs`, `field` indexed per `setup`, its indexes created before
/// (`index_first`, the maintenance path) or after (the backfill path) the
/// insert.
fn seed<S: Store + Send + Sync + 'static>(
    store: S,
    docs: Vec<Document>,
    setup: Setup,
    field: &str,
    index_first: bool,
) -> Database<S> {
    let db = DatabaseBuilder::new().open(store).unwrap();
    let txn = db.begin(false).unwrap();
    db.collections().create("t").execute(&txn).unwrap();
    if index_first {
        create_indexes(&db, &txn, setup, field);
    }
    db.collection("t").insert_many(docs).execute(&txn).unwrap();
    if !index_first {
        create_indexes(&db, &txn, setup, field);
    }
    txn.commit().unwrap();
    db
}

fn find_ids<S: Store>(db: &Database<S>, filter: &RawDocumentBuf) -> Vec<String> {
    let txn = db.begin(true).unwrap();
    let mut ids: Vec<String> = db
        .collection("t")
        .find(filter)
        .iter_raw(&txn)
        .unwrap()
        .map(|r| r.unwrap().get_str("_id").unwrap().to_string())
        .collect();
    txn.rollback().unwrap();
    ids.sort();
    ids
}

fn explain<S: Store>(db: &Database<S>, filter: RawDocumentBuf) -> String {
    let txn = db.begin(true).unwrap();
    let plan = db.collection("t").find(filter).explain(&txn).unwrap();
    txn.rollback().unwrap();
    plan.trim_end().to_string()
}

fn ids(list: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = list.iter().map(|s| s.to_string()).collect();
    v.sort();
    v
}

/// Regex filters on [`docs`] and what each must select.
fn regex_cases() -> Vec<(RawDocumentBuf, Vec<String>)> {
    vec![
        // Issue #94: a bare regex is a pattern match on the string or any
        // string element (it used to compare as a value and match nothing).
        (rawdoc! { "s": re("x", "") }, ids(&["str_x", "arr_x"])),
        (
            rawdoc! { "s": re("x", "i") },
            ids(&["str_x", "str_X", "arr_x", "arr_X"]),
        ),
        // `$regex` means the same, and now matches array elements too.
        (
            rawdoc! { "s": { "$regex": "x", "$options": "i" } },
            ids(&["str_x", "str_X", "arr_x", "arr_X"]),
        ),
        (
            rawdoc! { "s": { "$regex": re("^x", "") } },
            ids(&["str_x", "arr_x"]),
        ),
        // Anchored prefixes are index-shaped (a `StringPrefix` scan).
        (
            rawdoc! { "s": re("^ab", "") },
            ids(&["str_other", "arr_other"]),
        ),
        (rawdoc! { "s": re("^X", "") }, ids(&["arr_X"])),
        (rawdoc! { "s": re("^zzz", "") }, ids(&[])),
        // Combined with another field, and inside `$or`.
        (
            rawdoc! { "s": re("^ab", ""), "g": { "$gt": 3 } },
            ids(&["arr_other"]),
        ),
        (
            rawdoc! { "$or": [{ "s": re("^X", "") }, { "g": 1 }] },
            ids(&["str_x", "arr_X"]),
        ),
        // `$eq` compares by value: only the stored regex itself matches.
        (
            rawdoc! { "s": { "$eq": re("x", "i") } },
            ids(&["regex_value"]),
        ),
        (rawdoc! { "s": { "$eq": re("x", "") } }, ids(&[])),
        // A trailing `.[]` tests array elements only.
        (rawdoc! { "s.[]": re("^x", "") }, ids(&["arr_x"])),
        (rawdoc! { "s.[]": { "$regex": "^ab" } }, ids(&["arr_other"])),
    ]
}

fn check_regex<S: Store + Send + Sync + 'static>(make: &dyn Fn() -> S) {
    for setup in SETUPS {
        for index_first in [true, false] {
            let db = seed(make(), docs(), setup, "s", index_first);
            for (filter, want) in regex_cases() {
                assert_eq!(
                    find_ids(&db, &filter),
                    want,
                    "{filter:?} with {setup:?} (index_first={index_first})"
                );
            }
        }
    }
}

/// Run `f` with a factory of fresh redb stores, each in its own temp dir (kept
/// alive until `f` returns).
fn with_redb(f: impl FnOnce(&dyn Fn() -> RedbStore)) {
    let dirs = std::cell::RefCell::new(Vec::new());
    let make = || {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(&dir.path().join("db.redb")).unwrap();
        dirs.borrow_mut().push(dir);
        store
    };
    f(&make);
}

#[test]
fn regex_matches_strings_and_elements_memory() {
    check_regex(&MemoryStore::new);
}

#[test]
fn regex_matches_strings_and_elements_redb() {
    with_redb(|make| check_regex(make));
}

/// `$in` with a regex entry stays rejected (MongoDB matches each as a pattern,
/// which isn't translated), rather than silently comparing by value.
#[test]
fn in_with_regex_is_rejected() {
    let db = seed(MemoryStore::new(), docs(), Setup::None, "s", true);
    let txn = db.begin(true).unwrap();
    let err = db
        .collection("t")
        .find(rawdoc! { "s": { "$in": [re("x", "")] } })
        .iter_raw(&txn)
        .err()
        .expect("$in with a regex must error");
    assert!(err.to_string().contains("regex inside $in"), "{err}");
}

/// A regex whose pattern or flags don't compile is an error, not a silent
/// no-match.
#[test]
fn invalid_regex_is_rejected() {
    let db = seed(MemoryStore::new(), docs(), Setup::None, "s", true);
    let txn = db.begin(true).unwrap();
    for bad in [re("(", ""), re("x", "l")] {
        let err = db
            .collection("t")
            .find(rawdoc! { "s": bad })
            .iter_raw(&txn)
            .err()
            .expect("an invalid regex must error");
        assert!(err.to_string().contains("invalid $regex"), "{err}");
    }
}

/// Where no document's `s` is an array, an anchored regex keeps the plain
/// prefix scan on the scalar index, as before — the array half is dropped once
/// the field is confirmed array-free.
#[test]
fn array_free_field_keeps_the_prefix_scan() {
    let scalars = vec![
        doc! { "_id": "a", "s": "abc" },
        doc! { "_id": "b", "s": "xyz" },
    ];
    let db = seed(MemoryStore::new(), scalars, Setup::Scalar, "s", true);
    assert_eq!(
        explain(&db, rawdoc! { "s": re("^ab", "") }),
        "Project c\n  Filter REGEXMATCH(c.s, \"^ab\")\n    KeyLookup default_cf.t\n      \
         IndexScan default_cf.t.s starts with \"ab\" forward"
    );
    assert_eq!(find_ids(&db, &rawdoc! { "s": re("^ab", "") }), ids(&["a"]));
}

/// Where some `s` is an array, the scalar prefix scan alone would miss it: with
/// an `s.[]` element index the two scans are unioned (deduped) and rechecked;
/// without one the filter scans.
#[test]
fn array_valued_field_unions_the_element_scan_or_scans() {
    let db = seed(
        MemoryStore::new(),
        docs(),
        Setup::ScalarAndElements,
        "s",
        true,
    );
    assert_eq!(
        explain(&db, rawdoc! { "s": re("^ab", "") }),
        "Project c\n  Filter REGEXMATCH(c.s, \"^ab\") OR ARRAY_ANY_REGEXMATCH(c.s, \"^ab\")\n    \
         KeyLookup default_cf.t\n      IndexMerge OR\n        \
         IndexScan default_cf.t.s starts with \"ab\" forward\n        Distinct (ids)\n          \
         IndexScan default_cf.t.s.[] starts with \"ab\" forward"
    );

    let db = seed(MemoryStore::new(), docs(), Setup::Scalar, "s", true);
    assert_eq!(
        explain(&db, rawdoc! { "s": re("^ab", "") }),
        "Project c\n  Filter REGEXMATCH(c.s, \"^ab\") OR ARRAY_ANY_REGEXMATCH(c.s, \"^ab\")\n    \
         Scan default_cf.t"
    );

    // A trailing `.[]` path seeks the element index alone.
    let db = seed(MemoryStore::new(), docs(), Setup::Elements, "s", true);
    assert_eq!(
        explain(&db, rawdoc! { "s.[]": re("^ab", "") }),
        "Project c\n  Filter ARRAY_ANY_REGEXMATCH(c.s, \"^ab\")\n    KeyLookup default_cf.t\n      \
         Distinct (ids)\n        IndexScan default_cf.t.s.[] starts with \"ab\" forward"
    );
}

// ── Range operators (issue #93) ─────────────────────────────────

/// One document per shape `n` can take: the issue's `[5, 50]`, scalars on and
/// around the bounds, arrays mixing types, NaN, null, missing and empty.
fn range_docs() -> Vec<Document> {
    vec![
        doc! { "_id": "issue", "n": [5, 50], "g": 1 },
        doc! { "_id": "scalar_5", "n": 5, "g": 2 },
        doc! { "_id": "scalar_10", "n": 10, "g": 3 },
        doc! { "_id": "scalar_15", "n": 15.5, "g": 4 },
        doc! { "_id": "scalar_50", "n": 50_i64, "g": 5 },
        doc! { "_id": "arr_15", "n": [15], "g": 6 },
        doc! { "_id": "arr_low", "n": [1, 2], "g": 7 },
        doc! { "_id": "arr_10_20", "n": [10, 20], "g": 8 },
        doc! { "_id": "arr_mixed", "n": ["x", 30, Bson::Null], "g": 9 },
        doc! { "_id": "arr_nested", "n": [[40]], "g": 10 },
        doc! { "_id": "str", "n": "abc", "g": 11 },
        doc! { "_id": "nan", "n": f64::NAN, "g": 12 },
        doc! { "_id": "arr_nan", "n": [f64::NAN], "g": 13 },
        doc! { "_id": "null", "n": Bson::Null, "g": 14 },
        doc! { "_id": "missing", "g": 15 },
        doc! { "_id": "empty", "n": [], "g": 16 },
    ]
}

/// Range filters on [`range_docs`] and what each must select (MongoDB's
/// answer, except for NaN and null, which follow `WHERE`; see the docs).
fn range_cases() -> Vec<(RawDocumentBuf, Vec<String>)> {
    vec![
        // The issue: an element (50) satisfies the bound.
        (
            rawdoc! { "n": { "$gt": 10 } },
            ids(&[
                "issue",
                "scalar_15",
                "scalar_50",
                "arr_15",
                "arr_10_20",
                "arr_mixed",
            ]),
        ),
        (rawdoc! { "n": { "$lt": 5 } }, ids(&["arr_low"])),
        // Boundaries: `$gte`/`$lte` include the bound, on scalars and elements.
        (
            rawdoc! { "n": { "$gte": 10 } },
            ids(&[
                "issue",
                "scalar_10",
                "scalar_15",
                "scalar_50",
                "arr_15",
                "arr_10_20",
                "arr_mixed",
            ]),
        ),
        (
            rawdoc! { "n": { "$lte": 5 } },
            ids(&["issue", "scalar_5", "arr_low"]),
        ),
        (rawdoc! { "n": { "$gt": 50 } }, ids(&[])),
        (
            rawdoc! { "n": { "$gte": 50.0 } },
            ids(&["issue", "scalar_50"]),
        ),
        // Two bounds are tested independently: `[5, 50]` has an element above
        // 10 and another below 20 (MongoDB's rule; one element for both is
        // `$elemMatch`). A scalar must satisfy both itself.
        (
            rawdoc! { "n": { "$gt": 10, "$lt": 20 } },
            ids(&["issue", "scalar_15", "arr_15", "arr_10_20"]),
        ),
        (
            rawdoc! { "n": { "$gt": 10, "$lt": 11 } },
            ids(&["issue", "arr_10_20"]),
        ),
        // Strings compare with strings only, in arrays too.
        (rawdoc! { "n": { "$gte": "a" } }, ids(&["arr_mixed", "str"])),
        // NaN compares with nothing, as in `WHERE`.
        (rawdoc! { "n": { "$gte": f64::NAN } }, ids(&[])),
        (rawdoc! { "n": { "$lt": f64::NAN } }, ids(&[])),
        // A null bound matches null values and elements (never a missing
        // field — MongoDB's `$gte: null` would also match `missing`).
        (
            rawdoc! { "n": { "$gte": null } },
            ids(&["arr_mixed", "null"]),
        ),
        (rawdoc! { "n": { "$gt": null } }, ids(&[])),
        // Combined with another field, and inside `$or`.
        (
            rawdoc! { "n": { "$gt": 10 }, "g": { "$lte": 6 } },
            ids(&["issue", "scalar_15", "scalar_50", "arr_15"]),
        ),
        (
            rawdoc! { "$or": [{ "n": { "$lt": 2 } }, { "g": 16 }] },
            ids(&["arr_low", "empty"]),
        ),
        // A trailing `.[]` tests elements only.
        (
            rawdoc! { "n.[]": { "$gt": 10 } },
            ids(&["issue", "arr_15", "arr_10_20", "arr_mixed"]),
        ),
        (
            rawdoc! { "n.[]": { "$lte": 5, "$gte": 2 } },
            ids(&["issue", "arr_low"]),
        ),
    ]
}

fn check_ranges<S: Store + Send + Sync + 'static>(make: &dyn Fn() -> S) {
    for setup in SETUPS {
        for index_first in [true, false] {
            let db = seed(make(), range_docs(), setup, "n", index_first);
            for (filter, want) in range_cases() {
                assert_eq!(
                    find_ids(&db, &filter),
                    want,
                    "{filter:?} with {setup:?} (index_first={index_first})"
                );
            }
        }
    }
}

#[test]
fn ranges_match_values_and_elements_memory() {
    check_ranges(&MemoryStore::new);
}

#[test]
fn ranges_match_values_and_elements_redb() {
    with_redb(|make| check_ranges(make));
}

/// A range on a `.[]` path that isn't a single trailing `.[]` is rejected,
/// not resolved to nothing.
#[test]
fn range_on_inner_multikey_path_is_rejected() {
    let db = seed(MemoryStore::new(), range_docs(), Setup::None, "n", true);
    let txn = db.begin(true).unwrap();
    let err = db
        .collection("t")
        .find(rawdoc! { "items.[].price": { "$gt": 1 } })
        .iter_raw(&txn)
        .err()
        .expect("an inner .[] range must error");
    assert!(err.to_string().contains("only a trailing .[]"), "{err}");
}

/// Update and delete filters select the same documents as `find`.
#[test]
fn ranges_select_array_documents_for_writes() {
    let db = seed(MemoryStore::new(), range_docs(), Setup::Scalar, "n", true);
    let txn = db.begin(false).unwrap();
    let updated = db
        .collection("t")
        .find(rawdoc! { "n": { "$gt": 40 } })
        .update(doc! { "$set": { "touched": true } })
        .execute(&txn)
        .unwrap()
        .affected;
    assert_eq!(updated, 2);
    let deleted = db
        .collection("t")
        .find(rawdoc! { "n": { "$lt": 3 } })
        .delete()
        .execute(&txn)
        .unwrap()
        .affected;
    assert_eq!(deleted, 1);
    txn.commit().unwrap();
    assert_eq!(
        find_ids(&db, &rawdoc! { "touched": true }),
        ids(&["issue", "scalar_50"])
    );
    assert!(find_ids(&db, &rawdoc! { "_id": "arr_low" }).is_empty());
}

/// Where no document's `n` is an array, a range keeps the plain (consumed)
/// index range scan, bounds combined, exactly as before #93.
#[test]
fn array_free_field_keeps_the_range_scan() {
    let scalars = vec![
        doc! { "_id": "a", "n": 5 },
        doc! { "_id": "b", "n": 15 },
        doc! { "_id": "c", "n": 50 },
    ];
    let db = seed(MemoryStore::new(), scalars, Setup::Scalar, "n", true);
    assert_eq!(
        explain(&db, rawdoc! { "n": { "$gt": 10, "$lt": 20 } }),
        "Project c\n  KeyLookup default_cf.t\n    IndexScan default_cf.t.n > 10, < 20 forward"
    );
    assert_eq!(
        find_ids(&db, &rawdoc! { "n": { "$gt": 10, "$lt": 20 } }),
        ids(&["b"])
    );
}

/// Where some `n` is an array, the scalar range scan alone would miss it: with
/// an `n.[]` element index each bound unions the scalar and element range
/// scans (deduped) and the filter rechecks; without one the filter scans; a
/// trailing `.[]` path seeks the element index alone.
#[test]
fn array_valued_field_unions_the_element_range_or_scans() {
    let db = seed(
        MemoryStore::new(),
        range_docs(),
        Setup::ScalarAndElements,
        "n",
        true,
    );
    assert_eq!(
        explain(&db, rawdoc! { "n": { "$gt": 10 } }),
        "Project c\n  Filter (c.n > 10) OR ARRAY_ANY_GT(c.n, 10)\n    KeyLookup default_cf.t\n      \
         IndexMerge OR\n        IndexScan default_cf.t.n > 10 forward\n        Distinct (ids)\n          \
         IndexScan default_cf.t.n.[] > 10 forward"
    );

    let db = seed(MemoryStore::new(), range_docs(), Setup::Scalar, "n", true);
    assert_eq!(
        explain(&db, rawdoc! { "n": { "$gt": 10 } }),
        "Project c\n  Filter (c.n > 10) OR ARRAY_ANY_GT(c.n, 10)\n    Scan default_cf.t"
    );

    let db = seed(MemoryStore::new(), range_docs(), Setup::Elements, "n", true);
    assert_eq!(
        explain(&db, rawdoc! { "n.[]": { "$gt": 10 } }),
        "Project c\n  Filter ARRAY_ANY_GT(c.n, 10)\n    KeyLookup default_cf.t\n      Distinct (ids)\n        \
         IndexScan default_cf.t.n.[] > 10 forward"
    );
}
