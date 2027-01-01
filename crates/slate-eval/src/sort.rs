//! The sort order of each query API: `find().sort()` and sorted `distinct`
//! follow MongoDB, SQL `ORDER BY` follows Cosmos DB.
//!
//! The rules are for sorting only. Under MongoDB's, `[1, 3]` and `[1, 5]` tie
//! (both sort by `1`), so a tie does not mean two values are equal. Equality
//! and grouping use [`values_equal`](crate::eval::values_equal) and
//! [`group_values_equal`](crate::eval::group_values_equal), and `MIN`/`MAX` use
//! [`order_bson`](crate::eval::order_bson).
//!
//! Sorting takes two steps. [`SortKey::new`] prepares each row's value once,
//! which is where the sort direction matters (MongoDB sorts an array by its
//! smallest element ascending and its largest descending). [`compare_keys`]
//! then compares prepared keys, and a descending key is the plain reverse.
//!
//! Both rules are total orders, compare numbers of every width as `f64`, and
//! put `NaN` below every other number.

use std::cmp::Ordering;

use bson::{Bson, Document};
use slate_ast::{Dialect, OrderByItem, SortDirection};

use crate::eval::{decimal_to_f64, order_f64};
use crate::value::Value;

/// One row's value for one sort key, prepared for [`compare_keys`].
#[derive(Debug)]
pub struct SortKey(Value);

impl SortKey {
    /// Prepare `value` to be sorted in `direction` under `dialect`'s rule.
    ///
    /// - [`Dialect::Mongo`]: a missing value becomes null, and an array becomes
    ///   its smallest (ascending) or largest (descending) element. An empty
    ///   array becomes BSON `undefined`, which sorts just below null. Only the
    ///   outer array is unpacked: `[[1]]` sorts as the array `[1]`.
    /// - [`Dialect::Cosmos`]: the value stays whole. Its documents get their
    ///   fields sorted by name, because JSON objects are unordered.
    pub fn new(value: Value, dialect: Dialect, direction: SortDirection) -> Self {
        SortKey(match (dialect, value) {
            (Dialect::Mongo, Value::Undefined) => Value::Defined(Bson::Null),
            (Dialect::Mongo, Value::Defined(Bson::Array(items))) => {
                let items = items.into_iter();
                let picked = match direction {
                    SortDirection::Asc => items.min_by(|a, b| order(a, b, dialect)),
                    SortDirection::Desc => items.max_by(|a, b| order(a, b, dialect)),
                };
                Value::Defined(picked.unwrap_or(Bson::Undefined))
            }
            (Dialect::Cosmos, Value::Defined(mut b)) => {
                sort_fields(&mut b);
                Value::Defined(b)
            }
            (_, value) => value,
        })
    }
}

/// Compare two rows by their sort keys, most significant first. Each row holds
/// one [`SortKey`] per item of `keys`, prepared with that item's direction and
/// the same `dialect`.
pub fn compare_keys(
    a: &[SortKey],
    b: &[SortKey],
    keys: &[OrderByItem],
    dialect: Dialect,
) -> Ordering {
    for ((SortKey(x), SortKey(y)), key) in a.iter().zip(b).zip(keys) {
        let ord = match (x, y) {
            (Value::Defined(x), Value::Defined(y)) => order(x, y, dialect),
            // Undefined sorts first.
            _ => y.is_undefined().cmp(&x.is_undefined()),
        };
        let ord = match key.direction {
            SortDirection::Asc => ord,
            SortDirection::Desc => ord.reverse(),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// Sort the fields of every document in `b` by name.
fn sort_fields(b: &mut Bson) {
    match b {
        Bson::Array(items) => items.iter_mut().for_each(sort_fields),
        Bson::Document(doc) => {
            doc.iter_mut().for_each(|(_, v)| sort_fields(v));
            if !doc.keys().is_sorted() {
                let mut fields: Vec<(String, Bson)> = std::mem::take(doc).into_iter().collect();
                fields.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
                *doc = fields.into_iter().collect();
            }
        }
        _ => {}
    }
}

/// The ascending order of two values: by type, then by value within the type.
/// Unlike [`SortKey::new`], this compares an array element by element, so it is
/// also the order of the elements and fields inside a value.
fn order(a: &Bson, b: &Bson, dialect: Dialect) -> Ordering {
    // Numbers and strings, the common sort keys, skip the type ranking.
    if let (Some(x), Some(y)) = (number(a), number(b)) {
        return order_f64(x, y);
    }
    if let (Bson::String(x), Bson::String(y)) = (a, b) {
        return x.cmp(y);
    }
    let by_type = type_rank(a, dialect).cmp(&type_rank(b, dialect));
    if by_type != Ordering::Equal {
        return by_type;
    }
    match (a, b) {
        (Bson::Boolean(x), Bson::Boolean(y)) => x.cmp(y),
        (Bson::DateTime(x), Bson::DateTime(y)) => x.cmp(y),
        (Bson::ObjectId(x), Bson::ObjectId(y)) => x.bytes().cmp(&y.bytes()),
        (Bson::Array(x), Bson::Array(y)) => order_arrays(x, y, dialect),
        (Bson::Document(x), Bson::Document(y)) => order_documents(x, y, dialect),
        _ => match dialect {
            Dialect::Mongo => order_mongo_only(a, b),
            // Types Cosmos doesn't have tie, so they keep their input order.
            Dialect::Cosmos => Ordering::Equal,
        },
    }
}

/// Element by element; an array sorts below a longer one it is a prefix of.
fn order_arrays(a: &[Bson], b: &[Bson], dialect: Dialect) -> Ordering {
    a.iter()
        .zip(b)
        .map(|(x, y)| order(x, y, dialect))
        .find(|ord| ord.is_ne())
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

/// Field by field in stored order (sorted by name for Cosmos, see
/// [`SortKey::new`]). MongoDB compares a pair of fields by the type of their
/// values, then by name, then by value; the Cosmos rule by name, then value.
fn order_documents(a: &Document, b: &Document, dialect: Dialect) -> Ordering {
    a.iter()
        .zip(b)
        .map(|((name_a, x), (name_b, y))| {
            let by_type = match dialect {
                Dialect::Mongo => type_rank(x, dialect).cmp(&type_rank(y, dialect)),
                Dialect::Cosmos => Ordering::Equal,
            };
            by_type
                .then_with(|| name_a.cmp(name_b))
                .then_with(|| order(x, y, dialect))
        })
        .find(|ord| ord.is_ne())
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

/// MongoDB's order within the types only its API gives a sort order to. `a` and
/// `b` have the same rank.
fn order_mongo_only(a: &Bson, b: &Bson) -> Ordering {
    // Symbols and strings share a rank and compare as text.
    if let (Some(x), Some(y)) = (text(a), text(b)) {
        return x.cmp(y);
    }
    match (a, b) {
        (Bson::Binary(x), Bson::Binary(y)) => (x.bytes.len().cmp(&y.bytes.len()))
            .then_with(|| u8::from(x.subtype).cmp(&u8::from(y.subtype)))
            .then_with(|| x.bytes.cmp(&y.bytes)),
        (Bson::Timestamp(x), Bson::Timestamp(y)) => {
            (x.time, x.increment).cmp(&(y.time, y.increment))
        }
        (Bson::RegularExpression(x), Bson::RegularExpression(y)) => {
            (x.pattern.as_str(), x.options.as_str()).cmp(&(y.pattern.as_str(), y.options.as_str()))
        }
        (Bson::JavaScriptCode(x), Bson::JavaScriptCode(y)) => x.cmp(y),
        (Bson::JavaScriptCodeWithScope(x), Bson::JavaScriptCodeWithScope(y)) => (x.code)
            .cmp(&y.code)
            .then_with(|| order_documents(&x.scope, &y.scope, Dialect::Mongo)),
        // Null, undefined, MinKey and MaxKey have one value each. The content
        // of a DBPointer (deprecated) is private to the `bson` crate, so two of
        // them tie.
        _ => Ordering::Equal,
    }
}

fn text(b: &Bson) -> Option<&str> {
    match b {
        Bson::String(s) | Bson::Symbol(s) => Some(s),
        _ => None,
    }
}

/// A number of any width as the `f64` it compares by.
fn number(b: &Bson) -> Option<f64> {
    match b {
        Bson::Int32(i) => Some(f64::from(*i)),
        Bson::Int64(i) => Some(*i as f64),
        Bson::Double(f) => Some(*f),
        // Every decimal reads as a number today. One that didn't would still
        // need a place among the numbers, or the order wouldn't be total.
        Bson::Decimal128(d) => Some(decimal_to_f64(d).unwrap_or(f64::NAN)),
        _ => None,
    }
}

/// Where a value's type sorts among the other types.
fn type_rank(b: &Bson, dialect: Dialect) -> u8 {
    match dialect {
        Dialect::Mongo => mongo_type_rank(b),
        Dialect::Cosmos => cosmos_type_rank(b),
    }
}

/// MongoDB's type order, as MongoDB 8.0.12 sorts it.
fn mongo_type_rank(b: &Bson) -> u8 {
    match b {
        Bson::MinKey => 0,
        Bson::Undefined => 1,
        Bson::Null => 2,
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_) => 3,
        Bson::String(_) | Bson::Symbol(_) => 4,
        Bson::Document(_) => 5,
        Bson::Array(_) => 6,
        Bson::Binary(_) => 7,
        Bson::ObjectId(_) => 8,
        Bson::Boolean(_) => 9,
        Bson::DateTime(_) => 10,
        Bson::Timestamp(_) => 11,
        Bson::RegularExpression(_) => 12,
        Bson::DbPointer(_) => 13,
        Bson::JavaScriptCode(_) => 14,
        Bson::JavaScriptCodeWithScope(_) => 15,
        Bson::MaxKey => 16,
    }
}

/// Cosmos DB's type order for the JSON types. `DateTime`, `ObjectId` and the
/// other BSON types have no Cosmos counterpart; their places are Slate's own.
fn cosmos_type_rank(b: &Bson) -> u8 {
    match b {
        Bson::Null => 0,
        Bson::Boolean(_) => 1,
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_) => 2,
        Bson::String(_) => 3,
        Bson::DateTime(_) => 4,
        Bson::Array(_) => 5,
        Bson::Document(_) => 6,
        Bson::ObjectId(_) => 7,
        _ => 8,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::oid::ObjectId;
    use bson::spec::BinarySubtype;
    use bson::{Binary, Regex, Timestamp, bson, doc};
    use slate_ast::Expression;

    const DIRECTIONS: [SortDirection; 2] = [SortDirection::Asc, SortDirection::Desc];

    fn by(direction: SortDirection) -> [OrderByItem; 1] {
        let expr = Expression::Identifier("c".into());
        [OrderByItem { expr, direction }]
    }

    /// The names of `rows` sorted by value; ties keep their input order.
    fn sorted(rows: &[(&str, Value)], dialect: Dialect, direction: SortDirection) -> String {
        let mut keyed: Vec<_> = rows
            .iter()
            .map(|(name, v)| ([SortKey::new(v.clone(), dialect, direction)], *name))
            .collect();
        keyed.sort_by(|a, b| compare_keys(&a.0, &b.0, &by(direction), dialect));
        let names: Vec<&str> = keyed.into_iter().map(|(_, name)| name).collect();
        names.join(" ")
    }

    fn v(b: impl Into<Bson>) -> Value {
        Value::Defined(b.into())
    }

    fn oid(first: u8) -> ObjectId {
        let mut bytes = [0; 12];
        bytes[0] = first;
        ObjectId::from_bytes(bytes)
    }

    fn bin(subtype: BinarySubtype, bytes: &[u8]) -> Binary {
        let bytes = bytes.to_vec();
        Binary { subtype, bytes }
    }

    fn regex(pattern: &str, options: &str) -> Bson {
        Bson::RegularExpression(Regex {
            pattern: pattern.to_string().try_into().unwrap(),
            options: options.to_string().try_into().unwrap(),
        })
    }

    fn scoped(x: i32) -> Bson {
        Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
            code: "f".into(),
            scope: doc! { "x": x },
        })
    }

    /// The 14 documents of the MongoDB probe on issue #71. The ones that tie are
    /// listed in the order the probe's `_id` tie-break returned them.
    #[test]
    fn mongo_matches_the_issue_probe() {
        let rows = [
            ("Date", v(bson::DateTime::from_millis(0))),
            ("[1,3]", v(bson!([1, 3]))),
            ("[1,5]", v(bson!([1, 5]))),
            ("[2]", v(bson!([2]))),
            ("5", v(5)),
            ("[7,a]", v(bson!([7, "a"]))),
            ("s", v("s")),
            ("{a:1}", v(doc! { "a": 1 })),
            ("[[1]]", v(bson!([[1]]))),
            ("ObjectId", v(oid(1))),
            ("true", v(true)),
            ("missing", Value::Undefined),
            ("null", v(Bson::Null)),
            ("[]", v(bson!([]))),
        ];
        assert_eq!(
            sorted(&rows, Dialect::Mongo, SortDirection::Asc),
            "[] missing null [1,3] [1,5] [2] 5 [7,a] s {a:1} [[1]] ObjectId true Date"
        );
        assert_eq!(
            sorted(&rows, Dialect::Mongo, SortDirection::Desc),
            "Date true ObjectId [[1]] {a:1} s [7,a] [1,5] 5 [1,3] [2] missing null []"
        );
    }

    /// Every BSON type Slate can build, with the order MongoDB 8.0.12 returned
    /// for `find().sort({v: ±1, _id: 1})` over the same values. Rows are listed
    /// by `_id`, so a stable sort breaks ties as the probe did.
    #[test]
    fn mongo_matches_the_full_type_probe() {
        let code = |s: &str| Bson::JavaScriptCode(s.into());
        let ts = |time, increment| Bson::Timestamp(Timestamp { time, increment });
        let generic = BinarySubtype::Generic;
        let rows = [
            ("a13", v(bson!([1, 3]))),
            ("a15", v(bson!([1, 5]))),
            ("a2", v(bson!([2]))),
            ("a7a", v(bson!([7, "a"]))),
            ("ao", v(bson!([oid(1), 3]))),
            ("aud", v(bson!([[], 5]))),
            ("b1", v(bin(generic, &[0xff]))),
            ("b2", v(bin(generic, &[1, 2]))),
            ("b3", v(bin(BinarySubtype::Md5, &[1]))),
            ("b4", v(bin(generic, &[1]))),
            ("code", v(code("f"))),
            ("codew", v(scoped(1))),
            ("codew2", v(scoped(2))),
            ("d", v(bson::DateTime::from_millis(0))),
            ("d0", v(doc! {})),
            ("da1", v(doc! { "a": 1 })),
            ("da2", v(doc! { "a": 2 })),
            ("dab", v(doc! { "a": 1, "b": 2 })),
            ("das", v(doc! { "a": "x" })),
            ("db1", v(doc! { "b": 1 })),
            ("dba", v(doc! { "b": 2, "a": 1 })),
            ("dbs", v(doc! { "b": "x" })),
            ("dzn", v(doc! { "z": Bson::Null })),
            ("empty", v(bson!([]))),
            ("f", v(false)),
            ("i5", v(5)),
            ("maxk", v(Bson::MaxKey)),
            ("mink", v(Bson::MinKey)),
            ("missing", Value::Undefined),
            ("n1", v(bson!([[1]]))),
            ("n12", v(bson!([[1, 2]]))),
            ("n2", v(bson!([[2]]))),
            ("nan", v(f64::NAN)),
            ("nb", v(bson!([["b"]]))),
            ("ne", v(bson!([[]]))),
            ("ninf", v(f64::NEG_INFINITY)),
            ("nn", v(bson!([null]))),
            ("nul", v(Bson::Null)),
            ("o1", v(oid(1))),
            ("o2", v(oid(2))),
            ("re", v(regex("a", ""))),
            ("reb", v(regex("b", ""))),
            ("rei", v(regex("a", "i"))),
            ("s", v("s")),
            ("sB", v("B")),
            ("sym", v(Bson::Symbol("m".into()))),
            ("t", v(true)),
            ("ts", v(ts(1, 2))),
            ("ts2", v(ts(2, 1))),
        ];
        assert_eq!(
            sorted(&rows, Dialect::Mongo, SortDirection::Asc),
            "mink empty missing nn nul nan ninf a13 a15 a2 ao aud i5 a7a sB sym s d0 dzn da1 dab \
             da2 db1 dba das dbs ne n1 n12 n2 nb b4 b1 b3 b2 o1 o2 f t d ts ts2 re rei reb code \
             codew codew2 maxk"
        );
        assert_eq!(
            sorted(&rows, Dialect::Mongo, SortDirection::Desc),
            "maxk codew2 codew code reb rei re ts2 ts d t f o2 ao o1 b2 b3 b1 b4 nb n2 n12 n1 aud \
             ne dbs das dba db1 da2 dab da1 dzn d0 s sym a7a sB a15 i5 a13 a2 ninf nan missing nn \
             nul empty mink"
        );
    }

    /// The issue's Cosmos results: arrays element by element, then documents.
    /// `ORDER BY` puts undefined first, then null, booleans, numbers, strings.
    #[test]
    fn cosmos_matches_the_issue_probe() {
        let rows = [
            ("1", v(bson!([1]))),
            ("2", v(bson!([2]))),
            ("3", v(bson!([1]))),
            ("4", v(doc! { "a": 1 })),
            ("5", v(doc! { "a": 2 })),
            ("6", v(bson!([3, 0]))),
            ("s", v("s")),
            ("n", v(5)),
            ("t", v(true)),
            ("f", v(false)),
            ("null", v(Bson::Null)),
            ("missing", Value::Undefined),
        ];
        assert_eq!(
            sorted(&rows, Dialect::Cosmos, SortDirection::Asc),
            "missing null f t n s 1 3 2 6 4 5"
        );
        assert_eq!(
            sorted(&rows, Dialect::Cosmos, SortDirection::Desc),
            "5 4 6 2 1 3 s n t f null missing"
        );
    }

    #[test]
    fn cosmos_orders_containers_by_content() {
        let rows = [
            ("ba", v(doc! { "b": 2, "a": 1 })),
            ("a2", v(doc! { "a": 2 })),
            ("ab", v(doc! { "a": 1, "b": 2.0 })),
            ("a1", v(doc! { "a": 1 })),
            ("[ba]", v(bson!([{ "b": 2, "a": 1 }]))),
            ("[[2]]", v(bson!([[2]]))),
            ("[ab]", v(bson!([{ "a": 1, "b": 2 }]))),
            ("[1,2]", v(bson!([1, 2]))),
            ("[1]", v(bson!([1]))),
            ("[]", v(bson!([]))),
        ];
        // Key order doesn't matter, at any depth: `ba`/`ab` tie.
        assert_eq!(
            sorted(&rows, Dialect::Cosmos, SortDirection::Asc),
            "[] [1] [1,2] [[2]] [ba] [ab] a1 ba ab a2"
        );
        assert_eq!(
            sorted(&rows, Dialect::Cosmos, SortDirection::Desc),
            "a2 ba ab a1 [ba] [ab] [[2]] [1,2] [1] []"
        );
    }

    #[test]
    fn object_ids_sort_by_value_and_ties_are_stable() {
        let rows = [
            ("3", v(oid(3))),
            ("1", v(oid(1))),
            ("2", v(oid(2))),
            ("1b", v(oid(1))),
        ];
        for dialect in [Dialect::Mongo, Dialect::Cosmos] {
            assert_eq!(sorted(&rows, dialect, SortDirection::Asc), "1 1b 2 3");
            assert_eq!(sorted(&rows, dialect, SortDirection::Desc), "3 2 1 1b");
        }
    }

    /// Values that can tie or misorder: every number shape, each BSON type, and
    /// containers of them.
    fn mixed_values() -> Vec<Value> {
        let dec = |s: &str| Bson::Decimal128(s.parse().unwrap());
        let scalars = vec![
            Bson::Double(f64::NAN),
            Bson::Double(-f64::NAN),
            dec("NaN"),
            Bson::Double(f64::NEG_INFINITY),
            Bson::Int64(i64::MIN),
            Bson::Double(-0.0),
            Bson::Int32(0),
            Bson::Int32(1),
            Bson::Int64(1),
            dec("1.0"),
            Bson::Int64(i64::MAX),
            dec("Infinity"),
            Bson::Null,
            Bson::Boolean(false),
            Bson::Boolean(true),
            Bson::String(String::new()),
            Bson::String("a".into()),
            Bson::Symbol("a".into()),
            Bson::DateTime(bson::DateTime::from_millis(-1)),
            Bson::DateTime(bson::DateTime::from_millis(1)),
            Bson::ObjectId(oid(1)),
            Bson::ObjectId(oid(2)),
            Bson::Binary(bin(BinarySubtype::Generic, &[2])),
            Bson::Binary(bin(BinarySubtype::Generic, &[1, 1])),
            Bson::Timestamp(Timestamp {
                time: 1,
                increment: 2,
            }),
            regex("a", ""),
            regex("a", "i"),
            Bson::JavaScriptCode("f".into()),
            scoped(1),
            Bson::Undefined,
            Bson::MinKey,
            Bson::MaxKey,
        ];
        let mut all = vec![
            bson!([]),
            bson!([[]]),
            bson!([1, "a"]),
            bson!([null, 1]),
            bson!([[1], 0]),
            bson!([{ "a": 1 }, { "b": 0 }]),
            bson!({}),
            bson!({ "a": 1, "b": 2 }),
            bson!({ "b": 2, "a": 1 }),
            bson!({ "b": 1, "a": 2 }),
            bson!({ "b": 2, "a": 1.0 }),
            bson!({ "a": [1, 2] }),
        ];
        for s in &scalars {
            all.push(bson!([s.clone()]));
            all.push(bson!({ "a": s.clone() }));
        }
        all.extend(scalars);
        let mut all: Vec<Value> = all.into_iter().map(Value::Defined).collect();
        all.push(Value::Undefined);
        all
    }

    #[test]
    fn both_rules_are_total_orders_over_mixed_values() {
        for dialect in [Dialect::Mongo, Dialect::Cosmos] {
            for direction in DIRECTIONS {
                let keys: Vec<[SortKey; 1]> = mixed_values()
                    .into_iter()
                    .map(|v| [SortKey::new(v, dialect, direction)])
                    .collect();
                let items = by(direction);
                let cmp = |a: &[SortKey; 1], b: &[SortKey; 1]| compare_keys(a, b, &items, dialect);
                for a in &keys {
                    assert_eq!(cmp(a, a), Ordering::Equal, "{dialect:?} {a:?}");
                    for b in &keys {
                        let ab = cmp(a, b);
                        assert_eq!(ab, cmp(b, a).reverse(), "{dialect:?} {a:?} {b:?}");
                        if ab == Ordering::Greater {
                            continue;
                        }
                        for c in &keys {
                            // Transitive, for both `<=` and ties.
                            let (bc, ac) = (cmp(b, c), cmp(a, c));
                            if bc != Ordering::Greater {
                                let want = ab.then(bc);
                                assert_eq!(ac, want, "{dialect:?} {a:?} <= {b:?} <= {c:?}");
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn nan_sorts_below_every_other_number() {
        let rows = [
            ("5", v(5)),
            ("nan", v(f64::NAN)),
            ("-inf", v(f64::NEG_INFINITY)),
            ("null", v(Bson::Null)),
            ("dec", v(Bson::Decimal128("NaN".parse().unwrap()))),
        ];
        for dialect in [Dialect::Mongo, Dialect::Cosmos] {
            assert_eq!(
                sorted(&rows, dialect, SortDirection::Asc),
                "null nan dec -inf 5"
            );
            assert_eq!(
                sorted(&rows, dialect, SortDirection::Desc),
                "5 -inf nan dec null"
            );
        }
    }
}
