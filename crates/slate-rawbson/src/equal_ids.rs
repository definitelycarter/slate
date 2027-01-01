//! Which ids count as the same `_id`.
//!
//! A stored key includes the BSON type, but `_id`s compare by value, so one
//! number can be stored under several keys. Lookups and writes both get that
//! list here, so they can't disagree about which documents an id names.

use bson::raw::RawBsonRef;

/// 2^63: `i64::MAX` rounds up to it. Above it, no `i64` equals an `f64`.
pub const I64_LIMIT: f64 = 9_223_372_036_854_775_808.0;

/// Every *other* id with exactly the value of `id`: for a number, each of
/// `Int32`, `Int64` and `Double` that can hold it, and both zeros for a zero,
/// since `0.0` and `-0.0` have different keys. At most three.
///
/// Exactly means as numbers, not as `f64`: 2^53 and 2^53 + 1 are different ids.
/// `NaN` equals nothing, and an id that isn't a number equals only itself, so
/// both yield none.
pub fn other_equal_ids(id: RawBsonRef<'_>) -> impl Iterator<Item = RawBsonRef<'static>> + use<> {
    use RawBsonRef::{Double, Int32, Int64};
    let others = match id {
        Int32(n) => [
            Some(Int64(n.into())),
            Some(Double(n.into())),
            (n == 0).then_some(Double(-0.0)),
        ],
        Int64(n) => [
            exact_i32(n).map(Int32),
            exact_f64(n).map(Double),
            (n == 0).then_some(Double(-0.0)),
        ],
        Double(f) => {
            let int = exact_i64(f);
            [
                (f == 0.0).then_some(Double(-f)),
                int.and_then(exact_i32).map(Int32),
                int.map(Int64),
            ]
        }
        _ => [None; 3],
    };
    others.into_iter().flatten()
}

fn exact_i32(n: i64) -> Option<i32> {
    let range = i64::from(i32::MIN)..=i64::from(i32::MAX);
    range.contains(&n).then_some(n as i32)
}

/// The integer with exactly the value `f`, if an `i64` can hold it.
fn exact_i64(f: f64) -> Option<i64> {
    (f.fract() == 0.0 && (-I64_LIMIT..I64_LIMIT).contains(&f)).then_some(f as i64)
}

/// The double with exactly the value `n`, if there is one.
fn exact_f64(n: i64) -> Option<f64> {
    let f = n as f64;
    (exact_i64(f) == Some(n)).then_some(f)
}

#[cfg(test)]
mod tests {
    use super::*;
    use RawBsonRef::{Double, Int32, Int64};

    const TWO_53: i64 = 1 << 53;

    /// As text, which tells `-0.0` from `0.0`.
    fn others(id: RawBsonRef<'_>) -> String {
        format!("{:?}", other_equal_ids(id).collect::<Vec<_>>())
    }

    #[test]
    fn lists_each_other_form_of_exactly_the_same_value() {
        let past_i32 = i64::from(i32::MAX) + 1;
        for (id, expected) in [
            (Int32(1), vec![Int64(1), Double(1.0)]),
            (Int64(1), vec![Int32(1), Double(1.0)]),
            (Double(1.0), vec![Int32(1), Int64(1)]),
            (Int32(0), vec![Int64(0), Double(0.0), Double(-0.0)]),
            (Int64(0), vec![Int32(0), Double(0.0), Double(-0.0)]),
            (Double(0.0), vec![Double(-0.0), Int32(0), Int64(0)]),
            (Double(-0.0), vec![Double(0.0), Int32(0), Int64(0)]),
            (Int64(past_i32), vec![Double(past_i32 as f64)]),
            (Int64(TWO_53), vec![Double(TWO_53 as f64)]),
            (Int64(TWO_53 + 1), vec![]),
            (Double(TWO_53 as f64), vec![Int64(TWO_53)]),
            (Int64(i64::MAX), vec![]),
            (Double(I64_LIMIT), vec![]),
            (Int64(i64::MIN), vec![Double(-I64_LIMIT)]),
            (Double(-I64_LIMIT), vec![Int64(i64::MIN)]),
            (Double(1.5), vec![]),
            (Double(f64::INFINITY), vec![]),
            (Double(f64::NAN), vec![]),
            (RawBsonRef::String("1"), vec![]),
            (RawBsonRef::Boolean(true), vec![]),
        ] {
            assert_eq!(others(id), format!("{expected:?}"), "{id:?}");
        }
    }
}
