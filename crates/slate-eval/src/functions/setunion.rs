//! `SETUNION(arr1, arr2)` — the set of all values from both arrays, with no
//! duplicates. Element order follows the first array, then new values from the
//! second. Matches Cosmos.

use bson::Bson;
use slate_ast::Dialect;

use crate::error::Result;
use crate::value::Value;

use super::{arity, contains_eq, into_array};

pub(super) fn eval(name: &str, args: Vec<Value>, dialect: Dialect) -> Result<Value> {
    arity(name, &args, 2)?;
    let mut it = args.into_iter();
    let (Some(arr1), Some(arr2)) = (
        it.next().and_then(into_array),
        it.next().and_then(into_array),
    ) else {
        return Ok(Value::Undefined);
    };
    let mut out: Vec<Bson> = Vec::new();
    for b in arr1.into_iter().chain(arr2) {
        if !contains_eq(&out, &b, dialect) {
            out.push(b);
        }
    }
    Ok(Value::Defined(Bson::Array(out)))
}

#[cfg(test)]
mod tests {
    use super::super::{call as call_in, call_cosmos as call, def};
    use crate::value::Value;
    use bson::{Bson, bson};
    use slate_ast::Dialect;

    fn nums(v: &[i32]) -> Bson {
        Bson::Array(v.iter().map(|&n| Bson::Int32(n)).collect())
    }

    #[test]
    fn cosmos_examples() {
        // https://learn.microsoft.com/en-us/cosmos-db/query/setunion
        assert_eq!(
            call(
                "SETUNION",
                vec![def(nums(&[1, 2, 3, 4])), def(nums(&[3, 4, 5, 6]))]
            )
            .unwrap(),
            def(nums(&[1, 2, 3, 4, 5, 6]))
        );
        assert_eq!(
            call("SETUNION", vec![def(nums(&[1, 2, 3, 4])), def(nums(&[]))]).unwrap(),
            def(nums(&[1, 2, 3, 4]))
        );
        assert_eq!(
            call(
                "SETUNION",
                vec![def(nums(&[1, 2, 3, 4])), def(nums(&[1, 1, 1, 1]))]
            )
            .unwrap(),
            def(nums(&[1, 2, 3, 4]))
        );
        // The second array adds nothing new: [1, 2, "A", "B"].
        let a1 = Bson::Array(vec![
            Bson::Int32(1),
            Bson::Int32(2),
            Bson::String("A".into()),
            Bson::String("B".into()),
        ]);
        let a2 = Bson::Array(vec![Bson::String("A".into()), Bson::Int32(1)]);
        let expected = Bson::Array(vec![
            Bson::Int32(1),
            Bson::Int32(2),
            Bson::String("A".into()),
            Bson::String("B".into()),
        ]);
        assert_eq!(
            call("SETUNION", vec![def(a1), def(a2)]).unwrap(),
            def(expected)
        );
    }

    #[test]
    fn nested_values_compare_by_value() {
        // Checked on the Cosmos emulator (#118). The Mongo dialect uses the
        // same comparator for now.
        for dialect in [Dialect::Cosmos, Dialect::Mongo] {
            for (a, b, expected) in [
                // Numbers by value, at any depth; the first equal element stays.
                (bson!([1]), bson!([1.0]), bson!([1])),
                (bson!([[1]]), bson!([[1.0]]), bson!([[1]])),
                (bson!([{"x": 1}]), bson!([{"x": 1.0}]), bson!([{"x": 1}])),
                (
                    bson!([{"x": [{"y": 1}]}]),
                    bson!([{"x": [{"y": 1_i64}]}]),
                    bson!([{"x": [{"y": 1}]}]),
                ),
                // Equal elements within one array collapse too.
                (bson!([[1], [1.0]]), bson!([]), bson!([[1]])),
                // Document key order doesn't matter; array order does.
                (
                    bson!([{"a": 1, "b": 2}]),
                    bson!([{"b": 2, "a": 1}]),
                    bson!([{"a": 1, "b": 2}]),
                ),
                (bson!([[1, 2]]), bson!([[2, 1]]), bson!([[1, 2], [2, 1]])),
                (
                    bson!([1]),
                    bson!([true, "1", [1]]),
                    bson!([1, true, "1", [1]]),
                ),
            ] {
                assert_eq!(
                    call_in("SETUNION", vec![def(a.clone()), def(b.clone())], dialect).unwrap(),
                    def(expected),
                    "SETUNION({a}, {b}) under {dialect:?}"
                );
            }
        }
    }

    /// `NaN` equals nothing, itself included, as for `=`, so every one stays.
    /// Counted because a `NaN` result can't be compared with `assert_eq!`.
    #[test]
    fn nan_is_never_a_duplicate() {
        for dialect in [Dialect::Cosmos, Dialect::Mongo] {
            for nan in [bson!(f64::NAN), bson!([(f64::NAN)])] {
                let arr = def(Bson::Array(vec![nan]));
                let got = call_in("SETUNION", vec![arr.clone(), arr], dialect).unwrap();
                let Value::Defined(Bson::Array(items)) = got else {
                    panic!("expected an array");
                };
                assert_eq!(items.len(), 2);
            }
        }
    }
}
