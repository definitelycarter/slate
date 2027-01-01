//! `ARRAY_CONTAINS_ALL(arr, v1, v2, …)` — whether `arr` contains every one of
//! the given values.
//!
//! This is a three-valued AND over per-value membership: a defined value that
//! is missing makes the result `false`; if every defined value is present but
//! some argument is `undefined`, the result is `undefined` (an `undefined`
//! search value matches nothing), matching Cosmos.

use bson::Bson;
use slate_ast::Dialect;

use crate::error::Result;
use crate::value::Value;

use super::{arity_err, contains_eq};

pub(super) fn eval(name: &str, args: Vec<Value>, dialect: Dialect) -> Result<Value> {
    if args.len() < 2 {
        return Err(arity_err(name, "at least 2"));
    }
    let Value::Defined(Bson::Array(arr)) = &args[0] else {
        return Ok(Value::Undefined);
    };
    let mut saw_undefined = false;
    for v in &args[1..] {
        match v {
            Value::Undefined => saw_undefined = true,
            Value::Defined(b) => {
                if !contains_eq(arr, b, dialect) {
                    return Ok(Value::Defined(Bson::Boolean(false)));
                }
            }
        }
    }
    Ok(if saw_undefined {
        Value::Undefined
    } else {
        Value::Defined(Bson::Boolean(true))
    })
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
        // https://learn.microsoft.com/en-us/cosmos-db/query/array-contains-all
        let mixed = Bson::Array(vec![
            Bson::Int32(1),
            Bson::Boolean(true),
            Bson::String("3".into()),
            nums(&[1, 2, 3]),
        ]);
        assert_eq!(
            call(
                "ARRAY_CONTAINS_ALL",
                vec![
                    def(mixed),
                    def(1),
                    def(true),
                    def("3"),
                    def(nums(&[1, 2, 3]))
                ]
            )
            .unwrap(),
            def(true)
        );
        assert_eq!(
            call(
                "ARRAY_CONTAINS_ALL",
                vec![def(nums(&[1, 2, 3, 4])), def(2), def(3), def(4), def(5)]
            )
            .unwrap(),
            def(false)
        );
        // All defined values present, but an undefined argument poisons it.
        assert!(
            call(
                "ARRAY_CONTAINS_ALL",
                vec![def(nums(&[1, 2, 3, 4])), def(1), Value::Undefined]
            )
            .unwrap()
            .is_undefined()
        );
        assert_eq!(
            call(
                "ARRAY_CONTAINS_ALL",
                vec![def(nums(&[1, 2, 3, 4])), def(5), def(6), def(7), def(8)]
            )
            .unwrap(),
            def(false)
        );
        assert_eq!(
            call(
                "ARRAY_CONTAINS_ALL",
                vec![def(Bson::Array(vec![])), def(1), def(2), def(3)]
            )
            .unwrap(),
            def(false)
        );
        // A missing defined value short-circuits to false despite the undefined.
        assert_eq!(
            call(
                "ARRAY_CONTAINS_ALL",
                vec![def(nums(&[1, 2, 3, 4])), def(5), Value::Undefined]
            )
            .unwrap(),
            def(false)
        );
    }

    #[test]
    fn nested_values_compare_by_value() {
        // Checked on the Cosmos emulator (#118). The Mongo dialect uses the
        // same comparator for now.
        for dialect in [Dialect::Cosmos, Dialect::Mongo] {
            for (arr, needles, expected) in [
                // Numbers by value, at any depth.
                (bson!([[1]]), vec![bson!([1.0])], true),
                (bson!([{"x": 1}]), vec![bson!({"x": 1.0})], true),
                (bson!([{"x": [1]}]), vec![bson!({"x": [1_i64]})], true),
                // Document key order doesn't matter; array order does.
                (
                    bson!([{"a": 1, "b": 2}]),
                    vec![bson!({"b": 2, "a": 1})],
                    true,
                ),
                (bson!([[1, 2]]), vec![bson!([2, 1])], false),
                // A document matches whole, not by subset.
                (bson!([{"a": 1, "b": 2}]), vec![bson!({"a": 1})], false),
                // One needle matches and one doesn't.
                (bson!([[1], 2]), vec![bson!([1.0]), bson!([2])], false),
                // `NaN` equals nothing, itself included, as for `=`.
                (bson!([(f64::NAN)]), vec![bson!(f64::NAN)], false),
                (bson!([[(f64::NAN)]]), vec![bson!([(f64::NAN)])], false),
            ] {
                let mut args = vec![def(arr.clone())];
                args.extend(needles.iter().cloned().map(def));
                assert_eq!(
                    call_in("ARRAY_CONTAINS_ALL", args, dialect).unwrap(),
                    def(expected),
                    "ARRAY_CONTAINS_ALL({arr}, {needles:?}) under {dialect:?}"
                );
            }
        }
    }
}
