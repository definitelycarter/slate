//! `ABS(num)` — absolute value of a numeric expression.
//!
//! An integer stays an `Int64`, except `ABS(i64::MIN)`: its absolute value
//! doesn't fit in an `i64`, so it widens to the `Double` `9223372036854775808`,
//! following Cosmos's model where every number is a double. A `Decimal128`
//! returns the `Double` absolute value of its f64 value, as `+` reads it.

use bson::Bson;

use crate::error::Result;
use crate::value::Value;

use super::{arity, num_arg};

pub(super) fn eval(name: &str, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 1)?;
    Ok(match num_arg(&args[0]) {
        Some(Bson::Int64(i)) => Value::Defined(match i.checked_abs() {
            Some(a) => Bson::Int64(a),
            None => Bson::Double((i as f64).abs()),
        }),
        Some(Bson::Double(f)) => Value::Defined(Bson::Double(f.abs())),
        _ => Value::Undefined,
    })
}

#[cfg(test)]
mod tests {
    use super::super::{call_cosmos as call, def};

    #[test]
    fn absolute_value() {
        assert_eq!(call("ABS", vec![def(-5_i32)]).unwrap(), def(5_i64));
        assert_eq!(call("ABS", vec![def(-2.5_f64)]).unwrap(), def(2.5_f64));
        assert_eq!(call("ABS", vec![def(7_i64)]).unwrap(), def(7_i64));
    }

    #[test]
    fn i64_min_widens_to_double() {
        // `i64::MIN.abs()` overflows (a panic in debug builds, which tests use).
        assert_eq!(
            call("ABS", vec![def(i64::MIN)]).unwrap(),
            def(2_f64.powi(63)) // 9223372036854775808
        );
        assert_eq!(call("ABS", vec![def(i64::MIN + 1)]).unwrap(), def(i64::MAX));
        assert_eq!(
            call("ABS", vec![def(i32::MIN)]).unwrap(),
            def(2147483648_i64)
        );
    }

    #[test]
    fn decimal_returns_double() {
        let dec = |s: &str| def(s.parse::<bson::Decimal128>().unwrap());
        assert_eq!(call("ABS", vec![dec("-2.5")]).unwrap(), def(2.5_f64));
        assert_eq!(call("ABS", vec![dec("-4")]).unwrap(), def(4.0_f64));
        assert_eq!(
            call("ABS", vec![dec("-Infinity")]).unwrap(),
            def(f64::INFINITY)
        );
        match call("ABS", vec![dec("NaN")]).unwrap() {
            crate::value::Value::Defined(bson::Bson::Double(f)) => assert!(f.is_nan()),
            other => panic!("expected NaN double, got {other:?}"),
        }
    }

    #[test]
    fn non_numeric_is_undefined() {
        assert!(call("ABS", vec![def("x")]).unwrap().is_undefined());
    }
}
