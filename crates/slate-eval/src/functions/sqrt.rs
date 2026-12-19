//! `SQRT(num)` — the square root of `num`.

use bson::Bson;

use crate::error::Result;
use crate::value::Value;

use super::{arity, f64_arg};

pub(super) fn eval(name: &str, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 1)?;
    Ok(match f64_arg(&args[0]) {
        Some(f) => Value::Defined(Bson::Double(f.sqrt())),
        None => Value::Undefined,
    })
}

#[cfg(test)]
mod tests {
    use super::super::{call_cosmos as call, def};

    #[test]
    fn cosmos_examples() {
        // https://learn.microsoft.com/en-us/cosmos-db/query/sqrt
        // sqrt is IEEE-correctly-rounded, so exact equality holds.
        assert_eq!(call("SQRT", vec![def(0)]).unwrap(), def(0.0_f64));
        assert_eq!(call("SQRT", vec![def(1)]).unwrap(), def(1.0_f64));
        assert_eq!(call("SQRT", vec![def(4)]).unwrap(), def(2.0_f64));
        assert_eq!(
            call("SQRT", vec![def(17)]).unwrap(),
            def(4.123105625617661_f64)
        );
        assert_eq!(call("SQRT", vec![def(25)]).unwrap(), def(5.0_f64));
    }

    #[test]
    fn decimal_reads_as_its_f64_value() {
        let dec = |s: &str| def(s.parse::<bson::Decimal128>().unwrap());
        assert_eq!(call("SQRT", vec![dec("4")]).unwrap(), def(2.0_f64));
        assert_eq!(call("SQRT", vec![dec("6.25")]).unwrap(), def(2.5_f64));
        assert_eq!(
            call("SQRT", vec![dec("Infinity")]).unwrap(),
            def(f64::INFINITY)
        );
        // A negative decimal has no real root: NaN, as for a negative double.
        for s in ["-2.5", "NaN"] {
            match call("SQRT", vec![dec(s)]).unwrap() {
                crate::value::Value::Defined(bson::Bson::Double(f)) => assert!(f.is_nan(), "{s}"),
                other => panic!("expected NaN double for {s}, got {other:?}"),
            }
        }
    }
}
