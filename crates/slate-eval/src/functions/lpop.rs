//! `lpop(arr)` — remove the first element of `arr` (Mongo `$pop: -1`).
//!
//! An empty array stays empty; a missing/undefined or non-array argument yields
//! `Undefined`, as [`pop`](super::pop) does.

use bson::Bson;

use crate::error::Result;
use crate::value::Value;

use super::arity_err;

pub(super) fn eval(name: &str, args: Vec<Value>) -> Result<Value> {
    let [arr] = match <[Value; 1]>::try_from(args) {
        Ok(a) => a,
        Err(_) => return Err(arity_err(name, "exactly 1")),
    };
    match arr {
        Value::Defined(Bson::Array(mut a)) => {
            if !a.is_empty() {
                a.remove(0);
            }
            Ok(Value::Defined(Bson::Array(a)))
        }
        _ => Ok(Value::Undefined),
    }
}

#[cfg(test)]
mod tests {
    use super::super::{call_cosmos as call, def};
    use crate::value::Value;
    use bson::Bson;

    fn arr(items: &[i32]) -> Bson {
        Bson::Array(items.iter().map(|n| Bson::Int32(*n)).collect())
    }

    #[test]
    fn removes_first() {
        assert_eq!(
            call("LPOP", vec![def(arr(&[1, 2, 3]))]).unwrap(),
            def(arr(&[2, 3]))
        );
        assert_eq!(call("LPOP", vec![def(arr(&[1]))]).unwrap(), def(arr(&[])));
    }

    #[test]
    fn empty_stays_empty() {
        assert_eq!(call("LPOP", vec![def(arr(&[]))]).unwrap(), def(arr(&[])));
    }

    #[test]
    fn non_array_is_undefined() {
        for v in [Value::Undefined, def(Bson::Null), def(1), def("x")] {
            assert_eq!(call("LPOP", vec![v]).unwrap(), Value::Undefined);
        }
    }

    #[test]
    fn wrong_arity_errors() {
        assert!(call("LPOP", vec![]).is_err());
        assert!(call("LPOP", vec![def(arr(&[1])), def(1)]).is_err());
    }
}
