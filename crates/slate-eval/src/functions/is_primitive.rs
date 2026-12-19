//! `IS_PRIMITIVE(expr)` — whether the value is a primitive: string, boolean,
//! number, or null. Arrays, objects, and undefined are not primitives. A
//! `Decimal128` is a number here, as it is for `IS_NUMBER`.
//! (Type-test → boolean.)

use bson::Bson;

use crate::error::Result;
use crate::value::Value;

use super::arity;

pub(super) fn eval(name: &str, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 1)?;
    Ok(Value::Defined(Bson::Boolean(matches!(
        &args[0],
        Value::Defined(
            Bson::String(_)
                | Bson::Boolean(_)
                | Bson::Int32(_)
                | Bson::Int64(_)
                | Bson::Double(_)
                | Bson::Decimal128(_)
                | Bson::Null
        )
    ))))
}

#[cfg(test)]
mod tests {
    use super::super::{call_cosmos as call, def};
    use crate::value::Value;
    use bson::{Bson, doc};

    #[test]
    fn cosmos_examples() {
        // https://learn.microsoft.com/en-us/cosmos-db/query/is-primitive
        let cases: [(Value, bool); 9] = [
            (def(true), true),
            (def(1), true),
            (def("value"), true),
            (
                def(Bson::Array(vec![
                    "green".into(),
                    "red".into(),
                    "yellow".into(),
                ])),
                false,
            ),
            (def(Bson::Null), true),
            (def(Bson::Document(doc! { "name": "Tecozow coat" })), false),
            (def("Tecozow coat"), true), // {name:...}.name
            (def(false), true),          // {onSale:false}.onSale
            (Value::Undefined, false),   // {}.category
        ];
        for (input, expected) in cases {
            assert_eq!(call("IS_PRIMITIVE", vec![input]).unwrap(), def(expected));
        }
    }

    #[test]
    fn decimal_is_primitive() {
        for s in ["4", "-2.5", "NaN", "Infinity"] {
            let d = def(s.parse::<bson::Decimal128>().unwrap());
            assert_eq!(call("IS_PRIMITIVE", vec![d]).unwrap(), def(true), "{s}");
        }
    }
}
