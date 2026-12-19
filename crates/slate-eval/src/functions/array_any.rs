//! `ARRAY_ANY_GT(arr, value)`, `ARRAY_ANY_GTE`, `ARRAY_ANY_LT`, `ARRAY_ANY_LTE`
//! and `ARRAY_ANY_REGEXMATCH(arr, pattern [, modifiers])` — whether **some
//! element** of an array satisfies a comparison or a regular expression.
//!
//! These are not Cosmos functions. They carry MongoDB's array semantics for the
//! find front-end, the way `INC` carries `$inc`: Mongo's `{f: {$gt: 10}}` and
//! `{f: /x/}` match a document whose `f` satisfies the test **or** is an array
//! with an element that does, so `slate-query` emits `c.f > 10 OR
//! ARRAY_ANY_GT(c.f, 10)` (and `REGEXMATCH(…) OR ARRAY_ANY_REGEXMATCH(…)`),
//! mirroring `c.f = v OR ARRAY_CONTAINS(c.f, v)` for equality.
//!
//! Each element is tested exactly as the scalar form tests a value: the
//! comparisons use the shared `WHERE` comparator (numbers coerce, `NaN` is
//! incomparable, values of different types never compare), and the regex
//! matches string elements only. A non-array first argument (or an undefined
//! operand, or an invalid pattern) yields `Undefined`, as `ARRAY_CONTAINS`
//! does; an array with no matching element yields `false`.

use bson::Bson;
use slate_ast::{BinOp, Expression};

use crate::error::Result;
use crate::eval::{cmp_pred, compare_values};
use crate::value::Value;

use super::{arity, arity_2_or_3, str_arg};

/// The name of the regex form.
pub const REGEXMATCH: &str = "ARRAY_ANY_REGEXMATCH";

/// The comparison an `ARRAY_ANY_<op>` name (case-insensitive) stands for, or
/// `None` for any other name. Public so the compiled evaluator and the
/// planner's idiom matching read the names from this one place.
pub fn op_of(name: &str) -> Option<BinOp> {
    [
        ("ARRAY_ANY_GT", BinOp::Gt),
        ("ARRAY_ANY_GTE", BinOp::Gte),
        ("ARRAY_ANY_LT", BinOp::Lt),
        ("ARRAY_ANY_LTE", BinOp::Lte),
    ]
    .into_iter()
    .find_map(|(n, op)| n.eq_ignore_ascii_case(name).then_some(op))
}

/// Whether the two halves of an array-distributing idiom (`f > v OR
/// ARRAY_ANY_GT(f, v)`) name the same operand. Plain `==`, except that a `NaN`
/// literal equals an identical `NaN` literal: `f64` equality would make
/// `{f: {$gt: NaN}}` fail to read as the idiom it is.
pub fn same_operand(a: &Expression, b: &Expression) -> bool {
    match (a, b) {
        (Expression::Value(Bson::Double(x)), Expression::Value(Bson::Double(y))) => {
            x.to_bits() == y.to_bits()
        }
        _ => a == b,
    }
}

/// `ARRAY_ANY_<op>(arr, value)`.
pub(super) fn cmp(name: &str, op: BinOp, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 2)?;
    Ok(match (&args[0], &args[1]) {
        (Value::Defined(Bson::Array(items)), Value::Defined(value)) => {
            let found = items
                .iter()
                .any(|e| compare_values(e, value).is_some_and(|o| cmp_pred(op, o)));
            Value::Defined(Bson::Boolean(found))
        }
        _ => Value::Undefined,
    })
}

/// `ARRAY_ANY_REGEXMATCH(arr, pattern [, modifiers])`.
pub(super) fn regex(name: &str, args: Vec<Value>) -> Result<Value> {
    arity_2_or_3(name, &args)?;
    let (Value::Defined(Bson::Array(items)), Some(pattern)) = (&args[0], str_arg(&args[1])) else {
        return Ok(Value::Undefined);
    };
    let modifiers = match args.get(2) {
        None => None,
        Some(arg) => match str_arg(arg) {
            Some(m) => Some(m),
            None => return Ok(Value::Undefined),
        },
    };
    let Ok(re) = super::regexmatch::compile_pattern(pattern, modifiers) else {
        return Ok(Value::Undefined);
    };
    let found = items
        .iter()
        .any(|e| matches!(e, Bson::String(s) if re.is_match(s)));
    Ok(Value::Defined(Bson::Boolean(found)))
}

#[cfg(test)]
mod tests {
    use super::super::{call, def};
    use crate::value::Value;
    use bson::Bson;

    fn arr(items: Vec<Bson>) -> Value {
        def(Bson::Array(items))
    }

    #[test]
    fn some_element_satisfies_the_comparison() {
        let scores = || arr(vec![Bson::Int32(5), Bson::Int32(50)]);
        assert_eq!(
            call("ARRAY_ANY_GT", vec![scores(), def(10)]).unwrap(),
            def(true)
        );
        assert_eq!(
            call("ARRAY_ANY_LT", vec![scores(), def(10)]).unwrap(),
            def(true)
        );
        assert_eq!(
            call("ARRAY_ANY_GT", vec![scores(), def(50)]).unwrap(),
            def(false)
        );
        assert_eq!(
            call("array_any_gte", vec![scores(), def(50)]).unwrap(),
            def(true)
        );
        assert_eq!(
            call("ARRAY_ANY_LTE", vec![scores(), def(4.5)]).unwrap(),
            def(false)
        );
    }

    #[test]
    fn elements_compare_like_where() {
        // Numbers coerce across types; other types and NaN never compare.
        let mixed = || {
            arr(vec![
                Bson::String("z".into()),
                Bson::Double(f64::NAN),
                Bson::Null,
                Bson::Int64(20),
            ])
        };
        assert_eq!(
            call("ARRAY_ANY_GT", vec![mixed(), def(10.5)]).unwrap(),
            def(true)
        );
        assert_eq!(
            call("ARRAY_ANY_LT", vec![mixed(), def(10)]).unwrap(),
            def(false)
        );
        assert_eq!(
            call("ARRAY_ANY_GTE", vec![mixed(), def(Bson::Null)]).unwrap(),
            def(true)
        );
        assert_eq!(
            call("ARRAY_ANY_GTE", vec![mixed(), def(f64::NAN)]).unwrap(),
            def(false)
        );
    }

    #[test]
    fn non_array_or_undefined_is_undefined() {
        assert_eq!(
            call("ARRAY_ANY_GT", vec![def(50), def(10)]).unwrap(),
            Value::Undefined
        );
        assert_eq!(
            call("ARRAY_ANY_GT", vec![Value::Undefined, def(10)]).unwrap(),
            Value::Undefined
        );
        assert_eq!(
            call("ARRAY_ANY_GT", vec![arr(vec![]), Value::Undefined]).unwrap(),
            Value::Undefined
        );
        assert_eq!(
            call("ARRAY_ANY_GT", vec![arr(vec![]), def(1)]).unwrap(),
            def(false)
        );
    }

    #[test]
    fn regex_matches_string_elements() {
        let tags = || {
            arr(vec![
                Bson::Int32(1),
                Bson::String("alpha".into()),
                Bson::String("Beta".into()),
            ])
        };
        assert_eq!(
            call("ARRAY_ANY_REGEXMATCH", vec![tags(), def("^b")]).unwrap(),
            def(false)
        );
        assert_eq!(
            call("ARRAY_ANY_REGEXMATCH", vec![tags(), def("(?i)^b")]).unwrap(),
            def(true)
        );
        assert_eq!(
            call("ARRAY_ANY_REGEXMATCH", vec![tags(), def("^b"), def("i")]).unwrap(),
            def(true)
        );
        assert_eq!(
            call("ARRAY_ANY_REGEXMATCH", vec![def("beta"), def("^b")]).unwrap(),
            Value::Undefined
        );
        assert_eq!(
            call("ARRAY_ANY_REGEXMATCH", vec![tags(), def("(")]).unwrap(),
            Value::Undefined
        );
    }

    #[test]
    fn same_operand_reads_nan_literals_as_equal() {
        use super::same_operand;
        use slate_ast::Expression;
        let v = |b: Bson| Expression::Value(b);
        assert!(same_operand(
            &v(Bson::Double(f64::NAN)),
            &v(Bson::Double(f64::NAN))
        ));
        assert!(same_operand(&v(Bson::Int32(1)), &v(Bson::Int32(1))));
        assert!(!same_operand(&v(Bson::Int32(1)), &v(Bson::Int64(1))));
        assert!(!same_operand(
            &v(Bson::Double(f64::NAN)),
            &v(Bson::Double(1.0))
        ));
        assert!(same_operand(
            &Expression::Identifier("c".into()),
            &Expression::Identifier("c".into())
        ));
    }

    #[test]
    fn wrong_arity_errors() {
        assert!(call("ARRAY_ANY_GT", vec![arr(vec![])]).is_err());
        assert!(call("ARRAY_ANY_REGEXMATCH", vec![arr(vec![])]).is_err());
    }
}
