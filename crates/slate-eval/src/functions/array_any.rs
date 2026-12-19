//! `ARRAY_ANY_REGEXMATCH(arr, pattern [, modifiers])` — whether **some
//! element** of an array matches a regular expression.
//!
//! These are not Cosmos functions. They carry MongoDB's array semantics for the
//! find front-end, the way `INC` carries `$inc`: Mongo's `{f: /x/}` matches a
//! document whose `f` matches **or** is an array with a string element that
//! does, so `slate-query` emits `REGEXMATCH(c.f, p) OR
//! ARRAY_ANY_REGEXMATCH(c.f, p)`, mirroring `c.f = v OR ARRAY_CONTAINS(c.f, v)`
//! for equality.
//!
//! Each element is tested exactly as `REGEXMATCH` tests a value: only string
//! elements can match. A non-array first argument (or a non-string pattern, or
//! an invalid pattern) yields `Undefined`, as `ARRAY_CONTAINS` does; an array
//! with no matching element yields `false`.

use bson::Bson;

use crate::error::Result;
use crate::value::Value;

use super::{arity_2_or_3, str_arg};

/// The name of the regex form.
pub const REGEXMATCH: &str = "ARRAY_ANY_REGEXMATCH";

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
    fn wrong_arity_errors() {
        assert!(call("ARRAY_ANY_REGEXMATCH", vec![arr(vec![])]).is_err());
    }
}
