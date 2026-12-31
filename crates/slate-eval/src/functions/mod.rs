//! Built-in scalar function dispatch.
//!
//! Conventions, matching Cosmos:
//! - Function names are case-insensitive.
//! - Wrong **arity** is a hard [`EvalError`].
//! - Wrong argument **types** (or undefined args) generally yield
//!   [`Value::Undefined`] rather than an error. The type-test functions
//!   (`IS_DEFINED`, `IS_NULL`, `IS_STRING`, …) are the deliberate exceptions.
//! - **Type-identity** tests are strict by BSON type (a `Double` is not an
//!   integer, so `IS_INTEGER` is the odd one out — it is a *value/range* test,
//!   matching Cosmos). Comparison still coerces numerics by value (`5 = 5.0`);
//!   that is a separate concern from a type test.
//! - **Math** functions follow Cosmos's numeric model — every number is an
//!   IEEE-754 double — so they widen integer and `Decimal128` inputs via
//!   [`f64_arg`] and return a `Double` (`CEILING(0)` → `0.0`). `ABS` is the
//!   exception: it preserves the input's integer type, except that
//!   `ABS(i64::MIN)` widens to a `Double` because the result doesn't fit in an
//!   `i64`.
//! - A **`Decimal128`** argument reads as its f64 value everywhere (via
//!   [`decimal_to_f64`]), as it does for `+` and comparison: wherever a `Double`
//!   is accepted, the equivalent decimal is too, under the same rules.
//! - Each function's tests mirror the worked example on its Cosmos doc page
//!   (`learn.microsoft.com/en-us/cosmos-db/query/<name>`), cited in the test, so
//!   we track the spec rather than our own guesses.
//!
//! One file per function: each `fn eval` lives next to its tests in
//! `functions/<name>.rs`, and [`call`] is the flat name→module dispatch. Adding
//! a function is a new file plus one arm here. Aggregate functions live in
//! [`crate::agg`].

use std::cmp::Ordering;

use bson::Bson;
use slate_ast::Dialect;

use crate::error::{EvalError, Result};
use crate::eval::decimal_to_f64;
use crate::value::Value;

pub use regexmatch::InvalidRegex;

mod abs;
mod acos;
pub mod array_any;
mod array_concat;
mod array_contains;
mod array_contains_all;
mod array_contains_any;
mod array_length;
mod array_slice;
mod asin;
mod atan;
mod atn2;
mod ceiling;
mod choose;
mod concat;
mod contains;
mod cos;
mod cot;
mod datetime;
mod degrees;
mod endswith;
mod exp;
mod floor;
mod geo;
mod iif;
mod index_of;
mod intadd;
mod intbitand;
mod intbitleftshift;
mod intbitnot;
mod intbitor;
mod intbitrightshift;
mod intbitxor;
mod intdiv;
mod intmod;
mod intmul;
mod intsub;
// Mutation ops (used by UPDATE assignments).
mod inc;
mod is_array;
mod is_bool;
mod is_defined;
mod is_finite_number;
mod is_integer;
mod is_null;
mod is_number;
mod is_object;
mod is_primitive;
mod is_string;
mod left;
mod length;
mod log;
mod log10;
mod lower;
mod lpop;
mod lpush;
mod ltrim;
mod numberbin;
mod objecttoarray;
mod pi;
mod pop;
mod power;
mod radians;
pub(crate) mod regexmatch;
mod replace;
mod replicate;
mod reverse;
mod right;
mod round;
mod rpush;
mod rtrim;
mod setintersect;
mod setunion;
mod sign;
mod sin;
mod sqrt;
mod square;
mod st_area;
mod st_distance;
mod st_intersects;
mod st_isvalid;
mod st_isvaliddetailed;
mod st_within;
mod starts_with;
mod stringequals;
mod stringjoin;
mod stringsplit;
mod stringtoarray;
mod stringtoboolean;
mod stringtonull;
mod stringtonumber;
mod stringtoobject;
mod substring;
mod tan;
mod tostring;
mod trim;
mod trunc;
mod upper;
mod vectordistance;

/// Declares the builtin dispatch once and generates both [`call`] (the
/// name→function `match`) and [`DISPATCHED`] (its arm names) from the same arms,
/// so the name list [`is_builtin`] checks can't drift from what `call` handles.
/// `$name`/`$args`/`$dialect` name `call`'s parameters, so the arms can use them.
macro_rules! builtins {
    ($name:ident, $args:ident, $dialect:ident; $($fname:literal => $body:expr,)*) => {
        /// Every name [`call`] dispatches, upper-case.
        const DISPATCHED: &[&str] = &[$($fname),*];

        /// Call a scalar function by name with already-evaluated arguments.
        /// `dialect` is the query's comparator, which the functions that
        /// compare values (`ARRAY_CONTAINS*`, `SETINTERSECT`, `SETUNION`)
        /// receive; the rest ignore it.
        pub fn call($name: &str, $args: Vec<Value>, $dialect: Dialect) -> Result<Value> {
            match $name.to_ascii_uppercase().as_str() {
                $($fname => $body,)*
                other => Err(EvalError {
                    message: format!("unknown function: {other}"),
                }),
            }
        }
    };
}

builtins! { name, args, dialect;
    "IS_DEFINED" => is_defined::eval(name, args),
    "IS_NULL" => is_null::eval(name, args),
    "IS_STRING" => is_string::eval(name, args),
    "IS_NUMBER" => is_number::eval(name, args),
    "IS_BOOL" => is_bool::eval(name, args),
    "IS_ARRAY" => is_array::eval(name, args),
    "IS_OBJECT" => is_object::eval(name, args),
    "IS_PRIMITIVE" => is_primitive::eval(name, args),
    "IS_INTEGER" => is_integer::eval(name, args),
    "IS_FINITE_NUMBER" => is_finite_number::eval(name, args),
    "UPPER" => upper::eval(name, args),
    "LOWER" => lower::eval(name, args),
    "LENGTH" => length::eval(name, args),
    "CONCAT" => concat::eval(name, args),
    "ABS" => abs::eval(name, args),
    "CEILING" => ceiling::eval(name, args),
    "FLOOR" => floor::eval(name, args),
    "ROUND" => round::eval(name, args),
    "TRUNC" => trunc::eval(name, args),
    "SIGN" => sign::eval(name, args),
    "SQRT" => sqrt::eval(name, args),
    "SQUARE" => square::eval(name, args),
    "POWER" => power::eval(name, args),
    "EXP" => exp::eval(name, args),
    "LOG" => log::eval(name, args),
    "LOG10" => log10::eval(name, args),
    "NUMBERBIN" => numberbin::eval(name, args),
    "PI" => pi::eval(name, args),
    "SIN" => sin::eval(name, args),
    "COS" => cos::eval(name, args),
    "TAN" => tan::eval(name, args),
    "COT" => cot::eval(name, args),
    "ASIN" => asin::eval(name, args),
    "ACOS" => acos::eval(name, args),
    "ATAN" => atan::eval(name, args),
    "ATN2" => atn2::eval(name, args),
    "DEGREES" => degrees::eval(name, args),
    "RADIANS" => radians::eval(name, args),
    "INTADD" => intadd::eval(name, args),
    "INTSUB" => intsub::eval(name, args),
    "INTMUL" => intmul::eval(name, args),
    "INTDIV" => intdiv::eval(name, args),
    "INTMOD" => intmod::eval(name, args),
    "INTBITAND" => intbitand::eval(name, args),
    "INTBITOR" => intbitor::eval(name, args),
    "INTBITXOR" => intbitxor::eval(name, args),
    "INTBITNOT" => intbitnot::eval(name, args),
    "INTBITLEFTSHIFT" => intbitleftshift::eval(name, args),
    "INTBITRIGHTSHIFT" => intbitrightshift::eval(name, args),
    "DATETIMEADD" => datetime::add(name, args),
    "DATETIMEDIFF" => datetime::diff(name, args),
    "DATETIMEPART" => datetime::part(name, args),
    "DATETIMEBIN" => datetime::bin(name, args),
    "DATETIMEFROMPARTS" => datetime::from_parts(name, args),
    "DATETIMETOTICKS" => datetime::to_ticks(name, args),
    "DATETIMETOTIMESTAMP" => datetime::to_timestamp(name, args),
    "TICKSTODATETIME" => datetime::from_ticks(name, args),
    "TIMESTAMPTODATETIME" => datetime::from_timestamp(name, args),
    "ARRAY_LENGTH" => array_length::eval(name, args),
    "ARRAY_CONTAINS" => array_contains::eval(name, args, dialect),
    "ARRAY_CONTAINS_ALL" => array_contains_all::eval(name, args, dialect),
    "ARRAY_CONTAINS_ANY" => array_contains_any::eval(name, args, dialect),
    "ARRAY_CONCAT" => array_concat::eval(name, args),
    "ARRAY_SLICE" => array_slice::eval(name, args),
    // Mongo array semantics for the find front-end (not Cosmos functions).
    "ARRAY_ANY_GT" => array_any::cmp(name, slate_ast::BinOp::Gt, args),
    "ARRAY_ANY_GTE" => array_any::cmp(name, slate_ast::BinOp::Gte, args),
    "ARRAY_ANY_LT" => array_any::cmp(name, slate_ast::BinOp::Lt, args),
    "ARRAY_ANY_LTE" => array_any::cmp(name, slate_ast::BinOp::Lte, args),
    "ARRAY_ANY_REGEXMATCH" => array_any::regex(name, args),
    // Mutation ops (used by UPDATE assignments; pure functions).
    "INC" => inc::eval(name, args),
    "RPUSH" => rpush::eval(name, args),
    "LPUSH" => lpush::eval(name, args),
    "POP" => pop::eval(name, args),
    "LPOP" => lpop::eval(name, args),
    "CHOOSE" => choose::eval(name, args),
    "SETINTERSECT" => setintersect::eval(name, args, dialect),
    "SETUNION" => setunion::eval(name, args, dialect),
    "OBJECTTOARRAY" => objecttoarray::eval(name, args),
    "CONTAINS" => contains::eval(name, args),
    "IIF" => iif::eval(name, args),
    "STARTSWITH" => starts_with::eval(name, args),
    "ENDSWITH" => endswith::eval(name, args),
    "STRINGEQUALS" => stringequals::eval(name, args),
    "STRINGJOIN" => stringjoin::eval(name, args),
    "STRINGSPLIT" => stringsplit::eval(name, args),
    "TOSTRING" => tostring::eval(name, args),
    "STRINGTONUMBER" => stringtonumber::eval(name, args),
    "STRINGTOBOOLEAN" => stringtoboolean::eval(name, args),
    "STRINGTONULL" => stringtonull::eval(name, args),
    "STRINGTOARRAY" => stringtoarray::eval(name, args),
    "STRINGTOOBJECT" => stringtoobject::eval(name, args),
    "INDEX_OF" => index_of::eval(name, args),
    "SUBSTRING" => substring::eval(name, args),
    "LEFT" => left::eval(name, args),
    "RIGHT" => right::eval(name, args),
    "TRIM" => trim::eval(name, args),
    "LTRIM" => ltrim::eval(name, args),
    "RTRIM" => rtrim::eval(name, args),
    "REPLACE" => replace::eval(name, args),
    "REPLICATE" => replicate::eval(name, args),
    "REVERSE" => reverse::eval(name, args),
    "REGEXMATCH" => regexmatch::eval(name, args),
    // Spatial (GeoJSON ST_*) functions.
    "ST_AREA" => st_area::eval(name, args),
    "ST_DISTANCE" => st_distance::eval(name, args),
    "ST_INTERSECTS" => st_intersects::eval(name, args),
    "ST_ISVALID" => st_isvalid::eval(name, args),
    "ST_ISVALIDDETAILED" => st_isvaliddetailed::eval(name, args),
    "ST_WITHIN" => st_within::eval(name, args),
    // Vector search (function-first; the flat vector index is deferred).
    "VECTORDISTANCE" => vectordistance::eval(name, args),
}

/// Whether `name` (case-insensitive) is a builtin SQL function: one [`call`]
/// dispatches, one the evaluator resolves itself (`GETCURRENT*`, `RAND`), or an
/// aggregate ([`crate::agg::AggFunc`]). The planner rejects any other plain
/// function name before execution, so a typo fails even when no row reaches the
/// call. (`udf.NAME` calls are a separate syntax and never reach this.)
pub fn is_builtin(name: &str) -> bool {
    DISPATCHED.iter().any(|n| n.eq_ignore_ascii_case(name))
        || is_current_time(name)
        || is_rand(name)
        || crate::agg::AggFunc::from_name(name).is_some()
}

/// Whether `name` is a clock-dependent `GETCURRENT*` function. The evaluator
/// handles these specially (they read the injected "now", not a syscall).
pub(crate) fn is_current_time(name: &str) -> bool {
    datetime::is_current(name)
}

/// Resolve a `GETCURRENT*` function from the injected epoch-millis "now".
pub(crate) fn current_time(name: &str, now_ms: i64) -> Value {
    datetime::current(name, now_ms)
}

/// Whether `name` is `RAND`. Like the clock functions, the evaluator resolves it
/// itself (from the injected random source) rather than through [`call`].
pub(crate) fn is_rand(name: &str) -> bool {
    name.eq_ignore_ascii_case("RAND")
}

// ── Shared helpers (visible to the function submodules) ─────────────

fn arity(name: &str, args: &[Value], n: usize) -> Result<()> {
    if args.len() == n {
        Ok(())
    } else {
        Err(arity_err(name, &n.to_string()))
    }
}

fn arity_err(name: &str, expected: &str) -> EvalError {
    EvalError {
        message: format!("{name} expects {expected} argument(s)"),
    }
}

fn str_arg(v: &Value) -> Option<&str> {
    match v {
        Value::Defined(Bson::String(s)) => Some(s),
        _ => None,
    }
}

fn map_str(v: &Value, f: impl Fn(&str) -> String) -> Value {
    match str_arg(v) {
        Some(s) => Value::Defined(Bson::String(f(s))),
        None => Value::Undefined,
    }
}

/// Normalize a numeric argument to either `Int64` or `Double`. A `Decimal128`
/// becomes a `Double` of its f64 value.
fn num_arg(v: &Value) -> Option<Bson> {
    match v {
        Value::Defined(Bson::Int32(i)) => Some(Bson::Int64(*i as i64)),
        Value::Defined(Bson::Int64(i)) => Some(Bson::Int64(*i)),
        Value::Defined(Bson::Double(f)) => Some(Bson::Double(*f)),
        // A decimal reads as its f64 value, as it does for `+` and comparison.
        // (`decimal_to_f64` is `None` only defensively; see `f64_arg`.)
        Value::Defined(Bson::Decimal128(d)) => decimal_to_f64(d).map(Bson::Double),
        _ => None,
    }
}

/// Extract a numeric argument as `f64`. The math functions follow Cosmos's
/// numeric model — every number is an IEEE-754 double — so they widen any
/// integer input through here and return a `Double` (e.g. `CEILING(0)` → `0.0`).
/// A `Decimal128` widens to its f64 value too (via [`decimal_to_f64`]), the
/// same way arithmetic operators read it. Every decimal has one (`NaN` and
/// `±Infinity` included); `decimal_to_f64`'s `None` is only defensive.
fn f64_arg(v: &Value) -> Option<f64> {
    match v {
        Value::Defined(Bson::Int32(i)) => Some(*i as f64),
        Value::Defined(Bson::Int64(i)) => Some(*i as f64),
        Value::Defined(Bson::Double(f)) => Some(*f),
        Value::Defined(Bson::Decimal128(d)) => decimal_to_f64(d),
        _ => None,
    }
}

/// Convert a parsed JSON value into BSON — the shared backbone of the
/// `STRINGTOARRAY` / `STRINGTOOBJECT` parsers. Integers become `Int64`, reals
/// `Double`; object key order is preserved (serde_json's `preserve_order`).
fn json_to_bson(v: serde_json::Value) -> Bson {
    use serde_json::Value as J;
    match v {
        J::Null => Bson::Null,
        J::Bool(b) => Bson::Boolean(b),
        J::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => Bson::Int64(i),
            (None, Some(f)) => Bson::Double(f),
            _ => Bson::Null,
        },
        J::String(s) => Bson::String(s),
        J::Array(a) => Bson::Array(a.into_iter().map(json_to_bson).collect()),
        J::Object(o) => {
            let mut doc = bson::Document::new();
            for (k, val) in o {
                doc.insert(k, json_to_bson(val));
            }
            Bson::Document(doc)
        }
    }
}

/// Extract a strict integer value — Cosmos's `INT*` and bitwise functions operate
/// on integers only. Integer-typed, or a `Double` or `Decimal128` with no
/// fractional part; a fractional or non-numeric argument yields `None`
/// (→ undefined).
fn int_value(v: &Value) -> Option<i64> {
    match v {
        Value::Defined(Bson::Int32(i)) => Some(*i as i64),
        Value::Defined(Bson::Int64(i)) => Some(*i),
        Value::Defined(Bson::Double(f)) => integral_f64(*f),
        Value::Defined(Bson::Decimal128(d)) => decimal_to_f64(d).and_then(integral_f64),
        _ => None,
    }
}

/// [`int_value`]'s rule for a non-integer type: a finite, integral `f64` in
/// `[-2^63, 2^63)`, the rule `IS_INTEGER` uses. 2^63 itself is out of range,
/// so it can't saturate to `i64::MAX`.
fn integral_f64(f: f64) -> Option<i64> {
    is_integer::is_i64_value(f).then_some(f as i64)
}

/// Extract a numeric argument as `i64`, truncating a finite `Double` or
/// `Decimal128`. Used by the string and array functions for character
/// positions, lengths, and counts.
fn int_arg(v: &Value) -> Option<i64> {
    match v {
        Value::Defined(Bson::Int32(i)) => Some(*i as i64),
        Value::Defined(Bson::Int64(i)) => Some(*i),
        Value::Defined(Bson::Double(f)) => truncated_f64(*f),
        Value::Defined(Bson::Decimal128(d)) => decimal_to_f64(d).and_then(truncated_f64),
        _ => None,
    }
}

/// [`int_arg`]'s rule for a non-integer type: truncate a finite `f64`.
fn truncated_f64(f: f64) -> Option<i64> {
    f.is_finite().then_some(f as i64)
}

/// Consume a `Value` into an owned BSON array, or `None` if it is not an array.
/// Lets the array functions build their result by moving elements rather than
/// cloning them.
fn into_array(v: Value) -> Option<Vec<Bson>> {
    match v {
        Value::Defined(Bson::Array(a)) => Some(a),
        _ => None,
    }
}

/// Value-based element equality for the array/set functions: numerics coerce by
/// value (the same rule `=` and `ARRAY_CONTAINS` use), and the structural types
/// the scalar comparator can't order (arrays, documents) fall back to BSON
/// equality.
///
/// This is not yet the shared comparator ([`crate::eval::values_equal`]): the
/// callers receive the query's dialect but don't use it yet (#118).
fn bson_eq(a: &Bson, b: &Bson) -> bool {
    match crate::eval::compare_values(a, b) {
        Some(ord) => ord == Ordering::Equal,
        None => a == b,
    }
}

/// Whether `arr` contains an element equal to `needle` under [`bson_eq`].
fn contains_eq(arr: &[Bson], needle: &Bson) -> bool {
    arr.iter().any(|e| bson_eq(e, needle))
}

/// Shared logic for the string predicate functions (`STARTSWITH`, `ENDSWITH`,
/// `CONTAINS`, `STRINGEQUALS`): pull two string args plus an optional
/// case-insensitivity flag (arg index 2, default `false`), then apply `f`. A
/// non-string in either of the first two args yields `Undefined`. Callers must
/// arity-check that at least two args are present.
fn str_match(args: &[Value], f: impl Fn(&str, &str) -> bool) -> Value {
    let ignore_case = matches!(args.get(2), Some(Value::Defined(Bson::Boolean(true))));
    match (str_arg(&args[0]), str_arg(&args[1])) {
        (Some(a), Some(b)) => {
            let matched = if ignore_case {
                f(&a.to_lowercase(), &b.to_lowercase())
            } else {
                f(a, b)
            };
            Value::Defined(Bson::Boolean(matched))
        }
        _ => Value::Undefined,
    }
}

/// Arity check for the string predicates that take an optional ignore-case flag.
fn arity_2_or_3(name: &str, args: &[Value]) -> Result<()> {
    if args.len() == 2 || args.len() == 3 {
        Ok(())
    } else {
        Err(arity_err(name, "2 or 3"))
    }
}

/// Test helper: [`call`] under [`Dialect::Cosmos`], for the per-function
/// test modules (which import it as `call`).
#[cfg(test)]
fn call_cosmos(name: &str, args: Vec<Value>) -> Result<Value> {
    call(name, args, Dialect::Cosmos)
}

/// Test helper shared by the per-function test modules.
#[cfg(test)]
fn def(b: impl Into<Bson>) -> Value {
    Value::Defined(b.into())
}

/// Assert a function returned a `Double` close to `expected`. The transcendental
/// math functions (`EXP`, `LOG`, `LOG10`) can differ from the doc's value in the
/// last ULP depending on the platform's libm, so they compare with a tolerance.
#[cfg(test)]
fn approx(got: Value, expected: f64) {
    match got {
        Value::Defined(Bson::Double(f)) => {
            let tol = 1e-9 * expected.abs().max(1.0);
            assert!((f - expected).abs() <= tol, "got {f}, want ~{expected}");
        }
        _ => panic!("expected a Double result"),
    }
}

#[cfg(test)]
mod tests {
    use super::{DISPATCHED, call_cosmos as call, def, is_builtin};
    use crate::value::Value;

    // Cross-function conventions (see the module docs).

    #[test]
    fn numeric_helpers_widen_decimal_to_f64() {
        let dec = |s: &str| def(s.parse::<bson::Decimal128>().unwrap());
        assert_eq!(super::f64_arg(&dec("-2.5")), Some(-2.5));
        assert_eq!(super::f64_arg(&dec("4")), Some(4.0));
        assert_eq!(super::f64_arg(&dec("Infinity")), Some(f64::INFINITY));
        assert!(super::f64_arg(&dec("NaN")).is_some_and(f64::is_nan));
        assert_eq!(super::num_arg(&dec("4")), Some(bson::Bson::Double(4.0)));
        assert_eq!(super::num_arg(&dec("-2.5")), Some(bson::Bson::Double(-2.5)));
    }

    /// Each case's decimal arguments must give `expected`, and the same as the
    /// equivalent `Double`s.
    fn assert_decimal_like_double(name: &str, args: &[&str], expected: Value) {
        let parse = |a: &str| -> Value {
            match a.strip_prefix("d:") {
                Some(n) => def(n.parse::<bson::Decimal128>().unwrap()),
                None => def(a),
            }
        };
        let as_double = |a: &str| -> Value {
            match a.strip_prefix("d:") {
                Some(n) => def(n.parse::<f64>().unwrap()),
                None => def(a),
            }
        };
        let got = call(name, args.iter().map(|a| parse(a)).collect()).unwrap();
        let via_double = call(name, args.iter().map(|a| as_double(a)).collect()).unwrap();
        assert_eq!(got, expected, "{name}{args:?}");
        assert_eq!(got, via_double, "{name}{args:?} vs Double");
    }

    #[test]
    fn integer_functions_accept_an_integral_decimal() {
        assert_decimal_like_double("INTADD", &["d:4", "d:1"], def(5_i64));
        assert_decimal_like_double("INTMUL", &["d:-3", "d:2"], def(-6_i64));
        assert_decimal_like_double("INTBITAND", &["d:6", "d:3"], def(2_i64));
        assert_decimal_like_double("INTBITLEFTSHIFT", &["d:1", "d:3"], def(8_i64));
        assert_decimal_like_double("INTBITNOT", &["d:0"], def(-1_i64));
        // Trailing zeros don't make a decimal fractional.
        assert_decimal_like_double("INTADD", &["d:4.00", "d:1"], def(5_i64));
    }

    #[test]
    fn integer_functions_reject_a_non_integral_decimal() {
        for bad in ["d:2.5", "d:NaN", "d:Infinity", "d:-Infinity", "d:1E+30"] {
            assert_decimal_like_double("INTADD", &[bad, "d:1"], Value::Undefined);
            assert_decimal_like_double("INTBITOR", &["d:1", bad], Value::Undefined);
        }
    }

    #[test]
    fn count_and_position_arguments_accept_a_decimal() {
        let arr = || def(bson::bson!([1, 2, 3]));
        let dec = |s: &str| def(s.parse::<bson::Decimal128>().unwrap());

        assert_decimal_like_double("LEFT", &["abc", "d:2"], def("ab"));
        assert_decimal_like_double("RIGHT", &["abc", "d:2"], def("bc"));
        assert_decimal_like_double("SUBSTRING", &["abc", "d:1", "d:1"], def("b"));
        assert_decimal_like_double("INDEX_OF", &["abcabc", "b", "d:2"], def(4_i64));
        assert_decimal_like_double("REPLICATE", &["a", "d:3"], def("aaa"));
        // A fractional decimal truncates, as a fractional Double does.
        assert_decimal_like_double("LEFT", &["abc", "d:1.9"], def("a"));
        // A non-finite one is undefined, as a non-finite Double is.
        assert_decimal_like_double("LEFT", &["abc", "d:NaN"], Value::Undefined);
        assert_decimal_like_double("RIGHT", &["abc", "d:Infinity"], Value::Undefined);

        assert_eq!(
            call("ARRAY_SLICE", vec![arr(), dec("1"), dec("1")]).unwrap(),
            def(bson::bson!([2]))
        );
        assert_eq!(
            call("ARRAY_SLICE", vec![arr(), dec("-2")]).unwrap(),
            call("ARRAY_SLICE", vec![arr(), def(-2.0_f64)]).unwrap()
        );
        assert_eq!(
            call("CHOOSE", vec![dec("2"), def("a"), def("b")]).unwrap(),
            def("b")
        );
        assert_eq!(
            call("CHOOSE", vec![dec("1.9"), def("a"), def("b")]).unwrap(),
            call("CHOOSE", vec![def(1.9_f64), def("a"), def("b")]).unwrap()
        );
    }

    /// Every function that reads an integer through `int_value`, with the
    /// argument under test as `{}` and the others fixed.
    const INT_VALUE_CALLS: &[(&str, &[&str])] = &[
        ("INTADD", &["{}", "1"]),
        ("INTADD", &["1", "{}"]),
        ("INTSUB", &["{}", "1"]),
        ("INTSUB", &["1", "{}"]),
        ("INTMUL", &["{}", "1"]),
        ("INTMUL", &["1", "{}"]),
        ("INTDIV", &["{}", "1"]),
        ("INTDIV", &["1", "{}"]),
        ("INTMOD", &["{}", "7"]),
        ("INTMOD", &["7", "{}"]),
        ("INTBITAND", &["{}", "-1"]),
        ("INTBITAND", &["-1", "{}"]),
        ("INTBITOR", &["{}", "0"]),
        ("INTBITOR", &["0", "{}"]),
        ("INTBITXOR", &["{}", "0"]),
        ("INTBITXOR", &["0", "{}"]),
        ("INTBITNOT", &["{}"]),
        ("INTBITLEFTSHIFT", &["{}", "1"]),
        ("INTBITLEFTSHIFT", &["1", "{}"]),
        ("INTBITRIGHTSHIFT", &["{}", "1"]),
        ("INTBITRIGHTSHIFT", &["1", "{}"]),
        ("TICKSTODATETIME", &["{}"]),
        ("TIMESTAMPTODATETIME", &["{}"]),
        (
            "DATETIMEADD",
            &["s:ns", "{}", "s:2020-01-01T00:00:00.0000000Z"],
        ),
        (
            "DATETIMEBIN",
            &["s:2020-01-01T00:00:00.0000000Z", "s:ns", "{}"],
        ),
        ("DATETIMEFROMPARTS", &["{}", "1", "1"]),
        (
            "DATETIMEFROMPARTS",
            &["2020", "1", "1", "0", "0", "0", "{}"],
        ),
    ];

    /// Call `name` with `x` in place of `{}`; `s:` marks a string, anything
    /// else is an `Int64`.
    fn call_with(name: &str, args: &[&str], x: &Value) -> Value {
        let args = args
            .iter()
            .map(|a| match (*a, a.strip_prefix("s:")) {
                ("{}", _) => x.clone(),
                (_, Some(s)) => def(s),
                (n, None) => def(n.parse::<i64>().unwrap()),
            })
            .collect();
        call(name, args).unwrap()
    }

    #[test]
    fn integer_arguments_reject_two_to_the_63() {
        // Regression for #119: 2^63 (`i64::MAX as f64`) passed the range check
        // and saturated to `i64::MAX`, so `INTSUB(2^63, 1)` was
        // 9223372036854775806 instead of undefined.
        let two_63 = 9_223_372_036_854_775_808_f64;
        let dec = |s: &str| def(s.parse::<bson::Decimal128>().unwrap());
        let out_of_range = [
            def(two_63),
            // The next double below -2^63 = `i64::MIN`.
            def(-9_223_372_036_854_777_856_f64),
            dec("9223372036854775808"),
            // A decimal reads as its f64 value, so `i64::MAX` written as a
            // decimal rounds to 2^63 and is out of range too, as it is for
            // the nearest `Double`.
            dec("9223372036854775807"),
            dec("-9223372036854777856"),
        ];
        for (name, args) in INT_VALUE_CALLS {
            for x in &out_of_range {
                assert_eq!(
                    call_with(name, args, x),
                    Value::Undefined,
                    "{name}{args:?} with {x:?}"
                );
            }
        }
        assert_eq!(
            call("INTSUB", vec![def(two_63), def(1)]).unwrap(),
            Value::Undefined
        );
        assert_eq!(
            call("INTBITNOT", vec![def(two_63)]).unwrap(),
            Value::Undefined
        );
    }

    #[test]
    fn integer_arguments_accept_the_ends_of_the_range() {
        // -2^63 is exactly `i64::MIN`; 2^63 - 1024 is the largest double below
        // 2^63. Each reads as the integer it equals, as a `Double` or a
        // `Decimal128`.
        let dec = |s: &str| def(s.parse::<bson::Decimal128>().unwrap());
        let cases = [
            (
                i64::MIN,
                -9_223_372_036_854_775_808_f64,
                "-9223372036854775808",
            ),
            (
                9_223_372_036_854_774_784,
                9_223_372_036_854_774_784_f64,
                "9223372036854774784",
            ),
        ];
        for (int, double, decimal) in cases {
            assert_eq!(double as i64, int);
            for (name, args) in INT_VALUE_CALLS {
                let want = call_with(name, args, &def(int));
                assert_eq!(
                    call_with(name, args, &def(double)),
                    want,
                    "{name}{args:?} with {double}"
                );
                assert_eq!(
                    call_with(name, args, &dec(decimal)),
                    want,
                    "{name}{args:?} with decimal {decimal}"
                );
            }
        }
        // Spot-check that these really are read, not undefined.
        assert_eq!(
            call("INTBITNOT", vec![def(-9_223_372_036_854_775_808_f64)]).unwrap(),
            def(i64::MAX)
        );
        assert_eq!(
            call("INTSUB", vec![def(9_223_372_036_854_774_784_f64), def(1)]).unwrap(),
            def(9_223_372_036_854_774_783_i64)
        );
        assert_eq!(
            call("INTADD", vec![dec("-9223372036854775808"), def(0)]).unwrap(),
            def(i64::MIN)
        );
    }

    #[test]
    fn type_mismatch_is_undefined_not_error() {
        assert!(call("UPPER", vec![def(1)]).unwrap().is_undefined());
    }

    #[test]
    fn wrong_arity_is_error() {
        assert!(call("UPPER", vec![]).is_err());
    }

    #[test]
    fn unknown_function_is_error() {
        assert!(call("NOPE", vec![]).is_err());
    }

    #[test]
    fn names_are_case_insensitive() {
        assert_eq!(call("uPpEr", vec![def("ab")]).unwrap(), def("AB"));
    }

    #[test]
    fn every_dispatched_name_is_builtin_and_dispatches() {
        for &name in DISPATCHED {
            assert!(is_builtin(name), "{name}");
            assert!(is_builtin(&name.to_ascii_lowercase()), "{name}");
            // Any error is the function's own (arity), never "unknown function".
            if let Err(e) = call(name, vec![]) {
                assert!(!e.message.contains("unknown function"), "{name}: {e:?}");
            }
        }
    }

    #[test]
    fn evaluator_resolved_and_aggregate_names_are_builtin() {
        for name in [
            "GETCURRENTDATETIME",
            "getCurrentTicksStatic",
            "RAND",
            "rand",
            "COUNT",
            "sum",
            "ARRAY_AGG",
            "Collect",
        ] {
            assert!(is_builtin(name), "{name}");
        }
    }

    #[test]
    fn unknown_names_are_not_builtin() {
        for name in ["NOSUCHFN", "", "UPPERX", "IS_DEFINE", "udf.f"] {
            assert!(!is_builtin(name), "{name}");
        }
    }
}
