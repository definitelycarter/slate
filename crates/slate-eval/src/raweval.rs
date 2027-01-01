//! Borrowing scalar-expression evaluation over raw BSON bytes.
//!
//! This is the storage-path twin of [`crate::eval`]. Where `eval` decodes a
//! whole document into owned `bson::Bson` and walks that, `raweval` walks the
//! raw bytes directly: identifier lookup, member/index access, and scalar
//! comparison are **zero-copy**, borrowing straight out of the input document.
//! Only genuinely *computed* values (arithmetic results, function returns,
//! constructed objects/arrays) materialize an owned `Bson`.
//!
//! The two evaluators must agree on semantics or `WHERE`/`ORDER BY` would drift
//! between the in-memory `slate-sql` engine and the storage-backed
//! `slate-executor`. They cannot: every leaf rule — comparison, numeric
//! coercion, arithmetic, three-valued logic, function dispatch — is the single
//! shared definition in [`crate::eval`], reused here verbatim. A differential
//! test (`raw_matches_owned`) pins this down.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;

use bson::raw::{BindRawBsonRef, CString, RawArrayBuf, RawBsonRef, RawDocument, RawDocumentBuf};
use bson::spec::ElementType;
use bson::{Bson, RawBson};

use crate::error::{EvalError, Result};
use crate::eval::{
    Num, Scalar, and3, arith, as_number, cmp_pred, compare_scalar, decimal_to_f64, field_hasher,
    finish_group_document, group_tag, group_values_equal, hash_group_binary, hash_group_bson,
    hash_group_decimal_bytes, hash_group_document, hash_group_object_id, hash_group_scalar,
    hash_group_str, hash_group_timestamp, or3, scalar_of_bson, scalars_equal, values_equal,
};
use crate::functions::InvalidRegex;
use crate::value::Value;
use slate_ast::{BinOp, Dialect, Expression, Literal, UnaryOp};
use slate_rawbson::{MAX_DATA_DEPTH, RawField, TooDeep, check_bson_depth, to_bson, to_document};
use slate_udf::{Udf, UdfBag};

/// The result of evaluating a [`Expression`] over raw bytes.
///
/// `Ref` borrows directly from the input document (the common, fast case);
/// `Owned`/`OwnedRaw` hold a value computed during evaluation.
#[derive(Debug, Clone)]
pub enum RawValue<'a> {
    Undefined,
    Ref(RawBsonRef<'a>),
    /// A computed scalar/value held as owned `Bson` (arithmetic, function
    /// results) — reuses the owned evaluator's logic.
    Owned(Bson),
    /// A computed value already in raw form (a constructed object/array). Kept
    /// raw so it reaches the output stream without a re-serialize round-trip.
    OwnedRaw(RawBson),
}

impl<'a> RawValue<'a> {
    pub fn is_undefined(&self) -> bool {
        matches!(self, RawValue::Undefined)
    }

    /// The boolean value, or `None` if this is not a defined boolean. Used by
    /// `Filter` to apply the three-valued `WHERE` rule (only `Some(true)` keeps
    /// a row).
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            RawValue::Ref(RawBsonRef::Boolean(b)) => Some(*b),
            RawValue::Owned(Bson::Boolean(b)) => Some(*b),
            _ => None,
        }
    }

    /// Bridge a computed owned [`Value`] (e.g. a function result) into a
    /// `RawValue`.
    pub fn from_value(v: Value) -> Self {
        match v {
            Value::Undefined => RawValue::Undefined,
            Value::Defined(b) => RawValue::Owned(b),
        }
    }

    /// Materialize into an owned [`Value`]. Used where downstream needs owned
    /// values (function arguments, `ORDER BY` keys); `Ref` pays one copy here.
    pub fn into_value(self) -> Result<Value> {
        Ok(match self {
            RawValue::Undefined => Value::Undefined,
            RawValue::Owned(b) => Value::Defined(b),
            RawValue::Ref(r) => Value::Defined(to_bson(r).map_err(decode_err)?),
            RawValue::OwnedRaw(rb) => {
                Value::Defined(to_bson(rb.as_raw_bson_ref()).map_err(decode_err)?)
            }
        })
    }

    /// Materialize into an owned [`RawBson`] for the output stream, or `None`
    /// when undefined (which drops the row / omits the field). A `Ref` is a
    /// single byte copy; an `Owned` re-serializes.
    pub fn into_raw(self) -> Result<Option<RawBson>> {
        Ok(match self {
            RawValue::Undefined => None,
            RawValue::Ref(r) => Some(RawBson::from(r)),
            RawValue::Owned(b) => Some(RawBson::try_from(b).map_err(|e| EvalError {
                message: format!("could not encode projected value: {e}"),
            })?),
            // Already raw — no re-serialize.
            RawValue::OwnedRaw(rb) => Some(rb),
        })
    }
}

/// The bindings visible to a raw expression: alias → bound raw value, plus
/// optional query parameters (`@name`) as a raw document, an optional random
/// source for `RAND()`, and the injected clock reading for `GETCURRENT*`.
pub struct RowEnv<'a> {
    bindings: &'a [(&'a str, RawBsonRef<'a>)],
    params: Option<&'a RawDocument>,
    /// Injected random source backing `RAND()`. `RAND()` must produce a *fresh*
    /// value per call, so it takes a *callable* — the closure owns its mutable
    /// PRNG state behind interior mutability, so the evaluator stays a pure
    /// caller (no new mutable state in eval itself); each call returns a value in
    /// `[0, 1)`. `None` (the default) makes `RAND()` undefined.
    rng: Option<&'a dyn Fn() -> f64>,
    /// Injected clock reading (epoch milliseconds), captured once per
    /// transaction, backing the `GETCURRENT*` functions. Unlike `RAND()` this is
    /// a *static* value — every `GETCURRENT*` in a query sees the same instant —
    /// so it is a plain value, not a callable. `None` (the default) makes the
    /// clock functions undefined (e.g. evaluating outside a transaction).
    clock: Option<i64>,
}

impl<'a> RowEnv<'a> {
    pub fn new(bindings: &'a [(&'a str, RawBsonRef<'a>)], params: Option<&'a RawDocument>) -> Self {
        Self {
            bindings,
            params,
            rng: None,
            clock: None,
        }
    }

    /// Attach the injected random source backing `RAND()` (see [`RowEnv::rng`]).
    pub fn with_rng(mut self, rng: Option<&'a dyn Fn() -> f64>) -> Self {
        self.rng = rng;
        self
    }

    /// Attach the injected clock reading (epoch ms) backing `GETCURRENT*` (see
    /// [`RowEnv::clock`]).
    pub fn with_clock(mut self, clock: Option<i64>) -> Self {
        self.clock = clock;
        self
    }

    fn lookup(&self, name: &str) -> RawValue<'a> {
        for (n, v) in self.bindings {
            if *n == name {
                return RawValue::Ref(*v);
            }
        }
        RawValue::Undefined
    }

    /// The first (in single-binding mode, only) bound value, without a name
    /// lookup. Used by the compiled fast path for the sole `FROM` alias.
    fn sole_row(&self) -> RawValue<'a> {
        match self.bindings.first() {
            Some((_, v)) => RawValue::Ref(*v),
            None => RawValue::Undefined,
        }
    }

    fn param(&self, name: &str) -> Result<RawValue<'a>> {
        match self.params {
            Some(p) => match get_field(p, name)? {
                Some(r) => Ok(RawValue::Ref(r)),
                None => Ok(RawValue::Undefined),
            },
            None => Ok(RawValue::Undefined),
        }
    }
}

/// Evaluate a scalar expression in `env`, borrowing from the input where
/// possible. `dialect` decides how `=` and the value-comparing functions
/// compare (the compiled form bakes it in instead; see [`compile`]).
pub fn eval<'a>(expr: &'a Expression, env: &RowEnv<'a>, dialect: Dialect) -> Result<RawValue<'a>> {
    match expr {
        Expression::Literal(lit) => Ok(literal_value(lit)),
        // A materialized value: cheap to clone (literals are scalars). The
        // borrowed-bytes fast paths apply to bound rows, not query constants.
        Expression::Value(b) => Ok(RawValue::Owned(b.clone())),
        Expression::Identifier(name) => Ok(env.lookup(name)),
        Expression::Parameter(name) => env.param(name),
        // Extracted into a correlated-apply node by the planner; never seen here.
        Expression::Subquery { .. } => Err(EvalError {
            message: "subquery must be lowered by the planner, not evaluated directly".into(),
        }),
        // UDFs are resolved and baked at compile time (see `compile`), and every
        // query position (WHERE, SELECT, ORDER BY, GROUP BY, aggregate
        // arguments, JOIN … IN) evaluates the compiled form. The interpreted
        // walk is left to in-place update expressions, which come from the Mongo
        // update translator and so never contain a UDF call.
        Expression::Udf { name, .. } => Err(EvalError {
            message: format!("user-defined function udf.{name} is not supported in this position"),
        }),

        Expression::Member { base, field } => member_access(eval(base, env, dialect)?, field),
        Expression::Index { base, index } => {
            let b = eval(base, env, dialect)?;
            let i = eval(index, env, dialect)?;
            index_access(b, i)
        }

        Expression::Unary { op, expr } => Ok(eval_unary(*op, eval(expr, env, dialect)?)),

        Expression::Binary { op, lhs, rhs } => eval_binary(*op, lhs, rhs, env, dialect),

        Expression::Function { name, args } => eval_function(name, args, env, dialect),

        Expression::Object(fields) => build_object(fields, env, dialect),
        Expression::Array(items) => build_array(items, env, dialect),

        Expression::PathGet { base, path } => get_path(eval(base, env, dialect)?, path),
        Expression::MultikeyEq {
            base,
            index_path,
            value,
        } => {
            let resolved = {
                // `.[]` markers only say "an array is here" — drop them; GET_PATH
                // distributes over any array. The verbatim path is for the planner.
                let segments: Vec<&str> = index_path.split('.').filter(|s| *s != "[]").collect();
                get_path(eval(base, env, dialect)?, &segments)?
            };
            let needle = eval(value, env, dialect)?;
            array_contains_value(resolved, needle, dialect)
        }
    }
}

/// Dispatch a function call. The hottest predicates have zero-materialization
/// fast paths — they walk raw bytes instead of converting arguments to owned
/// `Bson` — and must agree with [`crate::functions`], which the differential
/// `raw_matches_owned` test pins down. Everything else materializes its
/// arguments and dispatches through the shared [`crate::functions::call`].
fn eval_function<'a>(
    name: &str,
    args: &'a [Expression],
    env: &RowEnv<'a>,
    dialect: Dialect,
) -> Result<RawValue<'a>> {
    if args.len() == 1 {
        if name.eq_ignore_ascii_case("IS_DEFINED") {
            return Ok(bool_value(!eval(&args[0], env, dialect)?.is_undefined()));
        }
        if name.eq_ignore_ascii_case("IS_NULL") {
            return Ok(bool_value(is_null(&eval(&args[0], env, dialect)?)));
        }
    }
    if args.len() == 2 && name.eq_ignore_ascii_case("ARRAY_CONTAINS") {
        let arr = eval(&args[0], env, dialect)?;
        let needle = eval(&args[1], env, dialect)?;
        return array_contains_value(arr, needle, dialect);
    }
    if args.is_empty() && crate::functions::is_current_time(name) {
        return current_time(name, env);
    }
    if args.is_empty() && crate::functions::is_rand(name) {
        return Ok(rand_value(env));
    }

    let mut vals = Vec::with_capacity(args.len());
    for a in args {
        vals.push(eval(a, env, dialect)?.into_value()?);
    }
    crate::functions::call(name, vals, dialect).map(RawValue::from_value)
}

/// Resolve a `GETCURRENT*` function from the injected clock reading (epoch ms).
/// Undefined when no clock is attached (the `None` default).
fn current_time<'a>(name: &str, env: &RowEnv<'a>) -> Result<RawValue<'a>> {
    let Some(now_ms) = env.clock else {
        return Ok(RawValue::Undefined);
    };
    Ok(RawValue::from_value(crate::functions::current_time(
        name, now_ms,
    )))
}

/// Resolve `RAND()` from the random source the executor threads in. Each call
/// draws a *fresh* value in `[0, 1)` (the source owns the PRNG state), so two
/// `RAND()` calls in one query need not agree — unlike the clock. Undefined if
/// no source is injected, mirroring `current_time` when `$now` is absent.
fn rand_value<'a>(env: &RowEnv<'a>) -> RawValue<'a> {
    match env.rng {
        Some(rng) => RawValue::Owned(Bson::Double(rng())),
        None => RawValue::Undefined,
    }
}

fn is_null(v: &RawValue) -> bool {
    matches!(
        v,
        RawValue::Ref(RawBsonRef::Null)
            | RawValue::Owned(Bson::Null)
            | RawValue::OwnedRaw(RawBson::Null)
    )
}

/// `ARRAY_CONTAINS(array, needle)` over raw bytes: iterate the array in place
/// and compare each element to `needle` with the shared scalar comparator — no
/// materialization of the array. Mirrors the owned [`crate::functions`] version:
/// a non-array `array` (or undefined `needle`) yields undefined.
fn array_contains<'a>(arr: &RawValue, needle: &RawValue) -> RawValue<'a> {
    if needle.is_undefined() {
        return RawValue::Undefined;
    }
    let nscalar = value_scalar(needle);
    let eq = |elem: Option<Scalar>| match (&elem, &nscalar) {
        (Some(e), Some(n)) => compare_scalar(e, n) == Some(Ordering::Equal),
        _ => false,
    };
    let found = match arr {
        RawValue::Ref(RawBsonRef::Array(a)) => a.into_iter().any(|e| match e {
            Ok(elem) => eq(scalar_of_raw(elem)),
            Err(_) => false,
        }),
        // A computed raw array, e.g. from GET_PATH distributing over subdocs.
        RawValue::OwnedRaw(RawBson::Array(a)) => a.into_iter().any(|e| match e {
            Ok(elem) => eq(scalar_of_raw(elem)),
            Err(_) => false,
        }),
        RawValue::Owned(Bson::Array(items)) => items.iter().any(|b| eq(scalar_of_bson(b))),
        _ => return RawValue::Undefined,
    };
    bool_value(found)
}

/// `ARRAY_CONTAINS(array, needle)` dispatch, also used for the Mongo multikey
/// equality (`MultikeyEq`): a scalar (or undefined) needle uses the zero-alloc
/// raw fast path above; any other needle (an object, array, `ObjectId`, …)
/// needs value equality ([`crate::eval::values_equal`]), so it defers to the
/// owned [`crate::functions`] implementation.
fn array_contains_value<'a>(
    arr: RawValue<'a>,
    needle: RawValue<'a>,
    dialect: Dialect,
) -> Result<RawValue<'a>> {
    if needle.is_undefined() || value_scalar(&needle).is_some() {
        return Ok(array_contains(&arr, &needle));
    }
    crate::functions::call(
        "ARRAY_CONTAINS",
        vec![arr.into_value()?, needle.into_value()?],
        dialect,
    )
    .map(RawValue::from_value)
}

/// Resolve a dotted path against `base`, distributing over arrays. A document
/// consumes the next segment; an array applies the *same* remaining segments to
/// each element and flattens the results one level. Returns a scalar for a
/// plain path, or an array when an array was traversed.
fn get_path<'a, S: AsRef<str>>(base: RawValue<'a>, segments: &[S]) -> Result<RawValue<'a>> {
    let Some((head, rest)) = segments.split_first() else {
        return Ok(base);
    };
    match base {
        RawValue::Ref(RawBsonRef::Array(a)) => {
            let mut out = RawArrayBuf::new();
            for elem in a {
                let elem = elem.map_err(decode_err)?;
                // The array itself doesn't consume a segment — distribute.
                append_flatten(&mut out, get_path(RawValue::Ref(elem), segments)?)?;
            }
            Ok(RawValue::OwnedRaw(RawBson::Array(out)))
        }
        RawValue::Ref(RawBsonRef::Document(d)) => match get_field(d, head.as_ref())? {
            Some(v) => get_path(RawValue::Ref(v), rest),
            None => Ok(RawValue::Undefined),
        },
        _ => Ok(RawValue::Undefined),
    }
}

/// Append a path-resolution result to `out`, flattening one array level and
/// dropping undefined (Mongo array-path semantics).
fn append_flatten(out: &mut RawArrayBuf, value: RawValue) -> Result<()> {
    match value {
        RawValue::Undefined => {}
        RawValue::OwnedRaw(RawBson::Array(inner)) => {
            for e in &inner {
                out.push(RawBson::from(e.map_err(decode_err)?));
            }
        }
        v => {
            if let Some(raw) = v.into_raw()? {
                out.push(raw);
            }
        }
    }
    Ok(())
}

fn literal_value(lit: &Literal) -> RawValue<'_> {
    match lit {
        Literal::Null => RawValue::Ref(RawBsonRef::Null),
        Literal::Bool(b) => RawValue::Ref(RawBsonRef::Boolean(*b)),
        Literal::Int(i) => RawValue::Ref(RawBsonRef::Int64(*i)),
        Literal::Float(f) => RawValue::Ref(RawBsonRef::Double(*f)),
        Literal::Str(s) => RawValue::Ref(RawBsonRef::String(s)),
    }
}

// ── Path access ─────────────────────────────────────────────────

fn member_access<'a>(base: RawValue<'a>, field: &str) -> Result<RawValue<'a>> {
    Ok(match base {
        RawValue::Ref(RawBsonRef::Document(d)) => match get_field(d, field)? {
            Some(v) => RawValue::Ref(v),
            None => RawValue::Undefined,
        },
        // Member access on a *computed* document is rare (e.g. `{...}.x`); the
        // child must be cloned out since it cannot outlive the temporary.
        RawValue::Owned(Bson::Document(mut doc)) => doc
            .remove(field)
            .map_or(RawValue::Undefined, RawValue::Owned),
        RawValue::OwnedRaw(RawBson::Document(buf)) => match get_field(&buf, field)? {
            Some(r) => RawValue::OwnedRaw(RawBson::from(r)),
            None => RawValue::Undefined,
        },
        _ => RawValue::Undefined,
    })
}

fn index_access<'a>(base: RawValue<'a>, index: RawValue<'a>) -> Result<RawValue<'a>> {
    Ok(match base {
        RawValue::Ref(RawBsonRef::Array(a)) => match value_as_usize(&index) {
            Some(i) => match a.get(i).map_err(decode_err)? {
                Some(v) => RawValue::Ref(v),
                None => RawValue::Undefined,
            },
            None => RawValue::Undefined,
        },
        RawValue::Ref(RawBsonRef::Document(d)) => match value_as_str(&index) {
            Some(k) => match get_field(d, k)? {
                Some(v) => RawValue::Ref(v),
                None => RawValue::Undefined,
            },
            None => RawValue::Undefined,
        },
        // Computed array/object indexing (rare): values are owned and cloned out.
        RawValue::Owned(Bson::Array(arr)) => match value_as_usize(&index) {
            Some(i) => arr
                .into_iter()
                .nth(i)
                .map_or(RawValue::Undefined, RawValue::Owned),
            None => RawValue::Undefined,
        },
        RawValue::Owned(Bson::Document(mut doc)) => match value_as_str(&index) {
            Some(k) => doc.remove(k).map_or(RawValue::Undefined, RawValue::Owned),
            None => RawValue::Undefined,
        },
        // Computed *raw* array/object indexing: clone the element out.
        RawValue::OwnedRaw(RawBson::Array(buf)) => match value_as_usize(&index) {
            Some(i) => match buf.get(i).map_err(decode_err)? {
                Some(v) => RawValue::OwnedRaw(RawBson::from(v)),
                None => RawValue::Undefined,
            },
            None => RawValue::Undefined,
        },
        RawValue::OwnedRaw(RawBson::Document(buf)) => match value_as_str(&index) {
            Some(k) => match get_field(&buf, k)? {
                Some(v) => RawValue::OwnedRaw(RawBson::from(v)),
                None => RawValue::Undefined,
            },
            None => RawValue::Undefined,
        },
        _ => RawValue::Undefined,
    })
}

fn get_field<'a>(d: &'a RawDocument, field: &str) -> Result<Option<RawBsonRef<'a>>> {
    // Scan the raw bytes directly (slate-rawbson) rather than the bson crate's
    // validating `RawDocument::get`, which UTF-8-checks every key it skips. This
    // is the hot per-row field lookup behind `Member`/path access. `RawField::get`
    // resolves one flat segment (callers descend dot-paths a hop at a time) and
    // `.value()` preserves an explicit `Null` (unlike `get_value`), so
    // `IS_NULL`/`c.field == null` still see it. Malformed bytes read as missing,
    // matching v1's filter path; stored documents are validated on write.
    Ok(RawField::get(d.as_bytes(), field).and_then(|f| f.value()))
}

// ── Unary ───────────────────────────────────────────────────────

fn eval_unary<'a>(op: UnaryOp, v: RawValue<'a>) -> RawValue<'a> {
    match op {
        UnaryOp::Not => match v.as_bool() {
            Some(b) => bool_value(!b),
            None => RawValue::Undefined,
        },
        UnaryOp::Neg => match value_num(&v) {
            // `-i64::MIN` overflows; undefined, like the checked `+`/`-`/`*`.
            Some(Num::Int(i)) => match i.checked_neg() {
                Some(n) => RawValue::Owned(Bson::Int64(n)),
                None => RawValue::Undefined,
            },
            Some(Num::Float(f)) => RawValue::Owned(Bson::Double(-f)),
            None => RawValue::Undefined,
        },
    }
}

// ── Binary (comparison + arithmetic + logic) ────────────────────

fn eval_binary<'a>(
    op: BinOp,
    lhs: &'a Expression,
    rhs: &'a Expression,
    env: &RowEnv<'a>,
    dialect: Dialect,
) -> Result<RawValue<'a>> {
    match op {
        BinOp::And => {
            let l = eval(lhs, env, dialect)?.as_bool();
            if l == Some(false) {
                return Ok(bool_value(false));
            }
            let r = eval(rhs, env, dialect)?.as_bool();
            Ok(RawValue::from_value(and3(l, r)))
        }
        BinOp::Or => {
            let l = eval(lhs, env, dialect)?.as_bool();
            if l == Some(true) {
                return Ok(bool_value(true));
            }
            let r = eval(rhs, env, dialect)?.as_bool();
            Ok(RawValue::from_value(or3(l, r)))
        }
        _ => eval_binop(
            op,
            eval(lhs, env, dialect)?,
            eval(rhs, env, dialect)?,
            dialect,
        ),
    }
}

fn eval_binop<'a>(
    op: BinOp,
    l: RawValue<'a>,
    r: RawValue<'a>,
    dialect: Dialect,
) -> Result<RawValue<'a>> {
    if l.is_undefined() || r.is_undefined() {
        return Ok(RawValue::Undefined);
    }
    Ok(match op {
        BinOp::Eq => bool_value(raw_values_equal(&l, &r, dialect)?),
        BinOp::Neq => bool_value(!raw_values_equal(&l, &r, dialect)?),
        BinOp::Lt | BinOp::Lte | BinOp::Gt | BinOp::Gte => match compare(&l, &r) {
            Some(o) => bool_value(cmp_pred(op, o)),
            None => RawValue::Undefined,
        },
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            match (value_num(&l), value_num(&r)) {
                (Some(a), Some(b)) => RawValue::from_value(arith(op, a, b)),
                _ => RawValue::Undefined,
            }
        }
        // And/Or are short-circuited in `eval_binary`; reached only defensively.
        BinOp::And | BinOp::Or => RawValue::Undefined,
    })
}

/// `l = r` over two defined raw values, with the shared [`values_equal`] rule.
/// Two scalars compare in place (the common case, no allocation); a scalar
/// never equals a non-scalar, nor two non-scalars of different BSON types (an
/// array and an `ObjectId`, say). Two non-scalars of one type (arrays,
/// documents, `ObjectId`s, …) are decoded and compared deeply by the owned
/// definition, so the raw and owned evaluators can't disagree on what equal
/// means.
fn raw_values_equal(l: &RawValue, r: &RawValue, dialect: Dialect) -> Result<bool> {
    match (value_scalar(l), value_scalar(r)) {
        (Some(x), Some(y)) => Ok(compare_scalar(&x, &y) == Some(Ordering::Equal)),
        (Some(_), None) | (None, Some(_)) => Ok(false),
        (None, None) if element_type(l) != element_type(r) => Ok(false),
        (None, None) => match (owned_bson(l)?, owned_bson(r)?) {
            (Some(x), Some(y)) => Ok(values_equal(&x, &y, dialect)),
            _ => Ok(false),
        },
    }
}

/// The BSON type of a defined raw value, `None` for undefined.
fn element_type(v: &RawValue) -> Option<ElementType> {
    match v {
        RawValue::Undefined => None,
        RawValue::Ref(r) => Some(r.element_type()),
        RawValue::Owned(b) => Some(b.element_type()),
        RawValue::OwnedRaw(rb) => Some(rb.element_type()),
    }
}

/// An owned-`Bson` view of a defined raw value: borrowed when it is already
/// owned, decoded otherwise. `None` for undefined.
fn owned_bson<'v>(v: &'v RawValue) -> Result<Option<Cow<'v, Bson>>> {
    Ok(match v {
        RawValue::Undefined => None,
        RawValue::Owned(b) => Some(Cow::Borrowed(b)),
        RawValue::Ref(r) => Some(Cow::Owned(to_bson(*r).map_err(decode_err)?)),
        RawValue::OwnedRaw(rb) => Some(Cow::Owned(
            to_bson(rb.as_raw_bson_ref()).map_err(decode_err)?,
        )),
    })
}

// ── Object / array construction ─────────────────────────────────

fn build_object<'a>(
    fields: &'a [(String, Expression)],
    env: &RowEnv<'a>,
    dialect: Dialect,
) -> Result<RawValue<'a>> {
    // Build the result directly in raw form: each field value is appended as
    // raw bytes, so the projected document needs no Bson round-trip on output.
    //
    // This re-validates each key per call. The hot projection path doesn't reach
    // here — `compile`/`Compiled::Object` validates keys once into [`ObjKey`] and
    // appends by reference (see [`append_field`]). Every query position
    // compiles, so this interpreter path only runs for in-place update
    // expressions (`apply::inplace`), which come from the Mongo update
    // translator.
    let mut doc = RawDocumentBuf::new();
    for (k, v) in fields {
        // Undefined fields are omitted (Cosmos behavior).
        if let Some(raw) = eval(v, env, dialect)?.into_raw()? {
            let key = CString::try_from(k.as_str()).map_err(|e| EvalError {
                message: format!("invalid object key '{k}': {e}"),
            })?;
            doc.append(key, raw);
        }
    }
    Ok(RawValue::OwnedRaw(RawBson::Document(doc)))
}

fn build_array<'a>(
    items: &'a [Expression],
    env: &RowEnv<'a>,
    dialect: Dialect,
) -> Result<RawValue<'a>> {
    let mut arr = RawArrayBuf::new();
    for it in items {
        // Undefined elements are omitted (Cosmos behavior).
        if let Some(raw) = eval(it, env, dialect)?.into_raw()? {
            arr.push(raw);
        }
    }
    Ok(RawValue::OwnedRaw(RawBson::Array(arr)))
}

// ── Shared scalar views over a RawValue ─────────────────────────

/// The comparable scalar of a `RawValue`, routed through the shared
/// definitions in [`crate::eval`] so it cannot drift from the owned evaluator.
fn value_scalar<'a>(v: &'a RawValue) -> Option<Scalar<'a>> {
    match v {
        RawValue::Ref(r) => scalar_of_raw(*r),
        RawValue::Owned(b) => scalar_of_bson(b),
        RawValue::OwnedRaw(rb) => scalar_of_raw(rb.as_raw_bson_ref()),
        RawValue::Undefined => None,
    }
}

fn scalar_of_raw(r: RawBsonRef<'_>) -> Option<Scalar<'_>> {
    Some(match r {
        RawBsonRef::Int32(i) => Scalar::Num(Num::Int(i as i64)),
        RawBsonRef::Int64(i) => Scalar::Num(Num::Int(i)),
        RawBsonRef::Double(f) => Scalar::Num(Num::Float(f)),
        RawBsonRef::Decimal128(d) => Scalar::Num(Num::Float(decimal_to_f64(&d)?)),
        RawBsonRef::String(s) => Scalar::Str(s),
        RawBsonRef::Boolean(b) => Scalar::Bool(b),
        RawBsonRef::Null => Scalar::Null,
        RawBsonRef::DateTime(dt) => Scalar::DateTime(dt.timestamp_millis()),
        _ => return None,
    })
}

/// [`crate::eval::hash_group_value`] over raw BSON: the hash of `r` equals the
/// hash of its decoded `Value::Defined`, so the same invariant holds — **if two
/// values are equal under [`crate::eval::group_values_equal`], they hash
/// equal.** The hash follows `dialect`'s comparator; both dialects use the
/// order-insensitive one for now (PR 2: ordered comparison). Errors only on
/// malformed BSON and on a value that is too deep (see [`MAX_DATA_DEPTH`]).
///
/// `state` must come from `keys`, which also builds the hashers for document
/// fields. `keys` must be random when the values are untrusted.
pub fn hash_group_raw<S: BuildHasher>(
    r: RawBsonRef<'_>,
    dialect: Dialect,
    keys: &S,
    state: &mut S::Hasher,
) -> Result<()> {
    match dialect {
        // PR 2: ordered comparison — Mongo will hash document fields in order.
        Dialect::Cosmos | Dialect::Mongo => hash_unordered_raw(r, MAX_DATA_DEPTH, keys, state),
    }
}

/// The order-insensitive hash behind [`hash_group_raw`]. The common types are
/// hashed in place without allocating: scalars and arrays directly, documents
/// by streaming their fields (see [`hash_raw_document`]). Regexes, code with
/// scope and DBPointers are decoded first. `r` may nest at most `levels`
/// levels.
fn hash_unordered_raw<S: BuildHasher>(
    r: RawBsonRef<'_>,
    levels: usize,
    keys: &S,
    state: &mut S::Hasher,
) -> Result<()> {
    match r {
        RawBsonRef::Int32(_)
        | RawBsonRef::Int64(_)
        | RawBsonRef::Double(_)
        | RawBsonRef::Decimal128(_)
        | RawBsonRef::String(_)
        | RawBsonRef::Boolean(_)
        | RawBsonRef::Null
        | RawBsonRef::DateTime(_) => match (scalar_of_raw(r), r) {
            (Some(s), _) => hash_group_scalar(&s, state),
            (None, RawBsonRef::Decimal128(d)) => hash_group_decimal_bytes(&d, state),
            // `scalar_of_raw` reads every other type in this arm.
            (None, _) => state.write_u8(group_tag::DECIMAL_BYTES),
        },
        RawBsonRef::Array(arr) => {
            let inner = enter(levels)?;
            state.write_u8(group_tag::ARRAY);
            for item in arr {
                let item = item.map_err(|e| EvalError {
                    message: format!("could not read array element: {e}"),
                })?;
                hash_unordered_raw(item, inner, keys, state)?;
            }
            state.write_u8(group_tag::ARRAY_END);
        }
        RawBsonRef::Document(raw) => hash_raw_document(raw, enter(levels)?, keys, state)?,
        RawBsonRef::ObjectId(oid) => hash_group_object_id(&oid, state),
        RawBsonRef::Binary(bin) => hash_group_binary(bin.subtype, bin.bytes, state),
        RawBsonRef::Timestamp(ts) => hash_group_timestamp(ts, state),
        RawBsonRef::JavaScriptCode(code) => hash_group_str(group_tag::JS_CODE, code, state),
        RawBsonRef::Symbol(s) => hash_group_str(group_tag::SYMBOL, s, state),
        // Rare, and equality compares them decoded: decoding sorts a regex's
        // options, a scope may repeat a key, and a raw DBPointer's fields are
        // private to `bson`.
        RawBsonRef::RegularExpression(_)
        | RawBsonRef::JavaScriptCodeWithScope(_)
        | RawBsonRef::DbPointer(_) => {
            hash_group_bson(&to_bson(r).map_err(decode_err)?, keys, state)
        }
        RawBsonRef::Undefined => state.write_u8(group_tag::BSON_UNDEFINED),
        RawBsonRef::MaxKey => state.write_u8(group_tag::MAX_KEY),
        RawBsonRef::MinKey => state.write_u8(group_tag::MIN_KEY),
    }
    Ok(())
}

/// Hash a raw document the way [`hash_group_document`] hashes its decoded
/// form, by streaming its fields: each field hashes on its own and the field
/// hashes are summed, so key order doesn't matter.
///
/// Decoding keeps only the **last** occurrence of a repeated key, and the
/// equality compares the decoded form, so a document with a repeated key is
/// decoded and hashed that way instead (only that document; nested documents
/// make the same choice for themselves).
fn hash_raw_document<S: BuildHasher>(
    raw: &RawDocument,
    inner: usize,
    keys: &S,
    state: &mut S::Hasher,
) -> Result<()> {
    let mut seen = KeySet::default();
    let mut sum = 0_u64;
    let mut len = 0_usize;
    for entry in raw {
        let (key, value) = entry.map_err(|e| EvalError {
            message: format!("could not read document: {e}"),
        })?;
        let key = key.as_str();
        if !seen.insert(key) {
            hash_group_document(&decode_document(raw)?, keys, state);
            return Ok(());
        }
        let mut field = field_hasher(key, keys);
        hash_unordered_raw(value, inner, keys, &mut field)?;
        sum = sum.wrapping_add(field.finish());
        len += 1;
    }
    finish_group_document(sum, len, state);
    Ok(())
}

/// [`crate::eval::group_values_equal`] over two raw values, under `dialect`,
/// without decoding them: the same answer as decoding both and comparing, for
/// every pair of well-formed values. Arrays and documents are walked in place;
/// a document with a repeated key, and the rare BSON types that aren't scalars
/// (`ObjectId`, binary, …), are decoded and compared by the owned rule. Both
/// dialects use the order-insensitive comparator for now (PR 2: ordered
/// comparison).
pub fn raw_group_values_equal(
    a: RawBsonRef<'_>,
    b: RawBsonRef<'_>,
    dialect: Dialect,
) -> Result<bool> {
    match dialect {
        // PR 2: ordered comparison — Mongo will compare fields pairwise in
        // stored order.
        Dialect::Cosmos | Dialect::Mongo => raw_unordered_equal(a, b, MAX_DATA_DEPTH),
    }
}

/// The order-insensitive grouping equality behind [`raw_group_values_equal`]
/// (`NaN` equals `NaN`), mirroring the owned `unordered_equal` arm by arm. It
/// compares at most `levels` levels.
fn raw_unordered_equal(a: RawBsonRef<'_>, b: RawBsonRef<'_>, levels: usize) -> Result<bool> {
    match (a, b) {
        (RawBsonRef::Array(x), RawBsonRef::Array(y)) => {
            let inner = enter(levels)?;
            let (mut xs, mut ys) = (x.into_iter(), y.into_iter());
            loop {
                match (xs.next(), ys.next()) {
                    (None, None) => return Ok(true),
                    (Some(p), Some(q)) => {
                        let (p, q) = (p.map_err(decode_err)?, q.map_err(decode_err)?);
                        if !raw_unordered_equal(p, q, inner)? {
                            return Ok(false);
                        }
                    }
                    // Different lengths.
                    _ => return Ok(false),
                }
            }
        }
        (RawBsonRef::Document(x), RawBsonRef::Document(y)) => {
            raw_documents_equal(x, y, enter(levels)?)
        }
        _ => {
            match (scalar_of_raw(a), scalar_of_raw(b)) {
                (Some(x), Some(y)) => Ok(scalars_equal(&x, &y, true)),
                // A scalar never equals a non-scalar.
                (Some(_), None) | (None, Some(_)) => Ok(false),
                // Different BSON types (array vs document, `ObjectId` vs binary)
                // decode to different `Bson` variants, which are never equal.
                (None, None) if a.element_type() != b.element_type() => Ok(false),
                // Same rare type: equal when it is the same BSON value, compared
                // decoded as the owned rule does (decoding normalizes some of them).
                (None, None) => {
                    Ok(to_bson(a).map_err(decode_err)? == to_bson(b).map_err(decode_err)?)
                }
            }
        }
    }
}

/// Two raw documents under the order-insensitive rule: the same number of
/// fields, and each field of `y` present in `x` with an equal value. A
/// document with a repeated key is compared decoded instead (decoding keeps
/// the last occurrence, which a by-name lookup wouldn't find).
fn raw_documents_equal(x: &RawDocument, y: &RawDocument, inner: usize) -> Result<bool> {
    let (Some(x_len), Some(y_len)) = (unique_field_count(x)?, unique_field_count(y)?) else {
        let x = Value::Defined(Bson::Document(decode_document(x)?));
        let y = Value::Defined(Bson::Document(decode_document(y)?));
        return Ok(group_values_equal(&x, &y, Dialect::Cosmos));
    };
    if x_len != y_len {
        return Ok(false);
    }
    for entry in y {
        let (key, y_value) = entry.map_err(decode_err)?;
        match x.get(key.as_str()).map_err(decode_err)? {
            Some(x_value) if raw_unordered_equal(x_value, y_value, inner)? => {}
            _ => return Ok(false),
        }
    }
    Ok(true)
}

/// The number of fields in `doc`, or `None` if a key repeats.
fn unique_field_count(doc: &RawDocument) -> Result<Option<usize>> {
    let mut keys = KeySet::default();
    for entry in doc {
        let (key, _) = entry.map_err(decode_err)?;
        if !keys.insert(key.as_str()) {
            return Ok(None);
        }
    }
    Ok(Some(keys.len()))
}

/// The levels left inside a document or array, or an error if none was left for
/// it: the raw walks above recurse, so they stop at [`MAX_DATA_DEPTH`].
fn enter(levels: usize) -> Result<usize> {
    levels.checked_sub(1).ok_or_else(|| decode_err(TooDeep))
}

fn decode_document(raw: &RawDocument) -> Result<bson::Document> {
    to_document(raw).map_err(|e| EvalError {
        message: format!("could not read document: {e}"),
    })
}

/// How many keys a [`KeySet`] holds inline before spilling into a hash set.
const KEYSET_INLINE: usize = 16;

/// The keys seen so far in one walk over a document, to spot a repeated key.
/// Most documents are small, so the first keys are kept inline and checked by
/// a linear scan (no allocation); a larger document spills into a hash set.
#[derive(Default)]
struct KeySet<'a> {
    inline: [&'a str; KEYSET_INLINE],
    len: usize,
    spill: Option<std::collections::HashSet<&'a str>>,
}

impl<'a> KeySet<'a> {
    /// Record `key`; `false` if it was already present.
    fn insert(&mut self, key: &'a str) -> bool {
        let inserted = if let Some(spill) = &mut self.spill {
            spill.insert(key)
        } else if self.inline[..self.len].contains(&key) {
            false
        } else if self.len < KEYSET_INLINE {
            self.inline[self.len] = key;
            true
        } else {
            let mut spill: std::collections::HashSet<&'a str> =
                self.inline.iter().copied().collect();
            spill.insert(key);
            self.spill = Some(spill);
            true
        };
        if inserted {
            self.len += 1;
        }
        inserted
    }

    /// The number of distinct keys recorded.
    fn len(&self) -> usize {
        self.len
    }
}

fn compare(a: &RawValue, b: &RawValue) -> Option<Ordering> {
    compare_scalar(&value_scalar(a)?, &value_scalar(b)?)
}

fn value_num(v: &RawValue) -> Option<Num> {
    match v {
        RawValue::Ref(r) => raw_as_number(*r),
        RawValue::Owned(b) => as_number(b),
        RawValue::OwnedRaw(rb) => raw_as_number(rb.as_raw_bson_ref()),
        RawValue::Undefined => None,
    }
}

fn raw_as_number(r: RawBsonRef<'_>) -> Option<Num> {
    match r {
        RawBsonRef::Int32(i) => Some(Num::Int(i as i64)),
        RawBsonRef::Int64(i) => Some(Num::Int(i)),
        RawBsonRef::Double(f) => Some(Num::Float(f)),
        RawBsonRef::Decimal128(d) => Some(Num::Float(decimal_to_f64(&d)?)),
        _ => None,
    }
}

fn value_as_str<'a>(v: &'a RawValue) -> Option<&'a str> {
    match v {
        RawValue::Ref(RawBsonRef::String(s)) => Some(s),
        RawValue::Owned(Bson::String(s)) => Some(s),
        _ => None,
    }
}

fn value_as_usize(v: &RawValue) -> Option<usize> {
    match value_num(v)? {
        Num::Int(i) if i >= 0 => Some(i as usize),
        Num::Float(f) if f >= 0.0 && f.fract() == 0.0 => Some(f as usize),
        _ => None,
    }
}

/// A three-valued boolean as a value: `None` is undefined.
fn three_valued<'a>(b: Option<bool>) -> RawValue<'a> {
    b.map_or(RawValue::Undefined, bool_value)
}

fn bool_value<'a>(b: bool) -> RawValue<'a> {
    RawValue::Ref(RawBsonRef::Boolean(b))
}

fn decode_err(e: impl std::fmt::Display) -> EvalError {
    EvalError {
        message: format!("could not decode raw value: {e}"),
    }
}

// ── Compiled expressions ────────────────────────────────────────
//
// [`eval`] tree-walks the AST for **every row**, and each pass redoes work that
// depends only on the expression, not the data: resolving a function name by a
// chain of case-insensitive string compares, splitting a dotted path into a
// fresh `Vec`, and looking up the `FROM` alias by name. [`compile`] does that
// resolution once; [`eval_compiled`] then runs the pre-resolved form per row.
//
// It mirrors [`eval`] exactly — the `compiled_matches_eval` test pins the two
// together over the same expression corpus as `raw_matches_owned`. Only the
// redundant per-row work is hoisted out; every leaf rule is still the shared
// definition reused by `eval`.

/// A scalar expression with all data-independent work resolved ahead of time.
/// Built once per query by [`compile`]; evaluated per row by [`eval_compiled`].
pub enum Compiled {
    /// An expression `compile` can't lower (currently only a raw `Subquery`,
    /// which the planner is expected to have extracted). Errors if evaluated.
    Unsupported(String),
    Literal(Literal),
    /// A query constant pre-converted to raw bytes, so each row borrows it as a
    /// `Ref` instead of cloning a fresh `Bson` (the per-row cost in `eval`).
    Value(RawBson),
    /// Fallback for the rare constant that doesn't convert to `RawBson`; cloned
    /// per row as in `eval`.
    ValueBson(Bson),
    /// The sole `FROM` binding, resolved without a name lookup (single-binding
    /// mode only — see [`compile`]'s `sole` argument).
    Row,
    /// `<sole-alias>.<field>` collapsed to a direct field read on [`Row`].
    RowField(String),
    Identifier(String),
    Parameter(String),
    Member {
        base: Box<Compiled>,
        field: String,
    },
    Index {
        base: Box<Compiled>,
        index: Box<Compiled>,
    },
    Unary {
        op: UnaryOp,
        expr: Box<Compiled>,
    },
    /// `dialect` is the comparator `=`/`!=` use (other operators ignore it).
    Binary {
        op: BinOp,
        lhs: Box<Compiled>,
        rhs: Box<Compiled>,
        dialect: Dialect,
    },
    Object(Vec<(ObjKey, Compiled)>),
    Array(Vec<Compiled>),
    /// `path` is pre-split into owned segments (no per-row `Vec`).
    PathGet {
        base: Box<Compiled>,
        path: Vec<String>,
    },
    /// `path` is pre-split with the `[]` markers already dropped.
    MultikeyEq {
        base: Box<Compiled>,
        path: Vec<String>,
        value: Box<Compiled>,
        dialect: Dialect,
    },
    // Function dispatch resolved once: the hot predicates become dedicated
    // variants, everything else a generic call retaining the resolved name.
    IsDefined(Box<Compiled>),
    IsNull(Box<Compiled>),
    ArrayContains {
        arr: Box<Compiled>,
        needle: Box<Compiled>,
        dialect: Dialect,
    },
    /// The Mongo implicit-equality idiom `base = value OR ARRAY_CONTAINS(base,
    /// value)`, fused so `base` is fetched **once** per row instead of twice
    /// (the interpreter walks the `Eq` and `ARRAY_CONTAINS` subtrees separately,
    /// re-fetching the field). Semantically identical to the source `Or`.
    MongoEq {
        base: Box<Compiled>,
        value: Box<Compiled>,
        dialect: Dialect,
    },
    /// `REGEXMATCH(subject, "<pattern>" [, "<modifiers>"])` with a literal
    /// pattern and modifiers: the regex is built **once** here instead of per
    /// row (compiling a regex costs far more than matching one). `regex` is
    /// `Err` when the pattern or modifiers are invalid, which makes every row
    /// `Undefined`, as the per-row path does. Non-literal patterns stay a
    /// generic [`Compiled::Call`].
    RegexMatch {
        subject: Box<Compiled>,
        regex: std::result::Result<regex::Regex, InvalidRegex>,
    },
    /// `ARRAY_ANY_*(arr, …)` with its test resolved once (see [`ElemTest`]):
    /// whether some element of the array passes. A non-array is undefined.
    ArrayAny {
        arr: Box<Compiled>,
        test: ElemTest,
    },
    /// A Mongo array-distributing idiom — the scalar test `OR` its
    /// `ARRAY_ANY_*` twin over the same operands, which `slate-query` emits for
    /// `{f: {$gt: v}}` (`f > v OR ARRAY_ANY_GT(f, v)`) and `{f: /x/}`
    /// (`REGEXMATCH(f, p) OR ARRAY_ANY_REGEXMATCH(f, p)`) — fused so
    /// `base` is read **once** per row, like [`Compiled::MongoEq`].
    /// Semantically identical to the source `Or`.
    MongoAny {
        base: Box<Compiled>,
        test: ElemTest,
    },
    /// `dialect` is passed to [`crate::functions::call`] for the functions
    /// that compare values (`ARRAY_CONTAINS_ANY`, `SETUNION`, …).
    Call {
        name: String,
        args: Vec<Compiled>,
        dialect: Dialect,
    },
    /// A resolved user-defined-function call. The `Arc<dyn Udf>` is looked up
    /// from the bag once, at compile time, and baked in — so per-row eval just
    /// invokes it, with no resolver on the hot path. `name` is the query-facing
    /// name (`udf.tax`), kept only for error messages.
    Udf {
        name: String,
        udf: Arc<dyn Udf>,
        args: Vec<Compiled>,
    },
}

/// A precompiled object-projection key. `build_object` (in `eval`) revalidates
/// the key as a `CString` on every row; here it is validated once at compile
/// time and appended by reference, so the hot projection path allocates nothing
/// for keys.
pub enum ObjKey {
    /// A valid key, ready to append by reference.
    Ready(CString),
    /// A key the `bson` `CString` rejects (an interior NUL — vanishingly rare);
    /// revalidated per row so the same error surfaces as in `eval`.
    Lazy(String),
}

/// The per-value test of an `ARRAY_ANY_*` function, applied to each element of
/// the array (and, in [`Compiled::MongoAny`], to a non-array value itself).
pub enum ElemTest {
    /// `REGEXMATCH` with a literal pattern, built once (`Err` makes every test
    /// undefined, as for [`Compiled::RegexMatch`]). Only strings can match.
    Regex(std::result::Result<regex::Regex, InvalidRegex>),
    /// `<value> <op> operand` with the shared `WHERE` comparator; `op` is one
    /// of `<`, `<=`, `>`, `>=`.
    Cmp { op: BinOp, operand: Box<Compiled> },
}

/// An [`ElemTest`] ready for one row: its operands resolved to borrowed
/// scalars, so each element is tested without allocating.
enum ReadyTest<'r> {
    Regex(&'r regex::Regex),
    Cmp(BinOp, RawValue<'r>),
    /// Undefined for every value: an invalid pattern, or an undefined
    /// comparison operand.
    Never,
}

impl ReadyTest<'_> {
    /// The three-valued result of the test on one value's scalar view (`None`
    /// for a non-scalar): undefined when the value can't be tested, exactly as
    /// the scalar function yields.
    fn test(&self, v: Option<Scalar<'_>>) -> Option<bool> {
        match (self, v) {
            (ReadyTest::Regex(re), Some(Scalar::Str(text))) => Some(re.is_match(text)),
            (ReadyTest::Cmp(op, operand), Some(v)) => {
                compare_scalar(&v, &value_scalar(operand)?).map(|o| cmp_pred(*op, o))
            }
            _ => None,
        }
    }

    /// Whether some element of `arr` passes, or `None` (undefined) when `arr`
    /// is not an array or the test is [`ReadyTest::Never`]. An element that
    /// fails to decode is an error.
    fn any(&self, arr: &RawValue) -> Result<Option<bool>> {
        let passes = |s: Option<Scalar<'_>>| self.test(s) == Some(true);
        let found = match arr {
            _ if matches!(self, ReadyTest::Never) => return Ok(None),
            RawValue::Ref(RawBsonRef::Array(a)) => any_raw(a, passes)?,
            RawValue::OwnedRaw(RawBson::Array(a)) => any_raw(a, passes)?,
            RawValue::Owned(Bson::Array(items)) => items.iter().any(|b| passes(scalar_of_bson(b))),
            _ => return Ok(None),
        };
        Ok(Some(found))
    }
}

/// Whether some element of a raw array passes `passes`, decoding each in place.
fn any_raw(arr: &bson::RawArray, passes: impl Fn(Option<Scalar<'_>>) -> bool) -> Result<bool> {
    for e in arr {
        if passes(scalar_of_raw(e.map_err(decode_err)?)) {
            return Ok(true);
        }
    }
    Ok(false)
}

impl ElemTest {
    /// Resolve the test's operands for one row.
    fn ready<'a>(&'a self, env: &RowEnv<'a>) -> Result<ReadyTest<'a>> {
        Ok(match self {
            ElemTest::Regex(Ok(re)) => ReadyTest::Regex(re),
            ElemTest::Regex(Err(_)) => ReadyTest::Never,
            ElemTest::Cmp { op, operand } => match eval_compiled(operand, env)? {
                RawValue::Undefined => ReadyTest::Never,
                operand => ReadyTest::Cmp(*op, operand),
            },
        })
    }
}

/// The per-query inputs `compile` threads while lowering.
///
/// `dialect` is the query's comparator, baked into every compiled node that
/// compares values (`=`, `!=`, the Mongo equalities, `ARRAY_CONTAINS` and the
/// other value-comparing functions).
///
/// `bindings` (`query_name -> native_name`) and `bag` (`native_name -> Arc<dyn
/// Udf>`) resolve UDFs. Resolving `udf.tax` is a two-step lookup — binding
/// then bag — split so the *unbound* and *unregistered* cases surface
/// distinctly. Both `None` resolves no UDF.
///
/// `Copy` so it rides the recursion with no ceremony. There is no default:
/// every caller names its dialect.
#[derive(Clone, Copy)]
pub struct CompileCtx<'a> {
    pub dialect: Dialect,
    pub bindings: Option<&'a HashMap<String, String>>,
    pub bag: Option<&'a UdfBag>,
}

impl CompileCtx<'_> {
    /// A context comparing under `dialect` that resolves no UDF.
    pub fn new(dialect: Dialect) -> Self {
        Self {
            dialect,
            bindings: None,
            bag: None,
        }
    }
}

/// Compile `expr` for repeated evaluation. `sole` is the single `FROM` alias
/// when the node reads bare rows ([`RowBinding::Alias`] mode); pass `None` for
/// the multi-binding environment shape so identifiers fall back to name lookup.
/// `ctx` carries the comparison dialect and the UDF lookup.
pub fn compile(expr: &Expression, sole: Option<&str>, ctx: CompileCtx<'_>) -> Compiled {
    match expr {
        Expression::Literal(l) => Compiled::Literal(l.clone()),
        // Pre-convert the constant to raw bytes once. The common scalar/array
        // constants convert; anything that doesn't falls back to a per-row clone.
        Expression::Value(b) => match RawBson::try_from(b.clone()) {
            Ok(raw) => Compiled::Value(raw),
            Err(_) => Compiled::ValueBson(b.clone()),
        },
        Expression::Identifier(n) => {
            if sole == Some(n.as_str()) {
                Compiled::Row
            } else {
                Compiled::Identifier(n.clone())
            }
        }
        Expression::Parameter(n) => Compiled::Parameter(n.clone()),
        Expression::Member { base, field } => {
            // Collapse `<sole-alias>.<field>` to a direct field read on the row,
            // dropping the identifier lookup and its intermediate value.
            match compile(base, sole, ctx) {
                Compiled::Row => Compiled::RowField(field.clone()),
                base => Compiled::Member {
                    base: Box::new(base),
                    field: field.clone(),
                },
            }
        }
        Expression::Index { base, index } => Compiled::Index {
            base: Box::new(compile(base, sole, ctx)),
            index: Box::new(compile(index, sole, ctx)),
        },
        Expression::Unary { op, expr } => Compiled::Unary {
            op: *op,
            expr: Box::new(compile(expr, sole, ctx)),
        },
        Expression::Binary { op, lhs, rhs } => {
            // Fuse the Mongo implicit-equality idiom so the field is read once.
            if *op == BinOp::Or
                && let Some((base, value)) = as_eq_or_contains(lhs, rhs)
            {
                return Compiled::MongoEq {
                    base: Box::new(compile(base, sole, ctx)),
                    value: Box::new(compile(value, sole, ctx)),
                    dialect: ctx.dialect,
                };
            }
            // Likewise the array-distributing idioms (`{f: {$gt: v}}`, `{f: /x/}`).
            if *op == BinOp::Or
                && let Some((base, test)) = as_mongo_any(lhs, rhs, sole, ctx)
            {
                return Compiled::MongoAny {
                    base: Box::new(compile(base, sole, ctx)),
                    test,
                };
            }
            Compiled::Binary {
                op: *op,
                lhs: Box::new(compile(lhs, sole, ctx)),
                rhs: Box::new(compile(rhs, sole, ctx)),
                dialect: ctx.dialect,
            }
        }
        Expression::Function { name, args } => compile_function(name, args, sole, ctx),
        Expression::Object(fields) => Compiled::Object(
            fields
                .iter()
                .map(|(k, v)| {
                    // Validate the key once; per-row append then borrows it.
                    let key = match CString::try_from(k.as_str()) {
                        Ok(c) => ObjKey::Ready(c),
                        Err(_) => ObjKey::Lazy(k.clone()),
                    };
                    (key, compile(v, sole, ctx))
                })
                .collect(),
        ),
        Expression::Array(items) => {
            Compiled::Array(items.iter().map(|e| compile(e, sole, ctx)).collect())
        }
        Expression::PathGet { base, path } => Compiled::PathGet {
            base: Box::new(compile(base, sole, ctx)),
            path: path.clone(),
        },
        Expression::MultikeyEq {
            base,
            index_path,
            value,
        } => Compiled::MultikeyEq {
            base: Box::new(compile(base, sole, ctx)),
            // `.[]` markers only mean "an array is here"; drop them once. The
            // verbatim path was for the planner.
            path: index_path
                .split('.')
                .filter(|s| *s != "[]")
                .map(str::to_string)
                .collect(),
            value: Box::new(compile(value, sole, ctx)),
            dialect: ctx.dialect,
        },
        Expression::Subquery { .. } => {
            Compiled::Unsupported("subquery must be lowered by the planner".into())
        }
        // Resolve `udf.NAME` in two steps, once, and bake the handle in so
        // per-row eval just calls it. First the per-collection binding maps the
        // query name to a native function name; then the bag maps that to the
        // code. The two misses are distinct: no binding is *unbound*, no bag
        // entry is *unregistered*. Both defer to an eval-time error, like the
        // other `Unsupported` cases.
        Expression::Udf { name, args } => match ctx.bindings.and_then(|b| b.get(name)) {
            None => Compiled::Unsupported(format!(
                "user-defined function udf.{name} is not bound on this collection"
            )),
            Some(native) => match ctx.bag.and_then(|bag| bag.get(native)) {
                Some(func) => Compiled::Udf {
                    name: name.clone(),
                    udf: func,
                    args: args.iter().map(|a| compile(a, sole, ctx)).collect(),
                },
                None => Compiled::Unsupported(format!(
                    "native function `{native}` bound to udf.{name} is not registered"
                )),
            },
        },
    }
}

/// Recognize the Mongo implicit-equality idiom `base = value OR
/// ARRAY_CONTAINS(base, value)` (what `slate-query` emits for `{field: value}`),
/// returning its shared `(base, value)` when both sides reference the same
/// operands. Used by [`compile`] to fuse the redundant double field read.
fn as_eq_or_contains<'a>(
    lhs: &'a Expression,
    rhs: &'a Expression,
) -> Option<(&'a Expression, &'a Expression)> {
    let Expression::Binary {
        op: BinOp::Eq,
        lhs: eq_base,
        rhs: eq_value,
    } = lhs
    else {
        return None;
    };
    let Expression::Function { name, args } = rhs else {
        return None;
    };
    if !name.eq_ignore_ascii_case("ARRAY_CONTAINS") || args.len() != 2 {
        return None;
    }
    // The Eq and ARRAY_CONTAINS must be over the *same* field and value, or the
    // fusion would change meaning.
    if eq_base.as_ref() == &args[0] && eq_value.as_ref() == &args[1] {
        Some((eq_base, eq_value))
    } else {
        None
    }
}

/// Resolve a function call to its compiled form, mirroring the dispatch in
/// [`eval_function`] but doing the name match once.
fn compile_function(
    name: &str,
    args: &[Expression],
    sole: Option<&str>,
    ctx: CompileCtx<'_>,
) -> Compiled {
    let c = |e| Box::new(compile(e, sole, ctx));
    if args.len() == 1 {
        if name.eq_ignore_ascii_case("IS_DEFINED") {
            return Compiled::IsDefined(c(&args[0]));
        }
        if name.eq_ignore_ascii_case("IS_NULL") {
            return Compiled::IsNull(c(&args[0]));
        }
    }
    if args.len() == 2 && name.eq_ignore_ascii_case("ARRAY_CONTAINS") {
        return Compiled::ArrayContains {
            arr: c(&args[0]),
            needle: c(&args[1]),
            dialect: ctx.dialect,
        };
    }
    if name.eq_ignore_ascii_case("REGEXMATCH")
        && let Some(compiled) = compile_regexmatch(args, sole, ctx)
    {
        return compiled;
    }
    if let Some(compiled) = compile_array_any(name, args, sole, ctx) {
        return compiled;
    }
    Compiled::Call {
        name: name.to_string(),
        args: args.iter().map(|a| compile(a, sole, ctx)).collect(),
        dialect: ctx.dialect,
    }
}

/// Lower `REGEXMATCH` to [`Compiled::RegexMatch`] when its pattern (and
/// modifiers, if given) are string literals, building the regex once. `None`
/// for any other shape — a wrong arity, or a pattern/modifiers argument that
/// is not a string literal — which then takes the generic call path, so arity
/// errors and non-string arguments behave exactly as before.
fn compile_regexmatch(
    args: &[Expression],
    sole: Option<&str>,
    ctx: CompileCtx<'_>,
) -> Option<Compiled> {
    let (subject, regex) = literal_regex(args)?;
    Some(Compiled::RegexMatch {
        subject: Box::new(compile(subject, sole, ctx)),
        regex,
    })
}

/// The subject and the once-built regex of a `REGEXMATCH`-shaped argument list
/// (`subject, pattern [, modifiers]`) whose pattern and modifiers are string
/// literals; `None` for any other shape.
fn literal_regex(
    args: &[Expression],
) -> Option<(&Expression, std::result::Result<regex::Regex, InvalidRegex>)> {
    let (subject, pattern, modifiers) = match args {
        [subject, pattern] => (subject, string_literal(pattern)?, None),
        [subject, pattern, mods] => (
            subject,
            string_literal(pattern)?,
            Some(string_literal(mods)?),
        ),
        _ => return None,
    };
    Some((
        subject,
        crate::functions::regexmatch::compile_pattern(pattern, modifiers),
    ))
}

/// Lower an `ARRAY_ANY_*` call with literal test operands to
/// [`Compiled::ArrayAny`]; `None` for any other call (which then takes the
/// generic path).
fn compile_array_any(
    name: &str,
    args: &[Expression],
    sole: Option<&str>,
    ctx: CompileCtx<'_>,
) -> Option<Compiled> {
    let (arr, test) = elem_test(name, args, sole, ctx)?;
    Some(Compiled::ArrayAny {
        arr: Box::new(compile(arr, sole, ctx)),
        test,
    })
}

/// The array argument and the compiled [`ElemTest`] of an `ARRAY_ANY_*` call,
/// or `None` if `name`/`args` is not one with literal test operands.
fn elem_test<'e>(
    name: &str,
    args: &'e [Expression],
    sole: Option<&str>,
    ctx: CompileCtx<'_>,
) -> Option<(&'e Expression, ElemTest)> {
    if let Some(op) = crate::functions::array_any::op_of(name) {
        let [arr, operand] = args else {
            return None;
        };
        let operand = Box::new(compile(operand, sole, ctx));
        return Some((arr, ElemTest::Cmp { op, operand }));
    }
    if name.eq_ignore_ascii_case(crate::functions::array_any::REGEXMATCH) {
        let (arr, regex) = literal_regex(args)?;
        return Some((arr, ElemTest::Regex(regex)));
    }
    None
}

/// Recognise a Mongo array-distributing idiom — `lhs OR rhs` where `rhs` is an
/// `ARRAY_ANY_*` call and `lhs` is the same test as a scalar over the same
/// operands — returning the shared base and the test, for
/// [`Compiled::MongoAny`].
fn as_mongo_any<'e>(
    lhs: &'e Expression,
    rhs: &'e Expression,
    sole: Option<&str>,
    ctx: CompileCtx<'_>,
) -> Option<(&'e Expression, ElemTest)> {
    if !crate::functions::array_any::is_idiom(lhs, rhs) {
        return None;
    }
    let Expression::Function { name, args } = rhs else {
        return None;
    };
    elem_test(name, args, sole, ctx)
}

/// The text of a string constant, whether written in SQL (`Literal::Str`) or
/// built by a front-end such as the Mongo translator (`Bson::String`).
fn string_literal(expr: &Expression) -> Option<&str> {
    match expr {
        Expression::Literal(Literal::Str(s)) | Expression::Value(Bson::String(s)) => Some(s),
        _ => None,
    }
}

/// Evaluate a [`Compiled`] expression in `env`. Semantically identical to
/// [`eval`] over the source [`Expression`].
pub fn eval_compiled<'a>(c: &'a Compiled, env: &RowEnv<'a>) -> Result<RawValue<'a>> {
    match c {
        Compiled::Unsupported(msg) => Err(EvalError {
            message: msg.clone(),
        }),
        Compiled::Literal(l) => Ok(literal_value(l)),
        // Borrow the pre-converted constant — no per-row allocation.
        Compiled::Value(raw) => Ok(RawValue::Ref(raw.as_raw_bson_ref())),
        Compiled::ValueBson(b) => Ok(RawValue::Owned(b.clone())),
        Compiled::Row => Ok(env.sole_row()),
        Compiled::RowField(field) => member_access(env.sole_row(), field),
        Compiled::Identifier(n) => Ok(env.lookup(n)),
        Compiled::Parameter(n) => env.param(n),

        Compiled::Member { base, field } => member_access(eval_compiled(base, env)?, field),
        Compiled::Index { base, index } => {
            let b = eval_compiled(base, env)?;
            let i = eval_compiled(index, env)?;
            index_access(b, i)
        }

        Compiled::Unary { op, expr } => Ok(eval_unary(*op, eval_compiled(expr, env)?)),
        Compiled::Binary {
            op,
            lhs,
            rhs,
            dialect,
        } => eval_compiled_binary(*op, lhs, rhs, env, *dialect),

        Compiled::Object(fields) => {
            let mut doc = RawDocumentBuf::new();
            for (k, v) in fields {
                // Append the field value borrowing where possible: a `Ref` (a
                // selected document field — the common projection case) and an
                // `OwnedRaw` go straight in, skipping the owned `RawBson` that
                // `into_raw` would allocate per string/document/array value.
                match eval_compiled(v, env)? {
                    RawValue::Undefined => {} // omit (Cosmos behavior)
                    RawValue::Ref(r) => append_field(&mut doc, k, r)?,
                    RawValue::OwnedRaw(rb) => append_field(&mut doc, k, rb.as_raw_bson_ref())?,
                    RawValue::Owned(b) => {
                        let raw = RawBson::try_from(b).map_err(|e| EvalError {
                            message: format!("could not encode projected value: {e}"),
                        })?;
                        append_field(&mut doc, k, raw)?;
                    }
                }
            }
            Ok(RawValue::OwnedRaw(RawBson::Document(doc)))
        }
        Compiled::Array(items) => {
            let mut arr = RawArrayBuf::new();
            for it in items {
                if let Some(raw) = eval_compiled(it, env)?.into_raw()? {
                    arr.push(raw);
                }
            }
            Ok(RawValue::OwnedRaw(RawBson::Array(arr)))
        }

        Compiled::PathGet { base, path } => get_path(eval_compiled(base, env)?, path),
        Compiled::MultikeyEq {
            base,
            path,
            value,
            dialect,
        } => {
            let resolved = get_path(eval_compiled(base, env)?, path)?;
            let needle = eval_compiled(value, env)?;
            array_contains_value(resolved, needle, *dialect)
        }

        Compiled::IsDefined(e) => Ok(bool_value(!eval_compiled(e, env)?.is_undefined())),
        Compiled::IsNull(e) => Ok(bool_value(is_null(&eval_compiled(e, env)?))),
        Compiled::ArrayContains {
            arr,
            needle,
            dialect,
        } => {
            let a = eval_compiled(arr, env)?;
            let n = eval_compiled(needle, env)?;
            array_contains_value(a, n, *dialect)
        }
        Compiled::MongoEq {
            base,
            value,
            dialect,
        } => {
            // `base = needle OR ARRAY_CONTAINS(base, needle)`, reusing the single
            // `base` read for both arms. Mirrors `eval_binary`'s `Or`
            // short-circuit exactly (deterministic eval → identical result).
            let b = eval_compiled(base, env)?;
            let needle = eval_compiled(value, env)?;
            // `base = needle` as a 3-valued bool, matching `eval_binop(Eq)`:
            // undefined if either side is undefined, else value equality.
            let eq = if b.is_undefined() || needle.is_undefined() {
                None
            } else {
                Some(raw_values_equal(&b, &needle, *dialect)?)
            };
            if eq == Some(true) {
                return Ok(bool_value(true));
            }
            // The `ARRAY_CONTAINS` arm, exactly as the interpreter dispatches it:
            // `array_contains_value` deep-compares a document/array needle, where
            // the scalar-only `array_contains` would never match one.
            let contains = array_contains_value(b, needle, *dialect)?.as_bool();
            Ok(RawValue::from_value(or3(eq, contains)))
        }
        Compiled::RegexMatch { subject, regex } => {
            let subject = eval_compiled(subject, env)?;
            let text = match &subject {
                RawValue::Ref(RawBsonRef::String(s)) => Some(*s),
                RawValue::Owned(Bson::String(s)) => Some(s.as_str()),
                RawValue::OwnedRaw(RawBson::String(s)) => Some(s.as_str()),
                _ => None,
            };
            match (text, regex) {
                (Some(text), Ok(re)) => Ok(bool_value(re.is_match(text))),
                (Some(_), Err(_)) => Ok(RawValue::Undefined),
                // Not a string: undefined. Still materialize it as the generic
                // call path does, so a value that fails to decode errors the
                // same way rather than being silently skipped.
                (None, _) => {
                    subject.into_value()?;
                    Ok(RawValue::Undefined)
                }
            }
        }
        Compiled::ArrayAny { arr, test } => {
            let arr = eval_compiled(arr, env)?;
            Ok(three_valued(test.ready(env)?.any(&arr)?))
        }
        Compiled::MongoAny { base, test } => {
            // `scalar(base) OR ARRAY_ANY(base)`, reading `base` once. The
            // scalar test is undefined on an array and `ARRAY_ANY` is undefined
            // on a non-array, so exactly one side can be defined: `OR` then
            // yields `true` when that side is `true`, otherwise undefined —
            // the `or3` the interpreter computes from the two calls.
            let b = eval_compiled(base, env)?;
            let test = test.ready(env)?;
            let side = match test.any(&b)? {
                Some(any) => Some(any),
                None => test.test(value_scalar(&b)),
            };
            Ok(RawValue::from_value(or3(side, None)))
        }
        Compiled::Call {
            name,
            args,
            dialect,
        } => {
            if args.is_empty() && crate::functions::is_current_time(name) {
                return current_time(name, env);
            }
            if args.is_empty() && crate::functions::is_rand(name) {
                return Ok(rand_value(env));
            }
            let mut vals = Vec::with_capacity(args.len());
            for a in args {
                vals.push(eval_compiled(a, env)?.into_value()?);
            }
            crate::functions::call(name, vals, *dialect).map(RawValue::from_value)
        }
        Compiled::Udf { name, udf, args } => {
            // UDFs receive owned `Value` arguments, exactly like built-in scalar
            // functions (which already materialize their args), so this adds no
            // cost over a built-in call.
            let mut vals = Vec::with_capacity(args.len());
            for a in args {
                vals.push(eval_compiled(a, env)?.into_value()?);
            }
            // The body is user code: a panic must fail the query, not unwind
            // across the call boundary. `AssertUnwindSafe` is sound here — on a
            // panic the captured args/handle are simply dropped and we return an
            // error.
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| udf.call(&vals))) {
                Ok(Ok(value)) => {
                    // User code can return anything; the rest of the query
                    // encodes, compares and hashes it recursively.
                    if let Value::Defined(result) = &value {
                        check_bson_depth(result).map_err(|e| EvalError {
                            message: format!(
                                "user-defined function udf.{name} returned a value {e}"
                            ),
                        })?;
                    }
                    Ok(RawValue::from_value(value))
                }
                Ok(Err(e)) => Err(EvalError {
                    message: e.to_string(),
                }),
                Err(_) => Err(EvalError {
                    message: format!("user-defined function udf.{name} panicked"),
                }),
            }
        }
    }
}

/// Append one projection field, using the key pre-validated at compile time
/// (borrowed by reference — no per-row key allocation; see [`ObjKey`]).
fn append_field(doc: &mut RawDocumentBuf, key: &ObjKey, value: impl BindRawBsonRef) -> Result<()> {
    match key {
        ObjKey::Ready(c) => doc.append(c, value),
        ObjKey::Lazy(s) => {
            let c = CString::try_from(s.as_str()).map_err(|e| EvalError {
                message: format!("invalid object key '{s}': {e}"),
            })?;
            doc.append(c, value);
        }
    }
    Ok(())
}

/// `And`/`Or` short-circuit, mirroring [`eval_binary`] over compiled operands.
fn eval_compiled_binary<'a>(
    op: BinOp,
    lhs: &'a Compiled,
    rhs: &'a Compiled,
    env: &RowEnv<'a>,
    dialect: Dialect,
) -> Result<RawValue<'a>> {
    match op {
        BinOp::And => {
            let l = eval_compiled(lhs, env)?.as_bool();
            if l == Some(false) {
                return Ok(bool_value(false));
            }
            let r = eval_compiled(rhs, env)?.as_bool();
            Ok(RawValue::from_value(and3(l, r)))
        }
        BinOp::Or => {
            let l = eval_compiled(lhs, env)?.as_bool();
            if l == Some(true) {
                return Ok(bool_value(true));
            }
            let r = eval_compiled(rhs, env)?.as_bool();
            Ok(RawValue::from_value(or3(l, r)))
        }
        _ => eval_binop(
            op,
            eval_compiled(lhs, env)?,
            eval_compiled(rhs, env)?,
            dialect,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eval::tests::group_hash_keys;
    use crate::eval::{Env, eval as owned_eval};
    use bson::{Document, RawDocumentBuf, bson};
    use slate_ast::SelectClause;

    // ── hash_group_raw: the raw twin of hash_group_value (#117) ──

    fn owned_group_hash(v: &Bson) -> u64 {
        crate::eval::tests::group_hash(&Value::Defined(v.clone()))
    }

    fn raw_group_hash(r: RawBsonRef<'_>) -> u64 {
        raw_group_hash_with(r, slate_ast::Dialect::Cosmos, group_hash_keys())
    }

    fn raw_group_hash_with<S: BuildHasher>(r: RawBsonRef<'_>, dialect: Dialect, keys: &S) -> u64 {
        let mut h = keys.build_hasher();
        hash_group_raw(r, dialect, keys, &mut h).unwrap();
        h.finish()
    }

    /// The raw hash also takes document fields' hashers from its keys, as many
    /// as the owned hash does.
    #[test]
    fn raw_group_hash_keys_every_document_field() {
        use crate::eval::tests::{CountingKeys, nested_fields_sample};
        let (v, fields) = nested_fields_sample();
        let keys = CountingKeys::default();
        raw_group_hash_with(field(&raw_of(&v)), Dialect::Cosmos, &keys);
        // One more for the value itself.
        assert_eq!(keys.built.get(), fields + 1);
    }

    /// Repeated keys and unsorted regex options, which decoding normalizes, hash
    /// like the decoded value inside the rare types too.
    #[test]
    fn raw_group_hash_of_rare_types_matches_decoded() {
        let scope = raw_doc(vec![("a", RawBson::Int32(1)), ("a", RawBson::Int32(2))]);
        let code = RawBson::JavaScriptCodeWithScope(bson::raw::RawJavaScriptCodeWithScope {
            code: "f".into(),
            scope,
        });
        let regex = RawBson::RegularExpression(bson::Regex {
            pattern: CString::try_from("a").unwrap(),
            options: CString::try_from("xmi").unwrap(),
        });
        for raw in [code, regex] {
            let decoded = Bson::try_from(raw.as_raw_bson_ref()).unwrap();
            assert_eq!(
                raw_group_hash(raw.as_raw_bson_ref()),
                owned_group_hash(&decoded),
                "{decoded:?}"
            );
        }
    }

    /// A raw value hashes exactly like its decoded form, for every sample, so
    /// the owned invariant (equal under `group_values_equal` ⇒ equal hash)
    /// carries over to raw values.
    #[test]
    fn raw_group_hash_matches_owned() {
        for v in crate::eval::tests::group_hash_samples() {
            let doc = RawDocumentBuf::try_from(&bson::doc! { "v": v.clone() }).unwrap();
            let raw = doc.get("v").unwrap().unwrap();
            assert_eq!(raw_group_hash(raw), owned_group_hash(&v), "{v:?}");
        }
    }

    /// A raw document with a duplicate key decodes to one field (the last value
    /// wins), and hashes like that decoded document.
    #[test]
    fn raw_group_hash_of_duplicate_keys_matches_decoded() {
        let mut dup = RawDocumentBuf::new();
        dup.append(CString::try_from("a").unwrap(), 1_i32);
        dup.append(CString::try_from("a").unwrap(), 2_i32);
        let decoded = Bson::Document(Document::try_from(dup.as_ref()).unwrap());
        assert_eq!(decoded, Bson::Document(bson::doc! { "a": 2 }));
        let raw = RawBson::Document(dup);
        assert_eq!(
            raw_group_hash(raw.as_raw_bson_ref()),
            owned_group_hash(&decoded)
        );
    }

    // ── raw_group_values_equal and the streaming hash, against decoding ──

    /// `v` as a raw value, stored in a one-field document.
    fn raw_of(v: &Bson) -> RawDocumentBuf {
        RawDocumentBuf::try_from(&bson::doc! { "v": v.clone() }).unwrap()
    }

    fn field(doc: &RawDocumentBuf) -> RawBsonRef<'_> {
        doc.get("v").unwrap().unwrap()
    }

    /// A raw document with exactly these fields, repeats included.
    fn raw_doc(fields: Vec<(&str, RawBson)>) -> RawDocumentBuf {
        let mut doc = RawDocumentBuf::new();
        for (k, v) in fields {
            doc.append(CString::try_from(k).unwrap(), v);
        }
        doc
    }

    fn decoded(doc: &RawDocumentBuf) -> Bson {
        Bson::Document(Document::try_from(doc.as_ref()).unwrap())
    }

    /// Check the raw equality and hash of `a` and `b` against the decoded rule:
    /// equality agrees with `group_values_equal`, and equal values hash alike.
    fn assert_raw_agrees(a: &RawDocumentBuf, b: &RawDocumentBuf, want: bool) {
        let (ra, rb) = (RawBsonRef::Document(a), RawBsonRef::Document(b));
        let (oa, ob) = (decoded(a), decoded(b));
        for dialect in [Dialect::Cosmos, Dialect::Mongo] {
            let owned = crate::eval::group_values_equal(
                &Value::Defined(oa.clone()),
                &Value::Defined(ob.clone()),
                dialect,
            );
            assert_eq!(owned, want, "decoded {oa:?} vs {ob:?}");
            assert_eq!(
                raw_group_values_equal(ra, rb, dialect).unwrap(),
                want,
                "raw {oa:?} vs {ob:?} ({dialect:?})"
            );
        }
        assert_eq!(raw_group_hash(ra), owned_group_hash(&oa), "{oa:?}");
        assert_eq!(raw_group_hash(rb), owned_group_hash(&ob), "{ob:?}");
        if want {
            assert_eq!(raw_group_hash(ra), raw_group_hash(rb), "{oa:?} vs {ob:?}");
        }
    }

    /// Over every pair of samples, in both dialects, the raw equality gives the
    /// answer decoding both values and comparing them gives.
    #[test]
    fn raw_group_equality_matches_owned_over_all_sample_pairs() {
        let samples = crate::eval::tests::group_hash_samples();
        let raws: Vec<_> = samples.iter().map(raw_of).collect();
        for (a, ra) in samples.iter().zip(&raws) {
            for (b, rb) in samples.iter().zip(&raws) {
                for dialect in [Dialect::Cosmos, Dialect::Mongo] {
                    let owned = crate::eval::group_values_equal(
                        &Value::Defined(a.clone()),
                        &Value::Defined(b.clone()),
                        dialect,
                    );
                    let raw = raw_group_values_equal(field(ra), field(rb), dialect).unwrap();
                    assert_eq!(raw, owned, "{a:?} vs {b:?} ({dialect:?})");
                }
            }
        }
    }

    /// Until PR 2, the Mongo comparator answers exactly as the Cosmos one: a
    /// reordered document is still equal under Mongo.
    #[test]
    fn mongo_comparator_matches_cosmos_for_now() {
        let a = raw_of(&bson!({ "a": 1, "b": 2 }));
        let b = raw_of(&bson!({ "b": 2, "a": 1 }));
        assert!(raw_group_values_equal(field(&a), field(&b), Dialect::Mongo).unwrap());
        let hash = |dialect| raw_group_hash_with(field(&a), dialect, group_hash_keys());
        assert_eq!(hash(Dialect::Cosmos), hash(Dialect::Mongo));
    }

    /// Nested documents, documents inside arrays and mixed numeric widths, in
    /// either key order, compare and hash as their decoded forms do.
    #[test]
    fn raw_paths_walk_nested_documents_and_arrays() {
        let cases = [
            (
                bson!({ "a": { "b": { "c": 1, "d": [1, 2] } }, "e": 1 }),
                bson!({ "e": 1.0, "a": { "b": { "d": [1_i64, 2.0], "c": 1_i64 } } }),
                true,
            ),
            (
                bson!({ "xs": [{ "a": 1, "b": 2 }, { "c": 3 }] }),
                bson!({ "xs": [{ "b": 2.0, "a": 1_i64 }, { "c": 3 }] }),
                true,
            ),
            // Arrays stay ordered, even of documents.
            (
                bson!({ "xs": [{ "a": 1 }, { "c": 3 }] }),
                bson!({ "xs": [{ "c": 3 }, { "a": 1 }] }),
                false,
            ),
            (
                bson!({ "a": { "b": 1 } }),
                bson!({ "a": { "b": 1, "c": 2 } }),
                false,
            ),
            (
                bson!({ "a": { "b": 1 } }),
                bson!({ "a": { "c": 1 } }),
                false,
            ),
            (bson!({ "a": [1] }), bson!({ "a": { "0": 1 } }), false),
        ];
        for (a, b, want) in cases {
            let (Bson::Document(a), Bson::Document(b)) = (a, b) else {
                unreachable!()
            };
            let a = RawDocumentBuf::try_from(&a).unwrap();
            let b = RawDocumentBuf::try_from(&b).unwrap();
            assert_raw_agrees(&a, &b, want);
        }
    }

    /// Documents wider than the inline key set (so it spills to a hash set)
    /// compare and hash correctly in either key order.
    #[test]
    fn raw_paths_handle_documents_wider_than_the_inline_key_set() {
        let keys: Vec<String> = (0..KEYSET_INLINE + 4).map(|i| format!("k{i}")).collect();
        let forward = raw_doc(
            keys.iter()
                .enumerate()
                .map(|(i, k)| (k.as_str(), RawBson::Int32(i as i32)))
                .collect(),
        );
        let reversed = raw_doc(
            keys.iter()
                .enumerate()
                .rev()
                .map(|(i, k)| (k.as_str(), RawBson::Double(i as f64)))
                .collect(),
        );
        assert_raw_agrees(&forward, &reversed, true);

        let changed = raw_doc(
            keys.iter()
                .enumerate()
                .map(|(i, k)| {
                    (
                        k.as_str(),
                        RawBson::Int32(if i == 0 { 99 } else { i as i32 }),
                    )
                })
                .collect(),
        );
        assert_raw_agrees(&forward, &changed, false);

        // A key repeated after the spill: decoding keeps the last value.
        let mut fields: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| (k.as_str(), RawBson::Int32(i as i32)))
            .collect();
        fields.push(("k0", RawBson::Int32(99)));
        let dup = raw_doc(fields);
        assert_raw_agrees(&dup, &changed, true);
        assert_raw_agrees(&dup, &forward, false);
    }

    /// A repeated key, at the top level, nested or inside an array element,
    /// falls back to decoding, where the last occurrence wins.
    #[test]
    fn raw_paths_decode_documents_with_repeated_keys() {
        let i = RawBson::Int32;
        // {a:1, b:2, a:3} decodes to {a:3, b:2}.
        let dup = raw_doc(vec![("a", i(1)), ("b", i(2)), ("a", i(3))]);
        let last = raw_doc(vec![("a", i(3)), ("b", i(2))]);
        let first = raw_doc(vec![("a", i(1)), ("b", i(2))]);
        assert_raw_agrees(&dup, &last, true);
        assert_raw_agrees(&dup, &first, false);
        assert_raw_agrees(&dup, &dup, true);

        // Nested one level down.
        let nest = |d: &RawDocumentBuf| raw_doc(vec![("x", RawBson::Document(d.clone()))]);
        assert_raw_agrees(&nest(&dup), &nest(&last), true);
        assert_raw_agrees(&nest(&dup), &nest(&first), false);

        // Inside an array element.
        let in_array = |d: &RawDocumentBuf| {
            let mut arr = RawArrayBuf::new();
            arr.push(i(0));
            arr.push(RawBson::Document(d.clone()));
            raw_doc(vec![("xs", RawBson::Array(arr))])
        };
        assert_raw_agrees(&in_array(&dup), &in_array(&last), true);
        assert_raw_agrees(&in_array(&dup), &in_array(&first), false);
    }

    #[test]
    fn key_set_spots_repeats_inline_and_after_spilling() {
        let keys: Vec<String> = (0..KEYSET_INLINE * 2).map(|i| format!("k{i}")).collect();
        let mut set = KeySet::default();
        for (n, k) in keys.iter().enumerate() {
            assert!(set.insert(k), "{k} is new");
            assert_eq!(set.len(), n + 1);
            // Every key seen so far, inline or spilled, is a repeat.
            assert!(!set.insert(&keys[0]));
            assert!(!set.insert(k));
            assert_eq!(set.len(), n + 1);
        }
    }

    /// `compile` stores its dialect on every comparing node.
    #[test]
    fn compile_bakes_the_dialect_into_comparing_nodes() {
        for dialect in [Dialect::Cosmos, Dialect::Mongo] {
            let eq = compile(&parse_expr("c.a = 1"), Some("c"), CompileCtx::new(dialect));
            assert!(
                matches!(eq, Compiled::Binary { dialect: d, .. } if d == dialect),
                "`=` lost the {dialect:?} dialect"
            );
            let contains = compile(
                &parse_expr("ARRAY_CONTAINS(c.a, 1)"),
                Some("c"),
                CompileCtx::new(dialect),
            );
            assert!(
                matches!(contains, Compiled::ArrayContains { dialect: d, .. } if d == dialect),
                "ARRAY_CONTAINS lost the {dialect:?} dialect"
            );
        }
    }

    fn parse_expr(src: &str) -> Expression {
        let q = slate_sql::parse(&format!("SELECT VALUE {src} FROM c")).unwrap();
        let SelectClause::Value(e) = q.select else {
            panic!("expected SELECT VALUE")
        };
        e
    }

    /// Evaluate `src` against `doc` (bound to `c`) with BOTH the owned and raw
    /// evaluators and assert they produce the same owned value. This is the
    /// anti-drift guard between [`crate::eval`] and [`crate::raweval`].
    fn assert_agree(src: &str, doc: &bson::Bson) {
        let expr = parse_expr(src);

        let params = Document::new();
        let binds = [("c", doc)];
        let owned = owned_eval(
            &expr,
            &Env::new(&binds, &params, slate_ast::Dialect::Cosmos),
        )
        .unwrap();

        let raw_doc = RawDocumentBuf::try_from(doc.as_document().unwrap()).unwrap();
        let cref = RawBsonRef::Document(&raw_doc);
        let rbinds = [("c", cref)];
        let raw = eval(
            &expr,
            &RowEnv::new(&rbinds, None),
            slate_ast::Dialect::Cosmos,
        )
        .unwrap()
        .into_value()
        .unwrap();

        assert_eq!(owned, raw, "raw/owned disagree on `{src}`");

        // The compiled form must match the interpreter exactly, in both the
        // single-binding fast path (`sole = Some("c")`, exercising `Row`/
        // `RowField`) and the generic name-lookup path (`sole = None`).
        for sole in [Some("c"), None] {
            let prog = compile(&expr, sole, CompileCtx::new(slate_ast::Dialect::Cosmos));
            let compiled = eval_compiled(&prog, &RowEnv::new(&rbinds, None))
                .unwrap()
                .into_value()
                .unwrap();
            assert_eq!(
                owned, compiled,
                "compiled/owned disagree on `{src}` (sole={sole:?})"
            );
        }
    }

    #[test]
    fn raw_matches_owned() {
        let doc = bson!({
            "name": "ada",
            "age": 30_i32,
            "score": 4.5,
            "flag": true,
            "address": { "city": "Austin", "zip": "78701" },
            "tags": ["x", "y", "z"],
            "m": { "k": 9_i32 },
            "objs": [{ "x": 1_i32 }, { "x": 2_i32 }],
            "arrs": [[1_i32, 2_i32], [3_i32]],
            "oid": bson::oid::ObjectId::from_bytes([1; 12]),
            "oid2": bson::oid::ObjectId::from_bytes([2; 12]),
        });

        for src in [
            // identity + path
            "c",
            "c.name",
            "c.age",
            "c.address",
            "c.address.city",
            "c.nope",
            "c.address.nope",
            // index
            "c.tags[0]",
            "c.tags[2]",
            "c.tags[9]",
            r#"c.m["k"]"#,
            // arithmetic
            "c.age + 1",
            "c.age * 2",
            "c.age - 100",
            "c.score / 2",
            "7 / 2",
            "1 / 0",
            "10 % 3",
            "-c.age",
            // comparison (with coercion + incomparable)
            "c.age > 21",
            "c.age >= 30",
            "c.age < 10",
            "c.age = 30",
            "c.age != 30",
            "c.name = \"ada\"",
            "c.name > 5",
            "c.score > c.age",
            // logic + short-circuit
            "c.flag AND c.age > 1",
            "c.flag OR c.missing > 5",
            "c.missing AND c.age > 1",
            "NOT c.flag",
            // construction
            r#"{ "n": c.name, "doubled": c.age * 2, "x": c.nope }"#,
            "[c.age, c.name, c.nope]",
            // functions
            "UPPER(c.name)",
            "LENGTH(c.name)",
            "CONCAT(c.name, c.address.city)",
            "ARRAY_CONTAINS(c.tags, \"y\")",
            "ARRAY_CONTAINS(c.tags, \"q\")",
            "IS_DEFINED(c.nope)",
            // Mongo implicit-equality idiom (fused to `MongoEq` when compiled):
            // array membership, scalar match, no-match (undefined), and a
            // non-idiom OR with mismatched operands that must NOT fuse.
            "c.tags = \"y\" OR ARRAY_CONTAINS(c.tags, \"y\")",
            "c.tags = \"q\" OR ARRAY_CONTAINS(c.tags, \"q\")",
            "c.name = \"ada\" OR ARRAY_CONTAINS(c.name, \"ada\")",
            "c.name = \"zzz\" OR ARRAY_CONTAINS(c.name, \"zzz\")",
            "c.age = 30 OR ARRAY_CONTAINS(c.tags, \"y\")",
            // …with a document or array needle, which `ARRAY_CONTAINS` compares
            // deeply: array of documents, array of arrays, and a document base.
            r#"c.objs = { "x": 1 } OR ARRAY_CONTAINS(c.objs, { "x": 1 })"#,
            r#"c.objs = { "x": 9 } OR ARRAY_CONTAINS(c.objs, { "x": 9 })"#,
            "c.arrs = [3] OR ARRAY_CONTAINS(c.arrs, [3])",
            "c.arrs = [9] OR ARRAY_CONTAINS(c.arrs, [9])",
            r#"c.m = { "k": 9 } OR ARRAY_CONTAINS(c.m, { "k": 9 })"#,
            r#"ARRAY_CONTAINS(c.objs, { "x": 2 })"#,
            // `=` / `!=` on arrays, documents and ObjectIds compare by value
            // (#70): deeply, numbers coercing, document keys in any order.
            "c.arrs = [[1, 2], [3]]",
            "c.arrs = [[1.0, 2], [3]]",
            "c.arrs = [[2, 1], [3]]",
            "c.arrs != [[1, 2]]",
            "c.tags = c.tags",
            "c.objs = c.arrs",
            r#"c.m = { "k": 9.0 }"#,
            r#"c.address = { "zip": "78701", "city": "Austin" }"#,
            r#"c.address != { "city": "Austin" }"#,
            "c.address = c.address",
            "c.age = [30]",
            "c.m != 9",
            "c.oid = c.oid",
            "c.oid = c.oid2",
            "c.oid != c.oid2",
            "c.oid = c.name",
            "c.tags = c.oid",
            "c.address != c.tags",
            // Ordering comparisons on them stay undefined.
            "c.arrs < [[9]]",
            "c.oid < c.oid2",
        ] {
            assert_agree(src, &doc);
        }
        // `NaN` inside an array still equals nothing under `=`. (Its own
        // document: a `NaN` in the one above would make `c` unequal to itself.)
        let nans = bson!({ "nans": [f64::NAN] });
        assert_agree("c.nans = c.nans", &nans);
        assert_agree("c.nans != c.nans", &nans);
    }

    /// Integer `%` and unary minus at `i64::MIN` (#86): the raw interpreter and
    /// the compiled form agree with the owned evaluator, and none of them
    /// panic (`i64::MIN % -1` is 0, `-i64::MIN` is undefined).
    #[test]
    fn integer_overflow_edges_match_owned() {
        let doc = bson!({ "min": i64::MIN, "max": i64::MAX });
        for src in [
            "c.min % -1",
            "(-9223372036854775807 - 1) % -1",
            "c.min % 1",
            "7 % -1",
            "7 % 0",
            "-c.min",
            "-(-9223372036854775807 - 1)",
            "-c.max",
        ] {
            assert_agree(src, &doc);
        }
    }

    /// `REGEXMATCH` with a literal pattern lowers to `Compiled::RegexMatch`
    /// (regex built once per query); `assert_agree` pins its results to the
    /// owned evaluator and the interpreter, which still compile per call. Covers
    /// matches, modifiers, invalid patterns and modifiers (undefined), a
    /// non-string subject, and the non-literal patterns that keep the generic
    /// call path.
    #[test]
    fn regexmatch_compiled_matches_eval() {
        let doc = bson!({
            "name": "Admin@example.com",
            "pat": "^Admin",
            "badpat": "[",
            "mods": "i",
            "age": 30_i32,
            "multi": "one\ntwo",
        });

        for src in [
            // literal pattern: match, no match, missing subject, non-string subject
            r#"REGEXMATCH(c.name, "^Admin")"#,
            r#"REGEXMATCH(c.name, "^admin")"#,
            r#"REGEXMATCH(c.nope, "^Admin")"#,
            r#"REGEXMATCH(c.age, "3")"#,
            // literal modifiers, including empty and inline flags
            r#"REGEXMATCH(c.name, "^admin", "i")"#,
            r#"REGEXMATCH(c.name, "^admin", "")"#,
            r#"REGEXMATCH(c.name, "(?i)^admin")"#,
            r#"REGEXMATCH(c.multi, "^two$", "m")"#,
            r#"REGEXMATCH(c.name, "ad min", "ix")"#,
            // invalid pattern / unknown modifier stay undefined, not an error
            r#"REGEXMATCH(c.name, "[")"#,
            r#"REGEXMATCH(c.name, "A", "z")"#,
            r#"REGEXMATCH(c.age, "[")"#,
            // non-literal pattern or modifiers keep the generic call path
            "REGEXMATCH(c.name, c.pat)",
            "REGEXMATCH(c.name, c.badpat)",
            r#"REGEXMATCH(c.name, "^admin", c.mods)"#,
            "REGEXMATCH(c.name, 5)",
            r#"REGEXMATCH(c.name, "^Admin", 5)"#,
            // used as a predicate
            r#"REGEXMATCH(c.name, "example") AND c.age > 1"#,
            r#"NOT REGEXMATCH(c.name, "[")"#,
        ] {
            assert_agree(src, &doc);
        }

        // Pin the actual results too, not just agreement between evaluators.
        let raw_doc = RawDocumentBuf::try_from(doc.as_document().unwrap()).unwrap();
        let rbinds = [("c", RawBsonRef::Document(&raw_doc))];
        let run = |src: &str| {
            let prog = compile(
                &parse_expr(src),
                Some("c"),
                CompileCtx::new(slate_ast::Dialect::Cosmos),
            );
            eval_compiled(&prog, &RowEnv::new(&rbinds, None))
                .unwrap()
                .into_value()
                .unwrap()
        };
        let t = Value::Defined(bson::Bson::Boolean(true));
        let f = Value::Defined(bson::Bson::Boolean(false));
        assert_eq!(run(r#"REGEXMATCH(c.name, "^Admin")"#), t);
        assert_eq!(run(r#"REGEXMATCH(c.name, "^admin")"#), f);
        assert_eq!(run(r#"REGEXMATCH(c.name, "^admin", "i")"#), t);
        assert_eq!(run(r#"REGEXMATCH(c.name, "^admin", "")"#), f);
        assert_eq!(run(r#"REGEXMATCH(c.multi, "^two$", "m")"#), t);
        assert_eq!(run(r#"REGEXMATCH(c.multi, "^two$")"#), f);
        assert_eq!(run("REGEXMATCH(c.name, c.pat)"), t);
        assert_eq!(run(r#"REGEXMATCH(c.name, "^admin", c.mods)"#), t);
        for undefined in [
            r#"REGEXMATCH(c.name, "[")"#,
            r#"REGEXMATCH(c.name, "A", "z")"#,
            r#"REGEXMATCH(c.age, "3")"#,
            r#"REGEXMATCH(c.nope, "^Admin")"#,
            "REGEXMATCH(c.name, c.badpat)",
        ] {
            assert!(
                run(undefined).is_undefined(),
                "`{undefined}` should be undefined"
            );
        }
    }

    /// Only literal string patterns (and modifiers) are compiled ahead of time,
    /// whether written in SQL or built by the Mongo translator as a raw BSON
    /// string. Anything else, including a wrong arity, keeps the generic call
    /// path and its behaviour (an arity error stays an error).
    #[test]
    fn regexmatch_lowering() {
        let compiled = |src: &str| {
            compile(
                &parse_expr(src),
                Some("c"),
                CompileCtx::new(slate_ast::Dialect::Cosmos),
            )
        };

        assert!(matches!(
            compiled(r#"REGEXMATCH(c.name, "^a")"#),
            Compiled::RegexMatch { regex: Ok(_), .. }
        ));
        assert!(matches!(
            compiled(r#"regexmatch(c.name, "^a", "i")"#),
            Compiled::RegexMatch { regex: Ok(_), .. }
        ));
        assert!(matches!(
            compiled(r#"REGEXMATCH(c.name, "[")"#),
            Compiled::RegexMatch {
                regex: Err(InvalidRegex::Pattern(_)),
                ..
            }
        ));
        assert!(matches!(
            compiled(r#"REGEXMATCH(c.name, "a", "q")"#),
            Compiled::RegexMatch {
                regex: Err(InvalidRegex::Modifiers),
                ..
            }
        ));
        assert!(matches!(
            compiled("REGEXMATCH(c.name, c.pat)"),
            Compiled::Call { .. }
        ));
        assert!(matches!(
            compiled(r#"REGEXMATCH(c.name, "a", c.mods)"#),
            Compiled::Call { .. }
        ));
        assert!(matches!(
            compiled(r#"REGEXMATCH(c.name)"#),
            Compiled::Call { .. }
        ));

        // The Mongo `$regex` translation (`translate_regex` in slate-query)
        // emits the pattern as a source literal, `Literal::Str`; a constant
        // built as a raw BSON string (`Expression::Value`) is lowered the same
        // way.
        let raw_doc = RawDocumentBuf::try_from(&bson::doc! { "name": "ada" }).unwrap();
        let rbinds = [("c", RawBsonRef::Document(&raw_doc))];
        for pattern in [
            Expression::Literal(Literal::Str("(?i)^ADA".into())),
            Expression::Value(bson::Bson::String("(?i)^ADA".into())),
        ] {
            let call = Expression::Function {
                name: "REGEXMATCH".into(),
                args: vec![parse_expr("c.name"), pattern],
            };
            let prog = compile(
                &call,
                Some("c"),
                CompileCtx::new(slate_ast::Dialect::Cosmos),
            );
            assert!(matches!(prog, Compiled::RegexMatch { regex: Ok(_), .. }));
            let got = eval_compiled(&prog, &RowEnv::new(&rbinds, None))
                .unwrap()
                .into_value()
                .unwrap();
            assert_eq!(got, Value::Defined(bson::Bson::Boolean(true)));
        }

        // Wrong arity is still an error on the compiled path.
        let prog = compiled("REGEXMATCH(c.name)");
        assert!(eval_compiled(&prog, &RowEnv::new(&rbinds, None)).is_err());
    }

    /// The Mongo array-distributing idioms (`ARRAY_ANY_*`, alone and fused
    /// with their scalar twin into `MongoAny`) agree across all evaluators on
    /// scalars, arrays (raw and computed), mixed element types and misses, and
    /// lower to the dedicated compiled forms.
    #[test]
    fn array_any_matches_owned() {
        let doc = bson!({
            "s": "alpha",
            "n": 7_i32,
            "tags": ["beta", 3_i32, "Gamma", null],
            "nums": [1_i32, 2.5, 40_i64],
            "empty": [],
            "objs": [{ "t": "beta" }, { "t": "delta" }],
            "nested": [["beta"]],
            "nan": f64::NAN,
        });
        let regex_idiom = |f: &str, p: &str| {
            format!(r#"REGEXMATCH(c.{f}, "{p}") OR ARRAY_ANY_REGEXMATCH(c.{f}, "{p}")"#)
        };
        let mut cases: Vec<String> = Vec::new();
        for f in ["s", "n", "tags", "nums", "empty", "nope", "nested"] {
            for p in ["^b", "(?i)^g", "a", "["] {
                cases.push(regex_idiom(f, p));
                cases.push(format!(r#"ARRAY_ANY_REGEXMATCH(c.{f}, "{p}")"#));
            }
        }
        cases.push(r#"ARRAY_ANY_REGEXMATCH(c.tags, "^G", "i")"#.into());
        cases.push(r#"ARRAY_ANY_REGEXMATCH(c.tags, c.s)"#.into());
        // A computed array (GET_PATH over sub-documents is not SQL; an array
        // literal stands in for an owned array).
        cases.push(r#"ARRAY_ANY_REGEXMATCH(["x", c.s], "^al")"#.into());
        cases.push(format!("NOT ({})", regex_idiom("tags", "^b")));
        // Comparisons: every operator against numbers, strings, null, NaN (a
        // non-literal), a missing operand and a non-scalar operand.
        for f in ["n", "s", "tags", "nums", "empty", "nope", "nested", "objs"] {
            for (op, name) in [(">", "GT"), (">=", "GTE"), ("<", "LT"), ("<=", "LTE")] {
                for v in ["7", "2.5", "40", "\"b\"", "null", "c.nope", "[1]", "c.nan"] {
                    cases.push(format!("c.{f} {op} {v} OR ARRAY_ANY_{name}(c.{f}, {v})"));
                    cases.push(format!("ARRAY_ANY_{name}(c.{f}, {v})"));
                }
            }
        }
        cases.push(
            "(c.nums > 2 OR ARRAY_ANY_GT(c.nums, 2)) AND (c.nums < 2 OR ARRAY_ANY_LT(c.nums, 2))"
                .into(),
        );
        cases.push("ARRAY_ANY_GT([1, c.n], 5)".into());
        for src in &cases {
            assert_agree(src, &doc);
        }

        let compiled = |src: &str| {
            compile(
                &parse_expr(src),
                Some("c"),
                CompileCtx::new(slate_ast::Dialect::Cosmos),
            )
        };
        assert!(matches!(
            compiled(&regex_idiom("tags", "^b")),
            Compiled::MongoAny {
                test: ElemTest::Regex(Ok(_)),
                ..
            }
        ));
        assert!(matches!(
            compiled(r#"ARRAY_ANY_REGEXMATCH(c.tags, "^b")"#),
            Compiled::ArrayAny {
                test: ElemTest::Regex(Ok(_)),
                ..
            }
        ));
        // Different operands on the two sides are not the idiom.
        assert!(matches!(
            compiled(r#"REGEXMATCH(c.s, "^b") OR ARRAY_ANY_REGEXMATCH(c.tags, "^b")"#),
            Compiled::Binary { .. }
        ));
        assert!(matches!(
            compiled("ARRAY_ANY_REGEXMATCH(c.tags, c.s)"),
            Compiled::Call { .. }
        ));
        assert!(matches!(
            compiled("c.nums > 2 OR ARRAY_ANY_GT(c.nums, 2)"),
            Compiled::MongoAny {
                test: ElemTest::Cmp { op: BinOp::Gt, .. },
                ..
            }
        ));
        assert!(matches!(
            compiled("ARRAY_ANY_LTE(c.nums, c.n)"),
            Compiled::ArrayAny {
                test: ElemTest::Cmp { op: BinOp::Lte, .. },
                ..
            }
        ));
        // A different operator on the scalar side is not the idiom.
        assert!(matches!(
            compiled("c.nums >= 2 OR ARRAY_ANY_GT(c.nums, 2)"),
            Compiled::Binary { .. }
        ));
    }

    /// `RAND()` draws from the injected source — a *fresh* value per call — and
    /// is undefined when no source is injected. Exercised over both the
    /// interpreter and the compiled path. (`RAND` is non-deterministic, so it is
    /// deliberately absent from the `raw_matches_owned` differential.)
    #[test]
    fn rand_uses_injected_source() {
        let expr = parse_expr("RAND()");
        let raw_doc = RawDocumentBuf::new();
        let cref = RawBsonRef::Document(&raw_doc);
        let rbinds = [("c", cref)];

        // A fixed sequence stands in for the PRNG; each `RAND()` call advances it.
        let seq = [0.25_f64, 0.5, 0.75];
        let idx = std::cell::Cell::new(0);
        let source = || {
            let i = idx.get();
            idx.set(i + 1);
            seq[i]
        };

        // No source → undefined.
        assert!(
            eval(
                &expr,
                &RowEnv::new(&rbinds, None),
                slate_ast::Dialect::Cosmos
            )
            .unwrap()
            .is_undefined()
        );

        // Injected source → consecutive draws, via the interpreter…
        let env = RowEnv::new(&rbinds, None).with_rng(Some(&source));
        for want in seq {
            let got = eval(&expr, &env, slate_ast::Dialect::Cosmos)
                .unwrap()
                .into_value()
                .unwrap();
            assert_eq!(got, Value::Defined(bson::Bson::Double(want)));
        }

        // …and via the compiled path (rewind the source first).
        idx.set(0);
        let prog = compile(
            &expr,
            Some("c"),
            CompileCtx::new(slate_ast::Dialect::Cosmos),
        );
        let got = eval_compiled(&prog, &env).unwrap().into_value().unwrap();
        assert_eq!(got, Value::Defined(bson::Bson::Double(seq[0])));
    }
}
