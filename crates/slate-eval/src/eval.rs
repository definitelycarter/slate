//! Scalar-expression evaluation over a binding environment.
//!
//! Evaluation produces owned [`Value`]s. To keep v1 simple and correct, the
//! evaluator works over owned `bson::Bson` rather than raw bytes — the
//! raw-byte fast paths in `slate-db` are a future optimization for the
//! storage-backed lowering, not a v1 concern.

use std::cmp::Ordering;
use std::hash::{BuildHasher, Hash, Hasher};

use bson::{Bson, Document};

use crate::error::Result;
use crate::value::Value;
use slate_ast::{BinOp, Dialect, Expression, Literal, UnaryOp};

/// The bindings visible to an expression: alias → bound document/value, plus
/// query parameters (`@name`) and the [`Dialect`] whose rule `=` and the
/// value-comparing functions use.
pub struct Env<'a> {
    bindings: &'a [(&'a str, &'a Bson)],
    params: &'a Document,
    dialect: Dialect,
}

impl<'a> Env<'a> {
    pub fn new(
        bindings: &'a [(&'a str, &'a Bson)],
        params: &'a Document,
        dialect: Dialect,
    ) -> Self {
        Self {
            bindings,
            params,
            dialect,
        }
    }

    fn lookup(&self, name: &str) -> Value {
        for (n, v) in self.bindings {
            if *n == name {
                // Clone the bound value: the evaluator yields owned values and a
                // single binding may be read many times across a row's exprs.
                // A borrowing/Cow evaluator is a noted future optimization.
                return Value::Defined((*v).clone());
            }
        }
        Value::Undefined
    }

    fn param(&self, name: &str) -> Value {
        match self.params.get(name) {
            Some(b) => Value::Defined(b.clone()),
            None => Value::Undefined,
        }
    }
}

/// Evaluate a scalar expression in `env`.
pub fn eval(expr: &Expression, env: &Env) -> Result<Value> {
    match expr {
        Expression::Literal(lit) => Ok(Value::Defined(literal_to_bson(lit))),
        Expression::Value(b) => Ok(Value::Defined(b.clone())),
        Expression::Identifier(name) => Ok(env.lookup(name)),
        Expression::Parameter(name) => Ok(env.param(name)),
        // The planner extracts subqueries into a correlated-apply node, so the
        // evaluator never sees this variant in a well-formed plan.
        Expression::Subquery { .. } => Err(crate::EvalError {
            message: "subquery must be lowered by the planner, not evaluated directly".into(),
        }),
        // UDFs are resolved at plan build into a baked handle (a later slice),
        // so — like a subquery — the evaluator never sees this variant directly.
        Expression::Udf { .. } => Err(crate::EvalError {
            message: "udf must be resolved by the planner, not evaluated directly".into(),
        }),

        Expression::Member { base, field } => Ok(member_access(eval(base, env)?, field)),
        Expression::Index { base, index } => Ok(index_access(eval(base, env)?, eval(index, env)?)),

        Expression::Unary { op, expr } => Ok(eval_unary(*op, eval(expr, env)?)),

        Expression::Binary { op, lhs, rhs } => match op {
            BinOp::And => {
                let l = truthy(&eval(lhs, env)?);
                if l == Some(false) {
                    return Ok(Value::Defined(Bson::Boolean(false)));
                }
                let r = truthy(&eval(rhs, env)?);
                Ok(and3(l, r))
            }
            BinOp::Or => {
                let l = truthy(&eval(lhs, env)?);
                if l == Some(true) {
                    return Ok(Value::Defined(Bson::Boolean(true)));
                }
                let r = truthy(&eval(rhs, env)?);
                Ok(or3(l, r))
            }
            _ => {
                let l = eval(lhs, env)?;
                let r = eval(rhs, env)?;
                Ok(eval_binop(*op, l, r, env.dialect))
            }
        },

        Expression::Function { name, args } => {
            let mut vals = Vec::with_capacity(args.len());
            for a in args {
                vals.push(eval(a, env)?);
            }
            crate::functions::call(name, vals, env.dialect)
        }

        Expression::Object(fields) => {
            let mut doc = Document::new();
            for (k, v) in fields {
                // Undefined fields are omitted (Cosmos behavior).
                if let Value::Defined(b) = eval(v, env)? {
                    doc.insert(k.clone(), b);
                }
            }
            Ok(Value::Defined(Bson::Document(doc)))
        }

        Expression::Array(items) => {
            let mut arr = Vec::with_capacity(items.len());
            for it in items {
                // Undefined elements are omitted (Cosmos behavior).
                if let Value::Defined(b) = eval(it, env)? {
                    arr.push(b);
                }
            }
            Ok(Value::Defined(Bson::Array(arr)))
        }

        // Mongo-only constructs (the storage path uses `raweval`; these owned
        // implementations keep the variants' meaning consistent across both
        // evaluators). See [`crate::raweval`].
        Expression::PathGet { base, path } => {
            let segments: Vec<&str> = path.iter().map(String::as_str).collect();
            Ok(path_get(eval(base, env)?, &segments))
        }
        Expression::MultikeyEq {
            base,
            index_path,
            value,
        } => {
            let segments: Vec<&str> = index_path.split('.').filter(|s| *s != "[]").collect();
            let resolved = path_get(eval(base, env)?, &segments);
            Ok(array_membership(resolved, eval(value, env)?, env.dialect))
        }
    }
}

fn literal_to_bson(lit: &Literal) -> Bson {
    match lit {
        Literal::Null => Bson::Null,
        Literal::Bool(b) => Bson::Boolean(*b),
        Literal::Int(i) => Bson::Int64(*i),
        Literal::Float(f) => Bson::Double(*f),
        Literal::Str(s) => Bson::String(s.clone()),
    }
}

// ── Path access ─────────────────────────────────────────────────

fn member_access(base: Value, field: &str) -> Value {
    match base {
        Value::Defined(Bson::Document(mut doc)) => match doc.remove(field) {
            Some(b) => Value::Defined(b),
            None => Value::Undefined,
        },
        _ => Value::Undefined,
    }
}

/// Mongo array-distributing path resolution (owned twin of
/// [`crate::raweval`]'s `get_path`): a document consumes the next segment; an
/// array applies the *same* remaining path to each element, flattening one
/// level.
fn path_get(base: Value, segments: &[&str]) -> Value {
    let Some((head, rest)) = segments.split_first() else {
        return base;
    };
    match base {
        Value::Defined(Bson::Array(items)) => {
            let mut out = Vec::new();
            for elem in items {
                match path_get(Value::Defined(elem), segments) {
                    Value::Defined(Bson::Array(inner)) => out.extend(inner),
                    Value::Defined(v) => out.push(v),
                    Value::Undefined => {}
                }
            }
            Value::Defined(Bson::Array(out))
        }
        Value::Defined(Bson::Document(mut doc)) => match doc.remove(*head) {
            Some(v) => path_get(Value::Defined(v), rest),
            None => Value::Undefined,
        },
        _ => Value::Undefined,
    }
}

/// Array membership (owned twin of `raweval`'s `array_contains_value`): true
/// when the defined array contains an element equal to `needle` under
/// [`values_equal`]. Non-array → undefined.
fn array_membership(arr: Value, needle: Value, dialect: Dialect) -> Value {
    let Value::Defined(needle) = needle else {
        return Value::Undefined;
    };
    match arr {
        Value::Defined(Bson::Array(items)) => Value::Defined(Bson::Boolean(
            items.iter().any(|e| values_equal(e, &needle, dialect)),
        )),
        _ => Value::Undefined,
    }
}

fn index_access(base: Value, index: Value) -> Value {
    match (base, index) {
        (Value::Defined(Bson::Array(arr)), Value::Defined(idx)) => match bson_as_usize(&idx) {
            Some(i) => arr
                .into_iter()
                .nth(i)
                .map_or(Value::Undefined, Value::Defined),
            None => Value::Undefined,
        },
        (Value::Defined(Bson::Document(mut doc)), Value::Defined(Bson::String(key))) => {
            doc.remove(&key).map_or(Value::Undefined, Value::Defined)
        }
        _ => Value::Undefined,
    }
}

fn bson_as_usize(b: &Bson) -> Option<usize> {
    match b {
        Bson::Int32(i) if *i >= 0 => Some(*i as usize),
        Bson::Int64(i) if *i >= 0 => Some(*i as usize),
        Bson::Double(f) if *f >= 0.0 && f.fract() == 0.0 => Some(*f as usize),
        _ => None,
    }
}

// ── Unary ───────────────────────────────────────────────────────

fn eval_unary(op: UnaryOp, v: Value) -> Value {
    match (op, v) {
        (UnaryOp::Not, Value::Defined(Bson::Boolean(b))) => Value::Defined(Bson::Boolean(!b)),
        (UnaryOp::Neg, Value::Defined(b)) => match as_number(&b) {
            // `-i64::MIN` overflows; undefined, like the checked `+`/`-`/`*`.
            Some(Num::Int(i)) => int_or_undef(i.checked_neg()),
            Some(Num::Float(f)) => Value::Defined(Bson::Double(-f)),
            None => Value::Undefined,
        },
        _ => Value::Undefined,
    }
}

// ── Binary (comparison + arithmetic) ────────────────────────────

fn eval_binop(op: BinOp, l: Value, r: Value, dialect: Dialect) -> Value {
    let (lb, rb) = match (l, r) {
        (Value::Defined(a), Value::Defined(b)) => (a, b),
        _ => return Value::Undefined,
    };

    match op {
        BinOp::Eq => Value::Defined(Bson::Boolean(values_equal(&lb, &rb, dialect))),
        BinOp::Neq => Value::Defined(Bson::Boolean(!values_equal(&lb, &rb, dialect))),
        BinOp::Lt | BinOp::Lte | BinOp::Gt | BinOp::Gte => match compare_values(&lb, &rb) {
            Some(o) => Value::Defined(Bson::Boolean(cmp_pred(op, o))),
            None => Value::Undefined,
        },
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            match (as_number(&lb), as_number(&rb)) {
                (Some(a), Some(b)) => arith(op, a, b),
                _ => Value::Undefined,
            }
        }
        // And/Or are short-circuited in `eval`; reached only defensively.
        BinOp::And | BinOp::Or => Value::Undefined,
    }
}

pub(crate) fn cmp_pred(op: BinOp, o: Ordering) -> bool {
    match op {
        BinOp::Lt => o == Ordering::Less,
        BinOp::Lte => o != Ordering::Greater,
        BinOp::Gt => o == Ordering::Greater,
        BinOp::Gte => o != Ordering::Less,
        _ => false,
    }
}

/// Three-valued comparison. Returns `None` when the values are not
/// order-comparable (different domains), which callers map to undefined.
pub fn compare_values(a: &Bson, b: &Bson) -> Option<Ordering> {
    compare_scalar(&scalar_of_bson(a)?, &scalar_of_bson(b)?)
}

/// Value equality for `=` / `!=` under `dialect`: two defined values are equal
/// when they hold the same value.
///
/// - Scalars compare by the shared [`compare_scalar`] rule, so numbers coerce
///   (`1 = 1.0`), and `NaN` equals nothing, itself included.
/// - Arrays are equal when they have the same length and equal elements in the
///   same order.
/// - Documents are equal when they have the same keys with equal values; key
///   order doesn't matter (JSON objects are unordered, as in Cosmos). This is
///   the [`Dialect::Cosmos`] rule, which [`Dialect::Mongo`] also uses for now
///   (see [`deep_equal`]).
/// - Other BSON types (`ObjectId`, binary, timestamp, regex, …) are equal when
///   they are the same BSON value.
///
/// Values of different types are never equal. This is equality only: `<`, `>`
/// and the sort order are unchanged (arrays and documents still aren't
/// order-comparable in `WHERE`).
pub fn values_equal(a: &Bson, b: &Bson, dialect: Dialect) -> bool {
    deep_equal(a, b, false, dialect)
}

/// Value equality for `GROUP BY` keys under `dialect`: [`values_equal`],
/// except that `NaN` equals `NaN` (all `NaN`s form one group, matching the sort
/// order) and undefined equals undefined.
pub fn group_values_equal(a: &Value, b: &Value, dialect: Dialect) -> bool {
    match (a, b) {
        (Value::Undefined, Value::Undefined) => true,
        (Value::Defined(x), Value::Defined(y)) => deep_equal(x, y, true, dialect),
        _ => false,
    }
}

/// The deep equality behind [`values_equal`] and [`group_values_equal`]: the
/// single comparator entry point, parameterized by the query's [`Dialect`].
/// `nan_equal` says whether `NaN` equals `NaN` (grouping) or nothing (`=`).
pub fn deep_equal(a: &Bson, b: &Bson, nan_equal: bool, dialect: Dialect) -> bool {
    match dialect {
        Dialect::Cosmos => unordered_equal(a, b, nan_equal),
        // PR 2: ordered comparison — Mongo compares document fields pairwise
        // in stored order. Until then it shares the Cosmos rule.
        Dialect::Mongo => unordered_equal(a, b, nan_equal),
    }
}

/// The [`Dialect::Cosmos`] comparator: documents compare by key regardless of
/// order, arrays in order, numbers by value.
fn unordered_equal(a: &Bson, b: &Bson, nan_equal: bool) -> bool {
    match (a, b) {
        (Bson::Array(x), Bson::Array(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y)
                    .all(|(p, q)| unordered_equal(p, q, nan_equal))
        }
        (Bson::Document(x), Bson::Document(y)) => {
            x.len() == y.len()
                && y.iter()
                    .all(|(k, v)| x.get(k).is_some_and(|xv| unordered_equal(xv, v, nan_equal)))
        }
        _ => match (scalar_of_bson(a), scalar_of_bson(b)) {
            (Some(x), Some(y)) => scalars_equal(&x, &y, nan_equal),
            // Neither is a scalar, array or document pair: an `ObjectId`,
            // binary, timestamp, … — equal when it's the same BSON value. A
            // mismatched pair (array vs document, `ObjectId` vs binary) is
            // unequal here too.
            (None, None) => a == b,
            // A scalar never equals a non-scalar.
            _ => false,
        },
    }
}

/// Scalar equality, shared by the owned comparator and its raw twin
/// ([`crate::raweval::raw_group_values_equal`]): the [`compare_scalar`] rule,
/// except that with `nan_equal` two `NaN`s are equal.
pub(crate) fn scalars_equal(x: &Scalar, y: &Scalar, nan_equal: bool) -> bool {
    match (x, y) {
        (Scalar::Num(x), Scalar::Num(y)) if nan_equal => {
            order_f64(num_f64(x), num_f64(y)) == Ordering::Equal
        }
        _ => compare_scalar(x, y) == Some(Ordering::Equal),
    }
}

// ── Hashing that agrees with group_values_equal ─────────────────

/// Type tags for [`hash_group_value`] and its raw twin
/// [`crate::raweval::hash_group_raw`]. Values of different tags are never equal
/// under [`group_values_equal`]; all numbers share one tag because numbers of
/// any width compare by value.
pub(crate) mod group_tag {
    pub const UNDEFINED: u8 = 0;
    pub const NUMBER: u8 = 1;
    pub const STRING: u8 = 2;
    pub const BOOLEAN: u8 = 3;
    pub const NULL: u8 = 4;
    pub const DATE_TIME: u8 = 5;
    pub const ARRAY: u8 = 6;
    pub const DOCUMENT: u8 = 7;
    /// A `Decimal128` that doesn't read as a number (so it isn't a scalar).
    pub const DECIMAL_BYTES: u8 = 8;
    pub const OBJECT_ID: u8 = 9;
    pub const BINARY: u8 = 10;
    pub const TIMESTAMP: u8 = 11;
    pub const REGEX: u8 = 12;
    pub const JS_CODE: u8 = 13;
    pub const JS_CODE_WITH_SCOPE: u8 = 14;
    pub const SYMBOL: u8 = 15;
    pub const DB_POINTER: u8 = 16;
    pub const BSON_UNDEFINED: u8 = 17;
    pub const MAX_KEY: u8 = 18;
    pub const MIN_KEY: u8 = 19;
    /// Not a type: closes an array, after its last element.
    pub const ARRAY_END: u8 = 20;
}

/// Feed a hash of `v` into `state` that agrees with [`group_values_equal`]:
///
/// **If `group_values_equal(a, b)`, then `a` and `b` hash equal.**
///
/// The converse doesn't hold (different values may collide), so a hash table
/// keyed by this hash must confirm a match with [`group_values_equal`]. To keep
/// the invariant, the hash normalizes exactly what the equality ignores:
///
/// - Numbers of every width (`Int32`, `Int64`, `Double`, a readable
///   `Decimal128`) hash as their `f64` value, the domain the equality compares
///   in, so `1`, `1L`, `1.0` and a decimal `1` agree. `-0.0` hashes as `0.0`,
///   and every `NaN` alike.
/// - Arrays hash their elements in order; documents hash each field
///   (key and value) and combine the fields with a commutative sum, so key
///   order doesn't matter.
/// - Every other BSON type hashes its type and all of its content.
///
/// **Untrusted values.** `state` must come from `keys`, which also builds the
/// hashers for document fields. With a randomly keyed `keys` nobody can choose
/// values that collide, as long as different values also feed `state` different
/// bytes: two values with the same bytes collide under every key. So hash the
/// whole of a value, and keep each encoding self-delimiting (a type tag first,
/// and a length or an end mark wherever the size varies), so that no value's
/// bytes can be read as another's. One exception is left: a code scope that
/// holds a `NaN` is never equal to anything, even itself, so its copies share
/// a hash and each makes its own group.
///
/// [`crate::raweval::hash_group_raw`] is the twin over raw BSON; a raw value
/// and its decoded form hash the same.
///
/// The hash follows `dialect`'s comparator, like [`group_values_equal`]; both
/// dialects use the order-insensitive document hash for now (PR 2: ordered
/// comparison).
pub fn hash_group_value<S: BuildHasher>(
    v: &Value,
    dialect: Dialect,
    keys: &S,
    state: &mut S::Hasher,
) {
    match dialect {
        // PR 2: ordered comparison — Mongo will hash document fields in order.
        Dialect::Cosmos | Dialect::Mongo => match v {
            Value::Undefined => state.write_u8(group_tag::UNDEFINED),
            Value::Defined(b) => hash_group_bson(b, keys, state),
        },
    }
}

/// [`hash_group_value`] for a defined value.
pub(crate) fn hash_group_bson<S: BuildHasher>(b: &Bson, keys: &S, state: &mut S::Hasher) {
    match b {
        Bson::Int32(_)
        | Bson::Int64(_)
        | Bson::Double(_)
        | Bson::Decimal128(_)
        | Bson::String(_)
        | Bson::Boolean(_)
        | Bson::Null
        | Bson::DateTime(_) => match (scalar_of_bson(b), b) {
            (Some(s), _) => hash_group_scalar(&s, state),
            // Defensive: every Decimal128 prints as a parseable number today.
            (None, Bson::Decimal128(d)) => hash_group_decimal_bytes(d, state),
            // `scalar_of_bson` reads every other type in this arm.
            (None, _) => state.write_u8(group_tag::DECIMAL_BYTES),
        },
        Bson::Array(items) => {
            state.write_u8(group_tag::ARRAY);
            for item in items {
                hash_group_bson(item, keys, state);
            }
            state.write_u8(group_tag::ARRAY_END);
        }
        Bson::Document(doc) => hash_group_document(doc, keys, state),
        Bson::ObjectId(oid) => hash_group_object_id(oid, state),
        Bson::Binary(bin) => hash_group_binary(bin.subtype, &bin.bytes, state),
        Bson::Timestamp(ts) => hash_group_timestamp(*ts, state),
        Bson::RegularExpression(re) => {
            hash_group_str(group_tag::REGEX, re.pattern.as_str(), state);
            re.options.hash(state);
        }
        Bson::JavaScriptCode(code) => hash_group_str(group_tag::JS_CODE, code, state),
        Bson::JavaScriptCodeWithScope(c) => {
            hash_group_str(group_tag::JS_CODE_WITH_SCOPE, &c.code, state);
            hash_fields(&c.scope, keys, state, hash_exact_bson);
        }
        Bson::Symbol(s) => hash_group_str(group_tag::SYMBOL, s, state),
        Bson::DbPointer(pointer) => {
            state.write_u8(group_tag::DB_POINTER);
            // Its fields are private to `bson`, but its `Hash` covers them.
            pointer.hash(state);
        }
        Bson::Undefined => state.write_u8(group_tag::BSON_UNDEFINED),
        Bson::MaxKey => state.write_u8(group_tag::MAX_KEY),
        Bson::MinKey => state.write_u8(group_tag::MIN_KEY),
    }
}

/// Hash a value inside a code scope. Scopes are equal as `bson` compares them,
/// so `1` and `1_i64` differ there and the numeric type is hashed too (as
/// [`hash_group_bson`] would hash them, a scope of `n` ones could be written in
/// 2^n different ways, all with one hash).
fn hash_exact_bson<S: BuildHasher>(b: &Bson, keys: &S, state: &mut S::Hasher) {
    state.write_u8(b.element_type() as u8);
    match b {
        Bson::Array(items) => {
            for item in items {
                hash_exact_bson(item, keys, state);
            }
            state.write_u8(group_tag::ARRAY_END);
        }
        Bson::Document(doc) => hash_fields(doc, keys, state, hash_exact_bson),
        Bson::JavaScriptCodeWithScope(c) => {
            c.code.hash(state);
            hash_fields(&c.scope, keys, state, hash_exact_bson);
        }
        // `bson`'s own hash agrees with its equality. It leaves out the type,
        // written above.
        _ => b.hash(state),
    }
}

/// Hash a scalar in the domain [`group_values_equal`] compares it in.
pub(crate) fn hash_group_scalar<H: Hasher>(s: &Scalar, state: &mut H) {
    match s {
        Scalar::Num(n) => {
            state.write_u8(group_tag::NUMBER);
            let f = num_f64(n);
            // Under grouping, NaN equals NaN and -0.0 equals 0.0; every other
            // pair of equal f64s has equal bits.
            let bits = if f.is_nan() {
                f64::NAN.to_bits()
            } else if f == 0.0 {
                0.0_f64.to_bits()
            } else {
                f.to_bits()
            };
            state.write_u64(bits);
        }
        Scalar::Str(x) => hash_group_str(group_tag::STRING, x, state),
        Scalar::Bool(x) => {
            state.write_u8(group_tag::BOOLEAN);
            state.write_u8(u8::from(*x));
        }
        Scalar::Null => state.write_u8(group_tag::NULL),
        Scalar::DateTime(ms) => {
            state.write_u8(group_tag::DATE_TIME);
            state.write_i64(*ms);
        }
    }
}

/// Hash a document's fields in any order, so `{a: 1, b: 2}` and `{b: 2, a: 1}`
/// agree. An owned `Document` has unique keys, so two documents equal under
/// [`group_values_equal`] have the same fields and the same sum.
pub(crate) fn hash_group_document<S: BuildHasher>(doc: &Document, keys: &S, state: &mut S::Hasher) {
    hash_fields(doc, keys, state, hash_group_bson);
}

/// Hash each field on its own, its value with `hash_value`, and sum the
/// results.
///
/// A plain sum is enough when `keys` is random. Different documents differ in at
/// least one field, and a field occurs at most once in each, so for their sums
/// to match, hashes the attacker can't see must happen to cancel out: a 1 in
/// 2^64 chance however the documents were chosen. With known hashes it is not
/// enough: fields that cancel out can then be searched for.
fn hash_fields<S: BuildHasher>(
    doc: &Document,
    keys: &S,
    state: &mut S::Hasher,
    hash_value: fn(&Bson, &S, &mut S::Hasher),
) {
    let mut sum = 0_u64;
    for (key, value) in doc {
        let mut field = field_hasher(key, keys);
        hash_value(value, keys, &mut field);
        sum = sum.wrapping_add(field.finish());
    }
    finish_group_document(sum, doc.len(), state);
}

/// The hasher one document field is hashed into, built from `keys` and already
/// fed the field's key. Each field is hashed on its own so the fields can be
/// combined in any order (see [`hash_fields`]); the raw twin streams the same
/// steps.
pub(crate) fn field_hasher<S: BuildHasher>(key: &str, keys: &S) -> S::Hasher {
    let mut field = keys.build_hasher();
    key.hash(&mut field);
    field
}

/// Write a document's combined field hashes (`sum`) and field count.
pub(crate) fn finish_group_document<H: Hasher>(sum: u64, len: usize, state: &mut H) {
    state.write_u8(group_tag::DOCUMENT);
    state.write_u64(sum);
    state.write_usize(len);
}

pub(crate) fn hash_group_str<H: Hasher>(tag: u8, s: &str, state: &mut H) {
    state.write_u8(tag);
    s.hash(state);
}

pub(crate) fn hash_group_decimal_bytes<H: Hasher>(d: &bson::Decimal128, state: &mut H) {
    state.write_u8(group_tag::DECIMAL_BYTES);
    d.bytes().hash(state);
}

pub(crate) fn hash_group_object_id<H: Hasher>(oid: &bson::oid::ObjectId, state: &mut H) {
    state.write_u8(group_tag::OBJECT_ID);
    oid.bytes().hash(state);
}

pub(crate) fn hash_group_binary<H: Hasher>(
    subtype: bson::spec::BinarySubtype,
    bytes: &[u8],
    state: &mut H,
) {
    state.write_u8(group_tag::BINARY);
    state.write_u8(u8::from(subtype));
    bytes.hash(state);
}

pub(crate) fn hash_group_timestamp<H: Hasher>(ts: bson::Timestamp, state: &mut H) {
    state.write_u8(group_tag::TIMESTAMP);
    state.write_u32(ts.time);
    state.write_u32(ts.increment);
}

/// A comparable, borrowing view of a scalar value. This is the neutral domain
/// the order/equality rules are defined over, so the owned evaluator (here) and
/// the raw evaluator ([`crate::raweval`]) share one comparison definition and
/// cannot drift. Non-scalar values (arrays, documents) have no `Scalar` and so
/// are never order-comparable.
pub(crate) enum Scalar<'a> {
    Num(Num),
    Str(&'a str),
    Bool(bool),
    Null,
    /// Milliseconds since the Unix epoch.
    DateTime(i64),
}

/// Extract the comparable scalar from an owned `Bson`, or `None` for non-scalars.
pub(crate) fn scalar_of_bson(b: &Bson) -> Option<Scalar<'_>> {
    Some(match b {
        Bson::Int32(i) => Scalar::Num(Num::Int(*i as i64)),
        Bson::Int64(i) => Scalar::Num(Num::Int(*i)),
        Bson::Double(f) => Scalar::Num(Num::Float(*f)),
        Bson::Decimal128(d) => Scalar::Num(Num::Float(decimal_to_f64(d)?)),
        Bson::String(s) => Scalar::Str(s),
        Bson::Boolean(x) => Scalar::Bool(*x),
        Bson::Null => Scalar::Null,
        Bson::DateTime(dt) => Scalar::DateTime(dt.timestamp_millis()),
        _ => return None,
    })
}

/// The single comparison rule, shared by the owned and raw evaluators.
pub(crate) fn compare_scalar(a: &Scalar, b: &Scalar) -> Option<Ordering> {
    match (a, b) {
        (Scalar::Num(x), Scalar::Num(y)) => num_f64(x).partial_cmp(&num_f64(y)),
        (Scalar::Str(x), Scalar::Str(y)) => Some(x.cmp(y)),
        (Scalar::Bool(x), Scalar::Bool(y)) => Some(x.cmp(y)),
        (Scalar::Null, Scalar::Null) => Some(Ordering::Equal),
        (Scalar::DateTime(x), Scalar::DateTime(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// The shared scalar comparison over two owned BSON values — the exact rule
/// `WHERE` uses (numeric coercion across `Int32`/`Int64`/`Double`, lexicographic
/// strings, …). `None` when the two aren't comparable (different domains, or a
/// non-scalar). Re-exported so the index scan's cross-type post-filter agrees
/// with evaluation rather than re-deriving its own numeric rules.
pub fn compare_bson(a: &Bson, b: &Bson) -> Option<Ordering> {
    compare_scalar(&scalar_of_bson(a)?, &scalar_of_bson(b)?)
}

/// Total order over two defined BSON values: the numeric/lexicographic rule
/// where they're comparable, else a stable cross-domain type ranking. Shared by
/// [`order_values`] (`ORDER BY`) and the `MIN`/`MAX` aggregates so all of them
/// agree on ordering. It is not an equality test: two different arrays (or
/// documents, or `ObjectId`s) sort as equal here, so `GROUP BY` and `=` use
/// [`group_values_equal`] and [`values_equal`] instead.
///
/// Numbers follow MongoDB: `NaN` equals `NaN` and sorts below every other
/// number, `-Infinity` included. This is ordering only — `WHERE` comparisons go
/// through [`compare_values`], where `NaN` stays incomparable (`NaN = NaN` and
/// `NaN < 1` are both false). Without the `NaN` rule, `partial_cmp` returns
/// `None` and the type-rank fallback would call `NaN` equal to every number,
/// which is not an order at all.
pub fn order_bson(a: &Bson, b: &Bson) -> Ordering {
    let ord = match (scalar_of_bson(a), scalar_of_bson(b)) {
        (Some(Scalar::Num(x)), Some(Scalar::Num(y))) => Some(order_f64(num_f64(&x), num_f64(&y))),
        (Some(x), Some(y)) => compare_scalar(&x, &y),
        _ => None,
    };
    ord.unwrap_or_else(|| type_rank(a).cmp(&type_rank(b)))
}

/// Total order over `f64` for sorting: the usual numeric order (so `-0.0` ties
/// `0.0`), with every `NaN` equal to every other `NaN` and below all non-`NaN`
/// values.
fn order_f64(x: f64, y: f64) -> Ordering {
    x.partial_cmp(&y)
        .unwrap_or_else(|| y.is_nan().cmp(&x.is_nan()))
}

/// Total order over values, for `ORDER BY`. Undefined sorts first; values from
/// different domains fall back to a stable type ranking. This is the single
/// definition of sort ordering, shared by the in-memory engine here and the v2
/// `slate-executor` `Sort` node.
pub fn order_values(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Undefined, Value::Undefined) => Ordering::Equal,
        (Value::Undefined, _) => Ordering::Less,
        (_, Value::Undefined) => Ordering::Greater,
        (Value::Defined(x), Value::Defined(y)) => order_bson(x, y),
    }
}

fn type_rank(b: &Bson) -> u8 {
    match b {
        Bson::Null => 0,
        Bson::Boolean(_) => 1,
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_) => 2,
        Bson::String(_) => 3,
        Bson::DateTime(_) => 4,
        Bson::Array(_) => 5,
        Bson::Document(_) => 6,
        _ => 7,
    }
}

// ── Numeric helpers ─────────────────────────────────────────────

pub(crate) enum Num {
    Int(i64),
    Float(f64),
}

pub(crate) fn as_number(b: &Bson) -> Option<Num> {
    match b {
        Bson::Int32(i) => Some(Num::Int(*i as i64)),
        Bson::Int64(i) => Some(Num::Int(*i)),
        Bson::Double(f) => Some(Num::Float(*f)),
        Bson::Decimal128(d) => Some(Num::Float(decimal_to_f64(d)?)),
        _ => None,
    }
}

/// Read a `Decimal128` as an `f64` so it joins slate's single f64 number tower
/// (matching Cosmos's one-number model): comparisons, arithmetic, and
/// aggregates treat a stored decimal by its `f64` value. Exact within f64's
/// ~15-17 significant digits — which covers realistic money/measurement data —
/// and only diverges in the low bits beyond that. The stored `Decimal128` is
/// never mutated, so `find` still round-trips it losslessly; only *computed*
/// SQL results are f64.
///
/// Goes via the canonical string because `bson::Decimal128` exposes no numeric
/// accessor. That allocates per value; if a decimal column ever shows up in a
/// hot aggregate, a decimal crate (or manual coefficient/exponent decode) would
/// avoid it. `None` only if the canonical form fails to parse (defensive —
/// valid decimals always parse; `NaN`/`Infinity` parse to their f64 forms).
pub(crate) fn decimal_to_f64(d: &bson::Decimal128) -> Option<f64> {
    d.to_string().parse::<f64>().ok()
}

pub(crate) fn num_f64(n: &Num) -> f64 {
    match n {
        Num::Int(i) => *i as f64,
        Num::Float(f) => *f,
    }
}

pub(crate) fn arith(op: BinOp, a: Num, b: Num) -> Value {
    // Division always yields a double (Cosmos numbers are doubles); the other
    // ops keep integer results when both operands are integers.
    match (op, &a, &b) {
        (BinOp::Div, _, _) => {
            let y = num_f64(&b);
            if y == 0.0 {
                Value::Undefined
            } else {
                Value::Defined(Bson::Double(num_f64(&a) / y))
            }
        }
        (BinOp::Add, Num::Int(x), Num::Int(y)) => int_or_undef(x.checked_add(*y)),
        (BinOp::Sub, Num::Int(x), Num::Int(y)) => int_or_undef(x.checked_sub(*y)),
        (BinOp::Mul, Num::Int(x), Num::Int(y)) => int_or_undef(x.checked_mul(*y)),
        (BinOp::Mod, Num::Int(x), Num::Int(y)) => {
            if *y == 0 {
                Value::Undefined
            } else {
                // `i64::MIN % -1` overflows in Rust but is mathematically 0,
                // and `wrapping_rem` returns exactly that.
                Value::Defined(Bson::Int64(x.wrapping_rem(*y)))
            }
        }
        (BinOp::Add, _, _) => Value::Defined(Bson::Double(num_f64(&a) + num_f64(&b))),
        (BinOp::Sub, _, _) => Value::Defined(Bson::Double(num_f64(&a) - num_f64(&b))),
        (BinOp::Mul, _, _) => Value::Defined(Bson::Double(num_f64(&a) * num_f64(&b))),
        (BinOp::Mod, _, _) => {
            let y = num_f64(&b);
            if y == 0.0 {
                Value::Undefined
            } else {
                Value::Defined(Bson::Double(num_f64(&a) % y))
            }
        }
        _ => Value::Undefined,
    }
}

pub(crate) fn int_or_undef(v: Option<i64>) -> Value {
    match v {
        Some(i) => Value::Defined(Bson::Int64(i)),
        None => Value::Undefined, // overflow
    }
}

// ── Boolean three-valued logic ──────────────────────────────────

fn truthy(v: &Value) -> Option<bool> {
    match v {
        Value::Defined(Bson::Boolean(b)) => Some(*b),
        _ => None,
    }
}

pub(crate) fn and3(l: Option<bool>, r: Option<bool>) -> Value {
    match (l, r) {
        (Some(false), _) | (_, Some(false)) => Value::Defined(Bson::Boolean(false)),
        (Some(true), Some(true)) => Value::Defined(Bson::Boolean(true)),
        _ => Value::Undefined,
    }
}

pub(crate) fn or3(l: Option<bool>, r: Option<bool>) -> Value {
    match (l, r) {
        (Some(true), _) | (_, Some(true)) => Value::Defined(Bson::Boolean(true)),
        (Some(false), Some(false)) => Value::Defined(Bson::Boolean(false)),
        _ => Value::Undefined,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use bson::{bson, doc};
    use std::hash::RandomState;

    /// Evaluate `expr` against a single binding `c -> doc`.
    fn eval_with(expr: &Expression, alias: &str, doc: &Bson) -> Value {
        let params = Document::new();
        let binds = [(alias, doc)];
        let env = Env::new(&binds, &params, slate_ast::Dialect::Cosmos);
        eval(expr, &env).unwrap()
    }

    fn parse_expr(src: &str) -> Expression {
        // Reuse the full query parser to get a scalar expression.
        let q = slate_sql::parse(&format!("SELECT VALUE {src} FROM c")).unwrap();
        let slate_ast::SelectClause::Value(e) = q.select else {
            panic!("expected SELECT VALUE")
        };
        e
    }

    #[test]
    fn literal_arithmetic() {
        let v = eval_with(&parse_expr("1 + 2 * 3"), "c", &bson!({}));
        assert_eq!(v, Value::defined(7_i64));
    }

    #[test]
    fn division_is_double() {
        let v = eval_with(&parse_expr("7 / 2"), "c", &bson!({}));
        assert_eq!(v, Value::defined(3.5));
    }

    #[test]
    fn division_by_zero_is_undefined() {
        let v = eval_with(&parse_expr("1 / 0"), "c", &bson!({}));
        assert!(v.is_undefined());
    }

    #[test]
    fn path_access() {
        let doc = bson!({ "address": { "city": "Austin" } });
        let v = eval_with(&parse_expr("c.address.city"), "c", &doc);
        assert_eq!(v, Value::defined("Austin"));
    }

    #[test]
    fn missing_path_is_undefined() {
        let doc = bson!({ "a": 1 });
        let v = eval_with(&parse_expr("c.a.b.c"), "c", &doc);
        assert!(v.is_undefined());
    }

    #[test]
    fn array_index_and_key() {
        let doc = bson!({ "tags": ["x", "y", "z"], "m": { "k": 9 } });
        assert_eq!(
            eval_with(&parse_expr("c.tags[1]"), "c", &doc),
            Value::defined("y")
        );
        // `9` is stored as Int32 in the document and returned verbatim.
        assert_eq!(
            eval_with(&parse_expr(r#"c.m["k"]"#), "c", &doc),
            Value::defined(9_i32)
        );
        assert!(eval_with(&parse_expr("c.tags[10]"), "c", &doc).is_undefined());
    }

    #[test]
    fn comparison_with_coercion() {
        let doc = bson!({ "age": 30_i32 });
        assert_eq!(
            eval_with(&parse_expr("c.age > 21"), "c", &doc),
            Value::defined(true)
        );
        assert_eq!(
            eval_with(&parse_expr("c.age >= 30"), "c", &doc),
            Value::defined(true)
        );
        assert_eq!(
            eval_with(&parse_expr("c.age < 10"), "c", &doc),
            Value::defined(false)
        );
    }

    #[test]
    fn comparison_incomparable_is_undefined() {
        let doc = bson!({ "name": "ada" });
        // string vs number → not order-comparable
        assert!(eval_with(&parse_expr("c.name > 5"), "c", &doc).is_undefined());
    }

    #[test]
    fn and_short_circuits_on_false() {
        let doc = bson!({ "a": false });
        // c.missing > 5 would be undefined, but false AND _ = false
        let v = eval_with(&parse_expr("c.a AND c.missing > 5"), "c", &doc);
        assert_eq!(v, Value::defined(false));
    }

    #[test]
    fn object_literal_omits_undefined_fields() {
        let doc = bson!({ "name": "ada" });
        let v = eval_with(&parse_expr(r#"{ "n": c.name, "x": c.missing }"#), "c", &doc);
        assert_eq!(v, Value::defined(bson!({ "n": "ada" })));
    }

    #[test]
    fn negation() {
        let doc = bson!({ "n": 5 });
        assert_eq!(
            eval_with(&parse_expr("-c.n"), "c", &doc),
            Value::defined(-5_i64)
        );
    }

    /// `i64::MIN % -1` overflows in Rust; SQL `%` must return the exact
    /// result, 0, not panic (#86). Run as a debug test so a panic fails it.
    #[test]
    fn integer_mod_does_not_overflow() {
        let doc = bson!({ "min": i64::MIN });
        let eval_src = |src: &str| eval_with(&parse_expr(src), "c", &doc);
        assert_eq!(eval_src("c.min % -1"), Value::defined(0_i64));
        assert_eq!(
            eval_src("(-9223372036854775807 - 1) % -1"),
            Value::defined(0_i64)
        );
        assert_eq!(eval_src("c.min % 1"), Value::defined(0_i64));
        assert_eq!(eval_src("c.min % 10"), Value::defined(-8_i64));
        assert_eq!(eval_src("7 % -1"), Value::defined(0_i64));
        assert_eq!(eval_src("-7 % 3"), Value::defined(-1_i64));
        assert!(eval_src("7 % 0").is_undefined());
        assert!(eval_src("c.min % 0").is_undefined());
    }

    /// `-i64::MIN` overflows; undefined, like integer `+`/`-`/`*` overflow.
    #[test]
    fn integer_negation_overflow_is_undefined() {
        let doc = bson!({ "min": i64::MIN, "max": i64::MAX });
        let eval_src = |src: &str| eval_with(&parse_expr(src), "c", &doc);
        assert!(eval_src("-c.min").is_undefined());
        assert!(eval_src("-(-9223372036854775807 - 1)").is_undefined());
        assert_eq!(eval_src("-c.max"), Value::defined(-i64::MAX));
    }

    // ── order_bson: a total order, NaN lowest among numbers (#67) ──

    /// A mixed set covering every number shape that can tie or misorder:
    /// two NaN bit patterns (incl. a negative NaN), a decimal NaN, signed
    /// zeros at three widths, both infinities, the same value as Int32 /
    /// Int64 / Double / Decimal128, i64 extremes, and one value from each
    /// other scalar domain plus the non-scalar ones.
    fn mixed_values() -> Vec<Bson> {
        let dec = |s: &str| Bson::Decimal128(s.parse().unwrap());
        vec![
            Bson::Double(f64::NAN),
            Bson::Double(-f64::NAN),
            Bson::Double(f64::from_bits(0x7ff8_0000_0000_0001)),
            dec("NaN"),
            Bson::Double(f64::NEG_INFINITY),
            Bson::Double(-1e300),
            Bson::Int64(i64::MIN),
            Bson::Int32(-1),
            Bson::Double(-0.0),
            Bson::Double(0.0),
            Bson::Int32(0),
            Bson::Int64(0),
            Bson::Int32(1),
            Bson::Int64(1),
            Bson::Double(1.0),
            dec("1.0"),
            Bson::Double(1.5),
            Bson::Int64(i64::MAX),
            Bson::Double(f64::INFINITY),
            dec("Infinity"),
            Bson::Null,
            Bson::Boolean(false),
            Bson::Boolean(true),
            Bson::String(String::new()),
            Bson::String("a".into()),
            Bson::DateTime(bson::DateTime::from_millis(0)),
            Bson::DateTime(bson::DateTime::from_millis(1)),
            Bson::Array(vec![]),
            Bson::Document(Document::new()),
        ]
    }

    #[test]
    fn order_bson_is_a_total_order_over_mixed_values() {
        let vals = mixed_values();
        for a in &vals {
            // Reflexive.
            assert_eq!(order_bson(a, a), Ordering::Equal, "{a:?}");
            for b in &vals {
                // Antisymmetric: swapping the operands reverses the result.
                assert_eq!(order_bson(a, b), order_bson(b, a).reverse(), "{a:?} {b:?}");
                for c in &vals {
                    // Transitive, for both `<=` and `==`.
                    let (ab, bc, ac) = (order_bson(a, b), order_bson(b, c), order_bson(a, c));
                    if ab != Ordering::Greater && bc != Ordering::Greater {
                        assert_ne!(ac, Ordering::Greater, "{a:?} <= {b:?} <= {c:?}");
                    }
                    if ab == Ordering::Equal && bc == Ordering::Equal {
                        assert_eq!(ac, Ordering::Equal, "{a:?} == {b:?} == {c:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn order_bson_puts_nan_below_every_other_number() {
        let nan = Bson::Double(f64::NAN);
        assert_eq!(order_bson(&nan, &Bson::Double(-f64::NAN)), Ordering::Equal);
        assert_eq!(
            order_bson(&nan, &Bson::Decimal128("NaN".parse().unwrap())),
            Ordering::Equal
        );
        for v in [
            Bson::Double(f64::NEG_INFINITY),
            Bson::Int64(i64::MIN),
            Bson::Int32(0),
            Bson::Double(f64::INFINITY),
        ] {
            assert_eq!(order_bson(&nan, &v), Ordering::Less, "{v:?}");
            assert_eq!(order_bson(&v, &nan), Ordering::Greater, "{v:?}");
        }
        // Still a number: above null and booleans, below strings.
        assert_eq!(order_bson(&nan, &Bson::Null), Ordering::Greater);
        assert_eq!(order_bson(&nan, &Bson::Boolean(true)), Ordering::Greater);
        assert_eq!(
            order_bson(&nan, &Bson::String(String::new())),
            Ordering::Less
        );
        // Sorting a shuffled mix gives NaNs first, then -inf.
        let mut vals = [
            Bson::Int32(5),
            Bson::Double(f64::NAN),
            Bson::Double(f64::NEG_INFINITY),
            Bson::Int64(1),
            Bson::Double(f64::NAN),
        ];
        vals.sort_by(order_bson);
        let shown: Vec<String> = vals.iter().map(|v| format!("{v}")).collect();
        assert_eq!(shown, ["NaN", "NaN", "-inf", "1", "5"]);
    }

    // ── values_equal / group_values_equal: equality by value (#70) ──

    #[test]
    fn eq_compares_arrays_and_documents_by_value() {
        let doc = bson!({
            "a1": [1, 2],
            "a1f": [1.0, 2_i64],
            "a2": [2, 1],
            "a3": [1, 2, 3],
            "nested": [[1], { "a": 1 }],
            "d1": { "a": 1, "b": [2] },
            "d1r": { "b": [2.0], "a": 1 },
            "d2": { "a": 1 },
            "empty_a": [],
            "empty_d": {},
            "n": 1,
        });
        let eval_src = |src: &str| eval_with(&parse_expr(src), "c", &doc);
        for (src, want) in [
            ("c.a1 = c.a1f", true),
            ("c.a1 = [1, 2]", true),
            ("c.a1 = c.a2", false),
            ("c.a1 = c.a3", false),
            ("c.nested = [[1.0], { \"a\": 1 }]", true),
            ("c.nested = [[1], { \"a\": 2 }]", false),
            ("c.d1 = c.d1r", true),
            ("c.d1 = c.d2", false),
            ("c.d2 = { \"a\": 1 }", true),
            ("c.empty_a = []", true),
            ("c.empty_d = {}", true),
            ("c.empty_a = c.empty_d", false),
            ("c.a1 = c.n", false),
            ("c.d2 = c.n", false),
        ] {
            assert_eq!(eval_src(src), Value::defined(want), "{src}");
            let neq = src.replacen(" = ", " != ", 1);
            assert_eq!(eval_src(&neq), Value::defined(!want), "{neq}");
        }
        // Ordering comparisons on arrays and documents stay undefined.
        assert!(eval_src("c.a1 < c.a3").is_undefined());
        assert!(eval_src("c.d1 >= c.d2").is_undefined());
    }

    #[test]
    fn eq_compares_object_ids_and_other_bson_types_by_value() {
        let oid = |b: u8| Bson::ObjectId(bson::oid::ObjectId::from_bytes([b; 12]));
        let bin = |b: u8| {
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![b],
            })
        };
        assert!(values_equal(&oid(1), &oid(1), slate_ast::Dialect::Cosmos));
        assert!(!values_equal(&oid(1), &oid(2), slate_ast::Dialect::Cosmos));
        assert!(values_equal(&bin(1), &bin(1), slate_ast::Dialect::Cosmos));
        assert!(!values_equal(&bin(1), &bin(2), slate_ast::Dialect::Cosmos));
        assert!(!values_equal(&oid(1), &bin(1), slate_ast::Dialect::Cosmos));
        assert!(!values_equal(
            &oid(1),
            &Bson::String("x".into()),
            slate_ast::Dialect::Cosmos
        ));
        assert!(values_equal(
            &Bson::Array(vec![oid(1)]),
            &Bson::Array(vec![oid(1)]),
            slate_ast::Dialect::Cosmos
        ));
        // Still not order-comparable.
        assert_eq!(compare_values(&oid(1), &oid(1)), None);
    }

    #[test]
    fn eq_keeps_nan_unequal_inside_arrays() {
        let nans = Bson::Array(vec![Bson::Double(f64::NAN)]);
        assert!(!values_equal(&nans, &nans, slate_ast::Dialect::Cosmos));
    }

    #[test]
    fn group_equality_is_by_value() {
        fn d(b: impl Into<Bson>) -> Value {
            Value::defined(b)
        }
        let arr = |v: Vec<Bson>| Value::Defined(Bson::Array(v));
        // Distinct arrays, documents and ObjectIds are different groups.
        assert!(!group_values_equal(
            &arr(vec![Bson::Int32(1)]),
            &arr(vec![Bson::Int32(2)]),
            slate_ast::Dialect::Cosmos
        ));
        assert!(!group_values_equal(
            &Value::Defined(Bson::Document(doc! { "a": 1 })),
            &Value::Defined(Bson::Document(doc! { "a": 2 })),
            slate_ast::Dialect::Cosmos
        ));
        let oid = |b: u8| Value::Defined(Bson::ObjectId(bson::oid::ObjectId::from_bytes([b; 12])));
        assert!(!group_values_equal(
            &oid(1),
            &oid(2),
            slate_ast::Dialect::Cosmos
        ));
        assert!(group_values_equal(
            &oid(3),
            &oid(3),
            slate_ast::Dialect::Cosmos
        ));
        // Equal values group, numbers coercing at any depth.
        assert!(group_values_equal(
            &d(1_i32),
            &d(1.0),
            slate_ast::Dialect::Cosmos
        ));
        assert!(group_values_equal(
            &arr(vec![Bson::Int32(1)]),
            &arr(vec![Bson::Double(1.0)]),
            slate_ast::Dialect::Cosmos
        ));
        assert!(group_values_equal(
            &Value::Defined(Bson::Document(doc! { "a": 1, "b": 2 })),
            &Value::Defined(Bson::Document(doc! { "b": 2_i64, "a": 1.0 })),
            slate_ast::Dialect::Cosmos
        ));
        // NaN groups with NaN (unlike `=`), at any depth; undefined with undefined.
        assert!(group_values_equal(
            &d(f64::NAN),
            &d(-f64::NAN),
            slate_ast::Dialect::Cosmos
        ));
        assert!(group_values_equal(
            &arr(vec![Bson::Double(f64::NAN)]),
            &arr(vec![Bson::Double(f64::NAN)]),
            slate_ast::Dialect::Cosmos
        ));
        assert!(!group_values_equal(
            &d(f64::NAN),
            &d(0.0),
            slate_ast::Dialect::Cosmos
        ));
        assert!(group_values_equal(
            &Value::Undefined,
            &Value::Undefined,
            slate_ast::Dialect::Cosmos
        ));
        assert!(!group_values_equal(
            &Value::Undefined,
            &d(Bson::Null),
            slate_ast::Dialect::Cosmos
        ));
        // Different types never group.
        assert!(!group_values_equal(
            &d(1),
            &d("1"),
            slate_ast::Dialect::Cosmos
        ));
        assert!(!group_values_equal(
            &arr(vec![]),
            &Value::Defined(Bson::Document(doc! {})),
            slate_ast::Dialect::Cosmos
        ));
    }

    // ── hash_group_value: agrees with group_values_equal (#117) ──

    fn dec(s: &str) -> Bson {
        Bson::Decimal128(s.parse().unwrap())
    }

    /// A Decimal128 signalling NaN. It prints as "NaN", so it reads as an f64
    /// `NaN` and groups with every other `NaN`.
    fn snan_decimal() -> Bson {
        let mut bytes = [0_u8; 16];
        bytes[15] = 0x7e;
        Bson::Decimal128(bson::Decimal128::from_bytes(bytes))
    }

    /// One value of every BSON type, plus the representations that
    /// `group_values_equal` treats as equal: mixed numeric widths, `-0.0`,
    /// `NaN`s, Decimal128, reordered document keys, nested arrays/documents.
    pub(crate) fn group_hash_samples() -> Vec<Bson> {
        let oid = |b: u8| Bson::ObjectId(bson::oid::ObjectId::from_bytes([b; 12]));
        let bin = |sub: u8, b: u8| {
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::from(sub),
                bytes: vec![b],
            })
        };
        let re = |p: &str, o: &str| {
            Bson::RegularExpression(bson::Regex {
                pattern: bson::raw::CString::try_from(p).unwrap(),
                options: bson::raw::CString::try_from(o).unwrap(),
            })
        };
        let code_with_scope = |scope| {
            Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                code: "f()".into(),
                scope,
            })
        };
        vec![
            // Numbers: 1 in every width, then 1.5, 0 / -0, infinities, NaNs,
            // and i64s beyond f64's exact range (equal once read as f64).
            Bson::Int32(1),
            Bson::Int64(1),
            Bson::Double(1.0),
            dec("1"),
            dec("1.0"),
            dec("1.5"),
            dec("2.5"),
            dec("3.5"),
            Bson::Double(1.5),
            Bson::Int32(0),
            Bson::Double(0.0),
            Bson::Double(-0.0),
            dec("-0"),
            Bson::Double(f64::INFINITY),
            dec("Infinity"),
            Bson::Double(f64::NEG_INFINITY),
            Bson::Double(f64::NAN),
            Bson::Double(-f64::NAN),
            dec("NaN"),
            Bson::Int64(i64::MAX),
            Bson::Int64(i64::MAX - 1),
            Bson::Double(9.223_372_036_854_776e18),
            snan_decimal(),
            // Other scalars.
            Bson::String("1".into()),
            Bson::String("a".into()),
            Bson::String(String::new()),
            Bson::Boolean(true),
            Bson::Boolean(false),
            Bson::Null,
            Bson::DateTime(bson::DateTime::from_millis(1)),
            Bson::DateTime(bson::DateTime::from_millis(2)),
            // Arrays, nested, with mixed widths and NaN.
            Bson::Array(vec![]),
            bson!([1]),
            bson!([1.0]),
            bson!([1_i64, 2]),
            bson!([2, 1]),
            bson!([[1], { "a": 1 }]),
            bson!([[1.0], { "a": 1_i64 }]),
            Bson::Array(vec![Bson::Double(f64::NAN)]),
            Bson::Array(vec![Bson::Array(vec![dec("1")])]),
            // Documents, in either key order, nested.
            Bson::Document(doc! {}),
            bson!({ "x": 1 }),
            bson!({ "x": 1.0 }),
            bson!({ "x": 2 }),
            bson!({ "y": 1 }),
            bson!({ "a": 1, "b": [2] }),
            bson!({ "b": [2.0], "a": 1_i64 }),
            bson!({ "a": { "b": 1, "c": -0.0 } }),
            bson!({ "a": { "c": 0, "b": 1.0 } }),
            Bson::Document(doc! { "d": dec("1.5") }),
            Bson::Document(doc! { "d": 1.5 }),
            // Every other BSON type.
            oid(1),
            oid(2),
            bin(0, 1),
            bin(0, 2),
            bin(4, 1),
            Bson::Timestamp(bson::Timestamp {
                time: 1,
                increment: 2,
            }),
            Bson::Timestamp(bson::Timestamp {
                time: 2,
                increment: 1,
            }),
            re("a", "i"),
            re("a", "m"),
            re("b", ""),
            Bson::JavaScriptCode("f()".into()),
            Bson::JavaScriptCode("g()".into()),
            Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                code: "f()".into(),
                scope: doc! { "x": 1 },
            }),
            Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                code: "f()".into(),
                scope: doc! { "x": 2 },
            }),
            Bson::Symbol("s".into()),
            // A scope's numbers compare by type, unlike everywhere else, and
            // its zeros by value.
            code_with_scope(doc! { "x": 1_i64, "y": 2 }),
            code_with_scope(doc! { "x": 1, "y": 2 }),
            code_with_scope(doc! { "y": 2, "x": 1 }),
            code_with_scope(doc! { "x": 0.0, "y": [{ "a": -0.0 }] }),
            code_with_scope(doc! { "x": -0.0, "y": [{ "a": 0.0 }] }),
            code_with_scope(doc! { "x": Bson::Null }),
            code_with_scope(doc! { "x": Bson::MinKey }),
            db_pointer(b'a', 1),
            db_pointer(b'a', 2),
            db_pointer(b'b', 1),
            Bson::Undefined,
            Bson::MaxKey,
            Bson::MinKey,
        ]
    }

    /// One random key for every hash in these tests, so they can be compared.
    pub(crate) fn group_hash_keys() -> &'static RandomState {
        static KEYS: std::sync::OnceLock<RandomState> = std::sync::OnceLock::new();
        KEYS.get_or_init(RandomState::new)
    }

    fn group_hash_with<S: BuildHasher>(v: &Value, keys: &S) -> u64 {
        let mut h = keys.build_hasher();
        hash_group_value(v, slate_ast::Dialect::Cosmos, keys, &mut h);
        h.finish()
    }

    pub(crate) fn group_hash(v: &Value) -> u64 {
        group_hash_with(v, group_hash_keys())
    }

    /// Random keys that count the hashers built from them.
    #[derive(Default)]
    pub(crate) struct CountingKeys {
        keys: RandomState,
        pub(crate) built: std::cell::Cell<usize>,
    }

    impl BuildHasher for CountingKeys {
        type Hasher = std::hash::DefaultHasher;
        fn build_hasher(&self) -> Self::Hasher {
            self.built.set(self.built.get() + 1);
            self.keys.build_hasher()
        }
    }

    /// A value with document fields at every kind of nesting, and their number.
    pub(crate) fn nested_fields_sample() -> (Bson, usize) {
        let code = Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
            code: "f()".into(),
            scope: doc! { "x": { "y": 1 } },
        });
        (bson!({ "a": 1, "b": { "c": [{ "d": 2 }] }, "e": code }), 7)
    }

    /// #151: a document's fields are hashed with the caller's key. Hashed
    /// without one, documents can be built whose field hashes have equal sums,
    /// and a key on the outer hash can't tell those apart.
    #[test]
    fn group_hash_keys_every_document_field() {
        let (v, fields) = nested_fields_sample();
        let keys = CountingKeys::default();
        group_hash_with(&Value::Defined(v), &keys);
        // One more for the value itself.
        assert_eq!(keys.built.get(), fields + 1);
    }

    /// Different arrays must not feed the hasher the same bytes, or they collide
    /// under every key. These did while an array's length was written last.
    #[test]
    fn group_hash_tells_apart_arrays_with_shifted_boundaries() {
        // Little-endian, so the last byte is the top one.
        let date = bson::DateTime::from_millis(i64::from_le_bytes([0, 0, 0, 0, 0, 0, 0, 2]));
        let long = [
            bson!([1, 2]),
            bson!("T"),
            bson!(3),
            bson!(4),
            bson!(date),
            bson!("Z"),
        ];
        let short = [bson!([1, 2, "\0\0\0\0\0\0\0\u{2}T", 3, 4]), bson!("\u{2}Z")];
        let a = Bson::Array(long.iter().chain(&short).cloned().collect());
        let b = Bson::Array(short.iter().chain(&long).cloned().collect());
        assert_ne!(
            group_hash(&Value::Defined(a)),
            group_hash(&Value::Defined(b))
        );
    }

    /// A DBPointer. `bson::DbPointer` has no public constructor, so decode one
    /// from hand-built bytes: `{p: DBPointer("<ns>", ObjectId(<id> × 12))}`.
    fn db_pointer(ns: u8, id: u8) -> Bson {
        let mut bytes = vec![0, 0, 0, 0, 0x0C, b'p', 0, 2, 0, 0, 0, ns, 0];
        bytes.extend([id; 12]);
        bytes.push(0);
        bytes[0] = bytes.len() as u8;
        let doc: Document = bson::deserialize_from_slice(&bytes).unwrap();
        doc.get("p").unwrap().clone()
    }

    /// The invariant: values equal under `group_values_equal` hash equal.
    #[test]
    fn group_hash_agrees_with_group_equality() {
        let mut vals: Vec<Value> = group_hash_samples()
            .into_iter()
            .map(Value::Defined)
            .collect();
        vals.push(Value::Undefined);
        let mut equal_pairs = 0;
        for a in &vals {
            for b in &vals {
                if group_values_equal(a, b, slate_ast::Dialect::Cosmos) {
                    equal_pairs += 1;
                    assert_eq!(group_hash(a), group_hash(b), "{a:?} == {b:?}");
                }
            }
        }
        // The samples hold many equal-but-different representations; make sure
        // the loop actually exercised them, not just reflexive pairs.
        assert!(equal_pairs > vals.len() + 40, "{equal_pairs}");
    }

    /// Spot-check the pairs the invariant hinges on, so a regression in
    /// `group_values_equal` itself can't make the loop above vacuous.
    #[test]
    fn group_hash_merges_equal_representations() {
        let d = Value::Defined;
        for (a, b) in [
            (Bson::Int32(1), Bson::Double(1.0)),
            (Bson::Int64(1), dec("1")),
            (dec("1.0"), Bson::Int32(1)),
            (Bson::Double(-0.0), Bson::Int32(0)),
            (dec("-0"), Bson::Double(0.0)),
            (Bson::Double(f64::NAN), dec("NaN")),
            (snan_decimal(), Bson::Double(f64::NAN)),
            (Bson::Double(-f64::NAN), Bson::Double(f64::NAN)),
            (bson!([1]), bson!([1.0])),
            (bson!({ "x": 1 }), bson!({ "x": 1.0 })),
            (
                bson!({ "a": 1, "b": [2] }),
                bson!({ "b": [2.0], "a": 1_i64 }),
            ),
            (Bson::Array(vec![dec("1")]), bson!([1])),
        ] {
            assert!(
                group_values_equal(&d(a.clone()), &d(b.clone()), slate_ast::Dialect::Cosmos),
                "{a:?} {b:?}"
            );
            assert_eq!(group_hash(&d(a)), group_hash(&d(b)));
        }
    }

    /// Different values get different hashes. A random 64-bit match is too rare
    /// to see, so a failure means the hash leaves out part of some value, and
    /// that values can be chosen to collide whatever the key.
    #[test]
    fn group_hash_separates_different_values() {
        let mut vals: Vec<Value> = group_hash_samples()
            .into_iter()
            .map(Value::Defined)
            .collect();
        vals.push(Value::Undefined);
        for (i, a) in vals.iter().enumerate() {
            for b in &vals[i + 1..] {
                if !group_values_equal(a, b, slate_ast::Dialect::Cosmos) {
                    assert_ne!(group_hash(a), group_hash(b), "{a:?} vs {b:?}");
                }
            }
        }
    }

    /// `WHERE` comparisons keep NaN incomparable: the ordering rule above must
    /// not leak into `compare_values` or the binary operators.
    #[test]
    fn where_comparisons_with_nan_are_unchanged() {
        let nan = Bson::Double(f64::NAN);
        assert_eq!(compare_values(&nan, &nan), None);
        assert_eq!(compare_values(&nan, &Bson::Int32(1)), None);
        assert_eq!(compare_bson(&nan, &Bson::Double(f64::NEG_INFINITY)), None);
        let doc = bson!({ "n": f64::NAN, "one": 1 });
        for (src, want) in [
            ("c.n = c.n", Value::defined(false)),
            ("c.n != c.n", Value::defined(true)),
            ("c.n = c.one", Value::defined(false)),
            ("c.n != c.one", Value::defined(true)),
            ("c.n < c.one", Value::Undefined),
            ("c.n <= c.one", Value::Undefined),
            ("c.n > c.one", Value::Undefined),
            ("c.n >= c.n", Value::Undefined),
        ] {
            assert_eq!(eval_with(&parse_expr(src), "c", &doc), want, "{src}");
        }
    }
}
