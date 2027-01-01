//! Applying an `UPDATE`'s assignments to a document.
//!
//! [`apply_assignments`] first tries the [`inplace`] byte-edit fast path, which
//! evaluates each assignment's right-hand [`Expression`](slate_ast::Expression)
//! over the raw bytes and splices the result into the document for the simple
//! shapes (single-segment paths writing a scalar/undefined, plus `$push`/`$pop`
//! on the field's own array). Anything it can't handle — dotted paths, whole
//! document/array values, `$lpush`, a repeated target field, supplied query
//! params — falls back to [`rebuild`].
//!
//! [`rebuild`] is the naive strategy: decode the document, evaluate each
//! assignment's right-hand side against the *original* document (so assignments
//! don't observe each other — matching the Mongo operators, whose operands never
//! reference sibling assignments), set or remove the target path, and
//! re-serialize. A value that evaluates to *undefined* removes the field. Both
//! paths return `None` when nothing changed, so the write node can drop an
//! untouched row, and produce byte-identical output (pinned by
//! `inplace_matches_rebuild`).
//!
//! **Type mismatches.** The functions `$inc`/`$push`/`$lpush`/`$pop` desugar to
//! return *undefined* on a stored value of the wrong type, as every SQL function
//! does. Each [`Assignment`] carries its [`UpdateOp`], so both paths can tell that
//! apart from a removal: an undefined result from one of those operators over a
//! present value is an [`ApplyError::TypeMismatch`]. So is a dotted path through
//! anything but a document or a missing field (a scalar, null, or an array —
//! array-element paths aren't supported yet), except that `$unset` through a
//! scalar is a no-op, as in MongoDB. `$rename` from a missing
//! field changes nothing. The error fails the whole document before anything is written.
//!
//! **Overflow.** `$inc` on a stored integer yields *undefined* only when the
//! sum overflows an Int64 (its amount is always a number: `translate` refuses
//! any other), so that is an [`ApplyError::NumericOverflow`], raised the same
//! way and leaving the document unchanged (#62).

mod inplace;

use bson::raw::RawDocument;
use bson::spec::ElementType;
use bson::{Bson, Document, RawDocumentBuf};
use slate_ast::{Assignment, Dialect, UpdateOp};

use crate::error::{ApplyError, EvalError, NumericOverflow, TypeMismatch, bson_type_name};
use crate::eval::{Env, eval};
use crate::value::Value;

/// The result of applying an update to one document.
pub type ApplyResult<T> = std::result::Result<T, ApplyError>;

fn bson_err(e: impl std::fmt::Display) -> ApplyError {
    ApplyError::Eval(EvalError {
        message: format!("update apply: {e}"),
    })
}

/// Apply `assignments` to `old`, evaluating each right-hand side against the
/// original document bound to `alias` under the query's `dialect` (which
/// decides how any value comparison in a right-hand side compares). Returns the
/// new document, or `None` if it is byte-identical to `old`.
///
/// An operator that meets a stored value of the wrong type (`$inc` on a string,
/// `$push` onto a non-array, a dotted path through a non-document) fails the
/// whole document with [`ApplyError::TypeMismatch`]: nothing is returned to
/// write, so one document is all or nothing.
///
/// Tries the in-place byte path first and falls back to a full rebuild for the
/// shapes it doesn't handle; the two are semantically identical (and produce the
/// same bytes), so the choice is purely a performance one.
pub fn apply_assignments(
    old: &RawDocument,
    alias: &str,
    assignments: &[Assignment],
    params: &Document,
    dialect: Dialect,
) -> ApplyResult<Option<RawDocumentBuf>> {
    match inplace::try_apply(old, alias, assignments, params, dialect)? {
        inplace::Outcome::Done(out) => Ok(out),
        inplace::Outcome::Fallback => rebuild(old, alias, assignments, params, dialect),
    }
}

/// Whether `op` desugars to a function that returns *undefined* when the stored
/// value has the wrong type. For these, an undefined result over a *present*
/// value is a type mismatch, not a removal. (Over a missing value only `$pop`
/// is undefined, and that is a no-op, as in MongoDB.)
pub(crate) fn checks_stored_type(op: UpdateOp) -> bool {
    matches!(
        op,
        UpdateOp::Inc | UpdateOp::Push | UpdateOp::LPush | UpdateOp::Pop
    )
}

/// The error for an operator in [`checks_stored_type`] yielding *undefined*
/// over a present value of type `found` at its full path: a numeric overflow
/// for `$inc` on an integer (the only way a numeric `$inc` is undefined), a
/// type mismatch otherwise.
pub(crate) fn undefined_over(assignment: &Assignment, found: ElementType) -> ApplyError {
    if assignment.op == UpdateOp::Inc && matches!(found, ElementType::Int32 | ElementType::Int64) {
        return ApplyError::NumericOverflow(NumericOverflow {
            operator: assignment.op,
            path: assignment.path.join("."),
            found: bson_type_name(found),
        });
    }
    mismatch(
        assignment,
        assignment.path.len().saturating_sub(1),
        bson_type_name(found),
    )
}

/// The error for `assignment` meeting a value of type `found` at the first
/// `depth + 1` segments of its path.
pub(crate) fn mismatch(assignment: &Assignment, depth: usize, found: &'static str) -> ApplyError {
    let end = (depth + 1).min(assignment.path.len());
    ApplyError::TypeMismatch(TypeMismatch {
        operator: assignment.op,
        path: assignment.path.join("."),
        field: assignment.path[..end].join("."),
        found,
    })
}

/// The naive apply: deserialize, mutate the owned document, re-serialize.
fn rebuild(
    old: &RawDocument,
    alias: &str,
    assignments: &[Assignment],
    params: &Document,
    dialect: Dialect,
) -> ApplyResult<Option<RawDocumentBuf>> {
    let original = slate_rawbson::to_document(old).map_err(bson_err)?;
    // One immutable copy for evaluating each RHS; the original is moved into the
    // mutable working copy. (The in-place path avoids both.)
    let mut doc = original.clone();
    let snapshot = Bson::Document(original);

    for assignment in assignments {
        let binds = [(alias, &snapshot)];
        let env = Env::new(&binds, params, dialect);
        let path = &assignment.path;
        let blocked = match eval(&assignment.value, &env)? {
            Value::Defined(value) => set_path(&mut doc, path, 0, value),
            // `$rename` from a missing field leaves the target alone.
            Value::Undefined if assignment.op == UpdateOp::RenameTarget => Ok(()),
            Value::Undefined => {
                if checks_stored_type(assignment.op)
                    && let Bson::Document(orig) = &snapshot
                    && let Some(found) = get_path(orig, path)
                {
                    return Err(undefined_over(assignment, found.element_type()));
                }
                // `$pop`, and `$rename` from, a path through a scalar or null
                // is an error in MongoDB (PathNotViable); `$unset` through
                // one is a no-op.
                let through_scalars =
                    matches!(assignment.op, UpdateOp::Pop | UpdateOp::RenameSource);
                remove_path(&mut doc, path, 0, through_scalars)
            }
        };
        if let Err(Blocked { depth, found }) = blocked {
            return Err(mismatch(assignment, depth, found));
        }
    }

    // Unchanged → `None` so the write node drops the row.
    if matches!(&snapshot, Bson::Document(orig) if *orig == doc) {
        return Ok(None);
    }
    Ok(Some(
        bson::serialize_to_raw_document_buf(&doc).map_err(bson_err)?,
    ))
}

/// A dotted path ran into a value it can't go through: the segment at `depth`
/// holds a `found` instead of a document.
struct Blocked {
    depth: usize,
    found: &'static str,
}

/// Set `value` at the dotted `path` (from segment `depth` on), creating missing
/// intermediate documents. An intermediate that exists but isn't a document —
/// a scalar, null, or an array — is [`Blocked`]: replacing it would lose data,
/// and paths into arrays aren't supported yet.
fn set_path(doc: &mut Document, path: &[String], depth: usize, value: Bson) -> Result<(), Blocked> {
    match &path[depth.min(path.len())..] {
        [] => Ok(()),
        [key] => {
            doc.insert(key.as_str(), value);
            Ok(())
        }
        [key, ..] => match doc.get_mut(key) {
            Some(Bson::Document(child)) => set_path(child, path, depth + 1, value),
            Some(other) => Err(Blocked {
                depth,
                found: bson_type_name(other.element_type()),
            }),
            None => {
                let mut child = Document::new();
                set_path(&mut child, path, depth + 1, value)?;
                doc.insert(key.as_str(), Bson::Document(child));
                Ok(())
            }
        },
    }
}

/// Remove the leaf of the dotted `path` (from segment `depth` on). A missing
/// segment is a no-op; one through an array is [`Blocked`] until paths into
/// arrays are supported. One through a scalar or null is a no-op (`$unset`, as
/// in MongoDB) unless `block_scalars` is set (`$pop` and a `$rename` source,
/// which MongoDB rejects).
fn remove_path(
    doc: &mut Document,
    path: &[String],
    depth: usize,
    block_scalars: bool,
) -> Result<(), Blocked> {
    match &path[depth.min(path.len())..] {
        [] => Ok(()),
        [key] => {
            doc.remove(key);
            Ok(())
        }
        [key, ..] => match doc.get_mut(key) {
            Some(Bson::Document(child)) => remove_path(child, path, depth + 1, block_scalars),
            Some(other @ Bson::Array(_)) => Err(Blocked {
                depth,
                found: bson_type_name(other.element_type()),
            }),
            Some(other) if block_scalars => Err(Blocked {
                depth,
                found: bson_type_name(other.element_type()),
            }),
            _ => Ok(()),
        },
    }
}

/// The value at the dotted `path`, walking documents only (an array or scalar
/// along the way means "not there").
fn get_path<'a>(doc: &'a Document, path: &[String]) -> Option<&'a Bson> {
    let (last, parents) = path.split_last()?;
    let mut cur = doc;
    for key in parents {
        match cur.get(key) {
            Some(Bson::Document(child)) => cur = child,
            _ => return None,
        }
    }
    cur.get(last)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{doc, rawdoc};
    use slate_ast::Expression;

    fn apply(old: bson::RawDocumentBuf, assignments: &[Assignment]) -> Option<Document> {
        apply_assignments(
            &old,
            "c",
            assignments,
            &Document::new(),
            slate_ast::Dialect::Cosmos,
        )
        .unwrap()
        .map(|raw| bson::deserialize_from_slice(raw.as_bytes()).unwrap())
    }

    fn set(path: &str, value: Bson) -> Assignment {
        Assignment {
            path: path.split('.').map(String::from).collect(),
            value: slate_ast::Expression::Value(value),
            op: UpdateOp::Set,
        }
    }

    #[test]
    fn sets_and_removes_fields() {
        let old = rawdoc! { "_id": "1", "a": 1, "b": 2 };
        let got = apply(
            old,
            &[
                set("a", Bson::Int32(9)),
                Assignment {
                    path: vec!["b".into()],
                    value: slate_ast::Expression::Identifier("undefined".into()),
                    op: UpdateOp::Unset,
                },
            ],
        );
        assert_eq!(got, Some(doc! { "_id": "1", "a": 9 }));
    }

    #[test]
    fn inc_references_current_value() {
        // `n = c.n + 1`
        let old = rawdoc! { "_id": "1", "n": 41 };
        let inc = Assignment {
            path: vec!["n".into()],
            value: slate_ast::Expression::Binary {
                op: slate_ast::BinOp::Add,
                lhs: Box::new(slate_ast::Expression::Member {
                    base: Box::new(slate_ast::Expression::Identifier("c".into())),
                    field: "n".into(),
                }),
                rhs: Box::new(slate_ast::Expression::Value(Bson::Int32(1))),
            },
            op: UpdateOp::Set,
        };
        // `Int + Int` stays integer but normalizes to Int64 (Cosmos number model).
        assert_eq!(apply(old, &[inc]), Some(doc! { "_id": "1", "n": 42_i64 }));
    }

    #[test]
    fn nested_path_creates_intermediate() {
        let old = rawdoc! { "_id": "1" };
        assert_eq!(
            apply(old, &[set("a.b", Bson::Int32(5))]),
            Some(doc! { "_id": "1", "a": { "b": 5 } })
        );
    }

    #[test]
    fn unchanged_returns_none() {
        let old = rawdoc! { "_id": "1", "a": 1 };
        assert_eq!(apply(old, &[set("a", Bson::Int32(1))]), None);
    }

    // ── In-place vs rebuild differential ──────────────────────────────────────
    //
    // The strongest guard: wherever the in-place path claims to handle a case,
    // its bytes must equal the rebuild's. Builders below mirror the exact
    // expression shapes `slate_query::translate` emits for each Mongo operator.

    fn split(field: &str) -> Vec<String> {
        field.split('.').map(String::from).collect()
    }

    /// `c.a.b` for the dotted `field`.
    fn path_ref(field: &str) -> Expression {
        field
            .split('.')
            .fold(Expression::Identifier("c".into()), |base, part| {
                Expression::Member {
                    base: Box::new(base),
                    field: part.into(),
                }
            })
    }

    fn unset(field: &str) -> Assignment {
        Assignment {
            path: split(field),
            value: Expression::Identifier("undefined".into()),
            op: UpdateOp::Unset,
        }
    }

    fn inc(field: &str, delta: Bson) -> Assignment {
        Assignment {
            path: split(field),
            value: Expression::Function {
                name: "inc".into(),
                args: vec![path_ref(field), Expression::Value(delta)],
            },
            op: UpdateOp::Inc,
        }
    }

    fn array_fn(name: &str, op: UpdateOp, field: &str, args_tail: Vec<Expression>) -> Assignment {
        let mut args = vec![path_ref(field)];
        args.extend(args_tail);
        Assignment {
            path: split(field),
            value: Expression::Function {
                name: name.into(),
                args,
            },
            op,
        }
    }

    fn push(field: &str, v: Bson) -> Assignment {
        array_fn("rpush", UpdateOp::Push, field, vec![Expression::Value(v)])
    }

    fn lpush(field: &str, v: Bson) -> Assignment {
        array_fn("lpush", UpdateOp::LPush, field, vec![Expression::Value(v)])
    }

    fn pop(field: &str) -> Assignment {
        array_fn("pop", UpdateOp::Pop, field, vec![])
    }

    /// `$pop: -1`.
    fn lpop(field: &str) -> Assignment {
        array_fn("lpop", UpdateOp::Pop, field, vec![])
    }

    /// `$rename: { from: to }` desugars to set-new-from-old then unset-old.
    fn rename(from: &str, to: &str) -> Vec<Assignment> {
        vec![
            Assignment {
                path: split(to),
                value: path_ref(from),
                op: UpdateOp::RenameTarget,
            },
            Assignment {
                path: split(from),
                value: Expression::Identifier("undefined".into()),
                op: UpdateOp::RenameSource,
            },
        ]
    }

    /// A document whose `tags` holds `n` elements, for the sizes where element
    /// keys change length.
    fn long_tags(n: i32) -> RawDocumentBuf {
        let tags: Vec<Bson> = (0..n).map(Bson::Int32).collect();
        RawDocumentBuf::try_from(&doc! { "_id": "1", "tags": tags, "k": "v" }).unwrap()
    }

    fn corpus_docs() -> Vec<bson::RawDocumentBuf> {
        let oid = bson::oid::ObjectId::from_bytes([7; 12]);
        let dt = bson::DateTime::from_millis(1_700_000_000_000);
        vec![
            rawdoc! {},
            rawdoc! { "_id": "1" },
            rawdoc! { "_id": "1", "a": 1_i32, "b": 2_i32 },
            rawdoc! { "_id": "1", "name": "Al", "n": 41_i64, "score": 1.5_f64 },
            rawdoc! { "_id": "1", "n": i32::MAX, "name": "x" },
            rawdoc! { "_id": "1", "tags": ["a", "b", "c"], "k": "v" },
            rawdoc! { "_id": "1", "tags": [1_i32, 2_i32], "n": 9_i32 },
            rawdoc! { "_id": "1", "tags": [] },
            rawdoc! { "_id": "1", "tags": ["only"], "k": "v" },
            long_tags(10),
            long_tags(11),
            long_tags(12),
            long_tags(101),
            rawdoc! { "_id": "1", "flag": true, "when": dt, "oid": oid },
            rawdoc! { "_id": "1", "a": { "b": { "c": 1_i32 } }, "z": "keep" },
        ]
    }

    fn corpus_updates() -> Vec<Vec<Assignment>> {
        vec![
            // $set scalars: same width, widen, retype, null, create.
            vec![set("a", Bson::Int32(7))],
            vec![set("a", Bson::Int64(7))],
            vec![set("a", Bson::Double(2.5))],
            vec![set("a", Bson::String("hello world".into()))],
            vec![set("name", Bson::String("Q".into()))],
            vec![set("a", Bson::Null)],
            vec![set("fresh", Bson::Int32(5))],
            vec![set("when", Bson::DateTime(bson::DateTime::from_millis(42)))],
            // $unset present / absent.
            vec![unset("a")],
            vec![unset("name")],
            vec![unset("missing")],
            // $inc: same type, widen, double, overflow, create.
            vec![inc("n", Bson::Int32(1))],
            vec![inc("n", Bson::Int64(1))],
            vec![inc("score", Bson::Double(0.5))],
            vec![inc("counter", Bson::Int32(3))],
            // $push: existing array, create, non-array → type mismatch.
            vec![push("tags", Bson::Int32(99))],
            vec![push("tags", Bson::String("z".into()))],
            vec![push("fresh", Bson::Int32(1))],
            vec![push("name", Bson::Int32(1))],
            // $pop: array, empty, non-array → type mismatch, missing → no-op.
            vec![pop("tags")],
            vec![pop("name")],
            vec![pop("missing")],
            vec![lpop("tags")],
            vec![lpop("name")],
            vec![lpop("missing")],
            vec![lpop("tags"), set("k", Bson::Int32(1))],
            // Fallbacks: dotted path, whole-doc value, $lpush, $rename, dup field.
            vec![set("a.b.c", Bson::Int32(2))],
            vec![set("a", Bson::Document(doc! { "x": 1_i32 }))],
            vec![lpush("tags", Bson::Int32(0))],
            rename("name", "label"),
            vec![set("a", Bson::Int32(2)), set("a", Bson::Int32(3))],
            // Type mismatches: $inc on a string, $lpush onto a non-array,
            // $rename from a missing field, and a mismatch after a good write.
            vec![inc("name", Bson::Int32(1))],
            vec![inc("flag", Bson::Int32(1))],
            vec![lpush("name", Bson::Int32(1))],
            rename("missing", "name"),
            vec![set("k", Bson::Int32(1)), inc("name", Bson::Int32(1))],
            // Multi-assignment.
            vec![
                inc("n", Bson::Int32(5)),
                set("name", Bson::String("done".into())),
                unset("a"),
            ],
        ]
    }

    #[test]
    fn inplace_matches_rebuild() {
        let params = Document::new();
        let mut handled = 0usize;
        let mut errored = 0usize;
        for old in corpus_docs() {
            for update in corpus_updates() {
                let rebuilt = rebuild(&old, "c", &update, &params, slate_ast::Dialect::Cosmos);
                match inplace::try_apply(&old, "c", &update, &params, slate_ast::Dialect::Cosmos) {
                    Ok(inplace::Outcome::Done(got)) => {
                        handled += 1;
                        let rebuilt = rebuilt.unwrap_or_else(|e| {
                            panic!("rebuild errored ({e}) where in-place succeeded: {update:?} on {old:?}")
                        });
                        let got_bytes = got.as_ref().map(|b| b.as_bytes());
                        let want_bytes = rebuilt.as_ref().map(|b| b.as_bytes());
                        assert_eq!(
                            got_bytes, want_bytes,
                            "in-place != rebuild for update {update:?} on {old:?}"
                        );
                    }
                    // Both paths must reject the same document the same way.
                    Err(e) => {
                        errored += 1;
                        assert_eq!(
                            Err(e),
                            rebuilt,
                            "in-place error != rebuild for update {update:?} on {old:?}"
                        );
                    }
                    // Fallback: the rebuild is the sole path; nothing to compare.
                    Ok(inplace::Outcome::Fallback) => {}
                }
            }
        }
        assert!(
            errored > 5,
            "expected in-place type mismatches, got {errored}"
        );
        // Guard against the differential passing vacuously by always falling back.
        assert!(handled > 50, "expected many in-place cases, got {handled}");
    }

    #[test]
    fn expected_shapes_take_inplace_path() {
        let params = Document::new();
        let doc = rawdoc! { "_id": "1", "n": 1_i32, "name": "x", "tags": [1_i32, 2_i32] };
        let inplace = |a: Vec<Assignment>| {
            matches!(
                inplace::try_apply(&doc, "c", &a, &params, slate_ast::Dialect::Cosmos).unwrap(),
                inplace::Outcome::Done(_)
            )
        };
        assert!(inplace(vec![set("n", Bson::Int32(9))]), "$set scalar");
        assert!(inplace(vec![set("fresh", Bson::Int32(9))]), "create field");
        assert!(inplace(vec![inc("n", Bson::Int32(1))]), "$inc");
        assert!(inplace(vec![unset("name")]), "$unset");
        assert!(inplace(vec![push("tags", Bson::Int32(3))]), "$push array");
        assert!(inplace(vec![pop("tags")]), "$pop array");
        assert!(inplace(vec![lpop("tags")]), "$pop -1 array");
    }

    #[test]
    fn expected_shapes_fall_back() {
        let params = Document::new();
        let doc = rawdoc! { "_id": "1", "a": { "b": 1_i32 }, "tags": [1_i32], "name": "x" };
        let falls_back = |a: Vec<Assignment>| {
            matches!(
                inplace::try_apply(&doc, "c", &a, &params, slate_ast::Dialect::Cosmos).unwrap(),
                inplace::Outcome::Fallback
            )
        };
        assert!(falls_back(vec![set("a.b", Bson::Int32(2))]), "dotted path");
        assert!(
            falls_back(vec![set("a", Bson::Document(doc! { "x": 1_i32 }))]),
            "whole-doc value"
        );
        assert!(falls_back(vec![lpush("tags", Bson::Int32(0))]), "$lpush");
        assert!(
            falls_back(vec![set("a", Bson::Int32(1)), set("a", Bson::Int32(2))]),
            "duplicate field"
        );
    }

    // ── Type mismatches (#19, #30) ────────────────────────────────────────────
    //
    // One test per row of the MongoDB behaviour tables in #19 and #30. Each
    // single-segment case runs on both paths and checks the in-place path really
    // handled it (no fallback); a dotted path always takes the rebuild.

    type Applied = ApplyResult<Option<Document>>;

    fn decode(r: ApplyResult<Option<RawDocumentBuf>>) -> Applied {
        r.map(|o| o.map(|raw| bson::deserialize_from_slice(raw.as_bytes()).unwrap()))
    }

    /// The rebuild's result.
    fn via_rebuild(old: &RawDocumentBuf, a: &[Assignment]) -> Applied {
        decode(rebuild(
            old,
            "c",
            a,
            &Document::new(),
            slate_ast::Dialect::Cosmos,
        ))
    }

    /// The in-place path's result; panics if it falls back.
    fn via_inplace(old: &RawDocumentBuf, a: &[Assignment]) -> Applied {
        match inplace::try_apply(old, "c", a, &Document::new(), slate_ast::Dialect::Cosmos) {
            Ok(inplace::Outcome::Done(out)) => decode(Ok(out)),
            Ok(inplace::Outcome::Fallback) => panic!("{a:?} fell back"),
            Err(e) => Err(e),
        }
    }

    /// Both paths give `want`.
    fn on_both(old: RawDocumentBuf, a: &[Assignment], want: Applied) {
        assert_eq!(via_inplace(&old, a), want, "in-place: {a:?}");
        assert_eq!(via_rebuild(&old, a), want, "rebuild: {a:?}");
    }

    fn type_mismatch(op: UpdateOp, path: &str, field: &str, found: &'static str) -> Applied {
        Err(ApplyError::TypeMismatch(TypeMismatch {
            operator: op,
            path: path.into(),
            field: field.into(),
            found,
        }))
    }

    fn scalars() -> RawDocumentBuf {
        rawdoc! { "_id": "1", "s": "text", "z": null, "b": true, "n": 5_i32, "tags": ["p", "q"] }
    }

    #[test]
    fn inc_on_a_non_number_errors() {
        for (field, found) in [
            ("s", "string"),
            ("z", "null"),
            ("b", "bool"),
            ("tags", "array"),
        ] {
            on_both(
                scalars(),
                &[inc(field, Bson::Int32(1))],
                type_mismatch(UpdateOp::Inc, field, field, found),
            );
        }
    }

    #[test]
    fn inc_on_a_decimal128_errors() {
        // A known difference: MongoDB increments a Decimal128, `INC` can't.
        let d: bson::Decimal128 = "1.5".parse().unwrap();
        on_both(
            rawdoc! { "_id": "1", "d": d },
            &[inc("d", Bson::Int32(1))],
            type_mismatch(UpdateOp::Inc, "d", "d", "decimal"),
        );
    }

    #[test]
    fn inc_on_a_rare_type_errors() {
        // #116: these used to read as missing (regex and the rest also hid
        // every later field), so `INC` created the field instead of erroring.
        let regex = bson::Regex {
            pattern: "^a".to_string().try_into().unwrap(),
            options: "i".to_string().try_into().unwrap(),
        };
        let binary = bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: vec![1],
        };
        for (value, found) in [
            (Bson::Binary(binary), "binData"),
            (
                Bson::Timestamp(bson::Timestamp {
                    time: 1,
                    increment: 2,
                }),
                "timestamp",
            ),
            (Bson::RegularExpression(regex), "regex"),
            (Bson::JavaScriptCode("f()".into()), "javascript"),
            (Bson::Symbol("s".into()), "symbol"),
            (Bson::MinKey, "minKey"),
            (Bson::MaxKey, "maxKey"),
            (Bson::Undefined, "undefined"),
        ] {
            let old = RawDocumentBuf::try_from(&doc! { "_id": "1", "v": value }).unwrap();
            on_both(
                old,
                &[inc("v", Bson::Int32(1))],
                type_mismatch(UpdateOp::Inc, "v", "v", found),
            );
        }
    }

    #[test]
    fn inc_on_missing_creates_the_field() {
        on_both(
            rawdoc! { "_id": "1" },
            &[inc("n", Bson::Int32(2))],
            Ok(Some(doc! { "_id": "1", "n": 2_i32 })),
        );
    }

    #[test]
    fn push_on_a_non_array_errors() {
        for (field, found) in [("s", "string"), ("z", "null"), ("n", "int")] {
            on_both(
                scalars(),
                &[push(field, Bson::Int32(1))],
                type_mismatch(UpdateOp::Push, field, field, found),
            );
        }
    }

    #[test]
    fn lpush_on_a_non_array_errors() {
        // `$lpush` onto an array rebuilds, but a mismatch is caught in place.
        for (field, found) in [("s", "string"), ("z", "null")] {
            on_both(
                scalars(),
                &[lpush(field, Bson::Int32(1))],
                type_mismatch(UpdateOp::LPush, field, field, found),
            );
        }
    }

    #[test]
    fn push_on_missing_creates_an_array() {
        on_both(
            rawdoc! { "_id": "1" },
            &[push("t", Bson::Int32(1))],
            Ok(Some(doc! { "_id": "1", "t": [1_i32] })),
        );
        assert_eq!(
            via_rebuild(&rawdoc! { "_id": "1" }, &[lpush("t", Bson::Int32(1))]),
            Ok(Some(doc! { "_id": "1", "t": [1_i32] }))
        );
    }

    #[test]
    fn pop_on_a_non_array_errors() {
        for (field, found) in [("s", "string"), ("z", "null")] {
            for pop in [pop, lpop] {
                on_both(
                    scalars(),
                    &[pop(field)],
                    type_mismatch(UpdateOp::Pop, field, field, found),
                );
            }
        }
    }

    #[test]
    fn pop_on_missing_changes_nothing() {
        on_both(scalars(), &[pop("missing")], Ok(None));
        on_both(scalars(), &[lpop("missing")], Ok(None));
    }

    #[test]
    fn pop_removes_one_element_from_either_end() {
        let tags = |items: &[i32]| doc! { "_id": "1", "tags": items };
        type Case = (
            &'static [i32],
            Option<&'static [i32]>,
            Option<&'static [i32]>,
        );
        let cases: [Case; 4] = [
            // (stored, after $pop 1, after $pop -1); `None` is unchanged.
            (&[], None, None),
            (&[1], Some(&[]), Some(&[])),
            (&[1, 2], Some(&[1]), Some(&[2])),
            (&[1, 2, 3], Some(&[1, 2]), Some(&[2, 3])),
        ];
        for (stored, last, first) in cases {
            let old = RawDocumentBuf::try_from(&tags(stored)).unwrap();
            on_both(old.clone(), &[pop("tags")], Ok(last.map(tags)));
            on_both(old, &[lpop("tags")], Ok(first.map(tags)));
        }
        // A dotted path takes the rebuild.
        let old = rawdoc! { "_id": "1", "a": { "b": [1_i32, 2_i32] } };
        assert_eq!(
            via_rebuild(&old, &[lpop("a.b")]),
            Ok(Some(doc! { "_id": "1", "a": { "b": [2_i32] } }))
        );
    }

    #[test]
    fn rename_from_a_missing_field_keeps_the_target() {
        on_both(scalars(), &rename("missing", "s"), Ok(None));
        // Dotted source and target take the rebuild.
        let old = rawdoc! { "_id": "1", "a": { "b": 1_i32 } };
        assert_eq!(via_rebuild(&old, &rename("x.y", "a.b")), Ok(None));
    }

    #[test]
    fn rename_still_moves_a_present_field() {
        on_both(
            rawdoc! { "_id": "1", "a": 1_i32, "b": 2_i32 },
            &rename("a", "b"),
            Ok(Some(doc! { "_id": "1", "b": 1_i32 })),
        );
    }

    #[test]
    fn set_through_a_non_document_errors() {
        for (parent, found) in [("s", "string"), ("z", "null"), ("n", "int"), ("b", "bool")] {
            let path = format!("{parent}.x");
            assert_eq!(
                via_rebuild(&scalars(), &[set(&path, Bson::Int32(1))]),
                type_mismatch(UpdateOp::Set, &path, parent, found),
            );
        }
        // Deeper: the blocking field is named by its full prefix.
        let old = rawdoc! { "_id": "1", "a": { "b": "text" } };
        assert_eq!(
            via_rebuild(&old, &[set("a.b.c", Bson::Int32(1))]),
            type_mismatch(UpdateOp::Set, "a.b.c", "a.b", "string"),
        );
    }

    #[test]
    fn set_through_missing_creates_documents() {
        assert_eq!(
            via_rebuild(&scalars(), &[set("m.x.y", Bson::Int32(1))]),
            Ok(Some(
                doc! { "_id": "1", "s": "text", "z": null, "b": true, "n": 5_i32, "tags": ["p", "q"], "m": { "x": { "y": 1_i32 } } }
            ))
        );
    }

    #[test]
    fn paths_through_an_array_error() {
        for path in ["tags.0", "tags.4", "tags.x"] {
            assert_eq!(
                via_rebuild(&scalars(), &[set(path, Bson::Int32(1))]),
                type_mismatch(UpdateOp::Set, path, "tags", "array"),
            );
        }
        assert_eq!(
            via_rebuild(&scalars(), &[inc("tags.0", Bson::Int32(1))]),
            type_mismatch(UpdateOp::Inc, "tags.0", "tags", "array"),
        );
        assert_eq!(
            via_rebuild(&scalars(), &[push("tags.0", Bson::Int32(1))]),
            type_mismatch(UpdateOp::Push, "tags.0", "tags", "array"),
        );
        assert_eq!(
            via_rebuild(&scalars(), &[pop("tags.0")]),
            type_mismatch(UpdateOp::Pop, "tags.0", "tags", "array"),
        );
        assert_eq!(
            via_rebuild(&scalars(), &[lpop("tags.0")]),
            type_mismatch(UpdateOp::Pop, "tags.0", "tags", "array"),
        );
        // `$unset` into an array too (until array-element paths land, #53).
        assert_eq!(
            via_rebuild(&scalars(), &[unset("tags.0")]),
            type_mismatch(UpdateOp::Unset, "tags.0", "tags", "array"),
        );
        // `$rename` from an array element: the source removal is refused.
        assert_eq!(
            via_rebuild(&scalars(), &rename("tags.0", "t")),
            type_mismatch(UpdateOp::RenameSource, "tags.0", "tags", "array"),
        );
    }

    #[test]
    fn other_operators_through_a_scalar() {
        // `$inc`/`$push`/`$rename` targets need to create the path: error.
        assert_eq!(
            via_rebuild(&scalars(), &[inc("s.x", Bson::Int32(1))]),
            type_mismatch(UpdateOp::Inc, "s.x", "s", "string"),
        );
        assert_eq!(
            via_rebuild(&scalars(), &[lpush("z.x", Bson::Int32(1))]),
            type_mismatch(UpdateOp::LPush, "z.x", "z", "null"),
        );
        assert_eq!(
            via_rebuild(&scalars(), &rename("n", "s.x")),
            type_mismatch(UpdateOp::RenameTarget, "s.x", "s", "string"),
        );
        // A dotted `$inc` onto a nested non-number names the leaf.
        let old = rawdoc! { "_id": "1", "a": { "b": "text" } };
        assert_eq!(
            via_rebuild(&old, &[inc("a.b", Bson::Int32(1))]),
            type_mismatch(UpdateOp::Inc, "a.b", "a.b", "string"),
        );
        // `$pop` through a scalar or null errors too (MongoDB: PathNotViable),
        // unlike `$unset`; through a missing field it changes nothing.
        assert_eq!(
            via_rebuild(&scalars(), &[pop("s.x")]),
            type_mismatch(UpdateOp::Pop, "s.x", "s", "string"),
        );
        assert_eq!(
            via_rebuild(&scalars(), &[lpop("s.x")]),
            type_mismatch(UpdateOp::Pop, "s.x", "s", "string"),
        );
        assert_eq!(
            via_rebuild(&scalars(), &[pop("z.x")]),
            type_mismatch(UpdateOp::Pop, "z.x", "z", "null"),
        );
        assert_eq!(
            via_rebuild(&scalars(), &[lpop("z.x")]),
            type_mismatch(UpdateOp::Pop, "z.x", "z", "null"),
        );
        assert_eq!(via_rebuild(&scalars(), &[pop("missing.x")]), Ok(None));
        assert_eq!(via_rebuild(&scalars(), &[lpop("missing.x")]), Ok(None));
        // `$rename` from a path through a scalar or null errors (MongoDB:
        // PathNotViable) and keeps the target; from a missing parent it
        // changes nothing.
        for (from, parent, found) in [("s.x", "s", "string"), ("z.x", "z", "null")] {
            for to in ["y", "n"] {
                assert_eq!(
                    via_rebuild(&scalars(), &rename(from, to)),
                    type_mismatch(UpdateOp::RenameSource, from, parent, found),
                );
            }
        }
        assert_eq!(via_rebuild(&scalars(), &rename("missing.x", "n")), Ok(None));
    }

    #[test]
    fn unset_through_a_scalar_changes_nothing() {
        for path in ["s.x", "z.x", "n.x", "missing.x"] {
            assert_eq!(via_rebuild(&scalars(), &[unset(path)]), Ok(None), "{path}");
        }
    }

    #[test]
    fn one_document_is_all_or_nothing() {
        // A good `$set` alongside a failing `$inc`: the whole document fails, so
        // there is nothing for the write node to store.
        let want = type_mismatch(UpdateOp::Inc, "s", "s", "string");
        on_both(
            scalars(),
            &[set("a", Bson::Int32(1)), inc("s", Bson::Int32(1))],
            want.clone(),
        );
        // The failing assignment first, then a good one: same result.
        on_both(
            scalars(),
            &[inc("s", Bson::Int32(1)), set("a", Bson::Int32(1))],
            want.clone(),
        );
        // A dotted `$set` sends the whole update to the rebuild.
        assert_eq!(
            via_rebuild(
                &scalars(),
                &[set("m.x", Bson::Int32(1)), inc("s", Bson::Int32(1))]
            ),
            want
        );
        // And the public entry point (in-place first, then rebuild) agrees.
        assert!(matches!(
            apply_assignments(
                &scalars(),
                "c",
                &[set("m.x", Bson::Int32(1)), inc("s", Bson::Int32(1))],
                &Document::new(),
                slate_ast::Dialect::Cosmos
            ),
            Err(ApplyError::TypeMismatch(_))
        ));
    }

    // ── Numeric overflow (#62) ────────────────────────────────────────────────

    fn overflow(path: &str, found: &'static str) -> Applied {
        Err(ApplyError::NumericOverflow(NumericOverflow {
            operator: UpdateOp::Inc,
            path: path.into(),
            found,
        }))
    }

    fn limits() -> RawDocumentBuf {
        rawdoc! {
            "_id": "1",
            "max": i64::MAX, "min": i64::MIN,
            "imax": i32::MAX, "imin": i32::MIN,
            "near": i64::MAX - 1,
            "d": { "max": i64::MAX },
        }
    }

    /// An Int64 sum that doesn't fit is an error on both paths, never a panic
    /// (this runs in a debug build, so a plain `+` would abort the test) and
    /// never a wrapped value.
    #[test]
    fn inc_overflowing_an_int64_errors() {
        for (field, delta, found) in [
            ("max", Bson::Int64(1), "long"),
            ("max", Bson::Int32(1), "long"),
            ("min", Bson::Int64(-1), "long"),
            ("min", Bson::Int32(-1), "long"),
            ("near", Bson::Int64(2), "long"),
            ("imax", Bson::Int64(i64::MAX), "int"),
            ("imin", Bson::Int64(i64::MIN), "int"),
        ] {
            on_both(limits(), &[inc(field, delta)], overflow(field, found));
        }
    }

    #[test]
    fn inc_overflow_on_a_dotted_path_errors() {
        assert_eq!(
            via_rebuild(&limits(), &[inc("d.max", Bson::Int32(1))]),
            overflow("d.max", "long")
        );
    }

    #[test]
    fn inc_up_to_the_int64_limits_succeeds() {
        on_both(
            limits(),
            &[inc("near", Bson::Int32(1))],
            Ok(Some(doc! {
                "_id": "1",
                "max": i64::MAX, "min": i64::MIN,
                "imax": i32::MAX, "imin": i32::MIN,
                "near": i64::MAX,
                "d": { "max": i64::MAX },
            })),
        );
    }

    /// An Int32 sum that overflows is promoted to Int64, as in MongoDB.
    #[test]
    fn inc_overflowing_an_int32_promotes() {
        let old = rawdoc! { "_id": "1", "n": i32::MAX, "m": i32::MIN };
        on_both(
            old,
            &[inc("n", Bson::Int32(1)), inc("m", Bson::Int32(-1))],
            Ok(Some(doc! {
                "_id": "1",
                "n": i32::MAX as i64 + 1,
                "m": i32::MIN as i64 - 1,
            })),
        );
    }

    /// A double operand makes the sum a double, which doesn't overflow.
    #[test]
    fn inc_with_a_double_near_the_int64_limit_is_a_double() {
        on_both(
            rawdoc! { "_id": "1", "max": i64::MAX, "d": 1.5 },
            &[
                inc("max", Bson::Double(1.0)),
                inc("d", Bson::Int64(i64::MAX)),
            ],
            Ok(Some(doc! {
                "_id": "1",
                "max": i64::MAX as f64 + 1.0,
                "d": 1.5 + i64::MAX as f64,
            })),
        );
    }

    /// The overflow fails the whole document, whichever order the assignments
    /// come in and whichever path applies them.
    #[test]
    fn inc_overflow_fails_the_whole_document() {
        let want = overflow("max", "long");
        on_both(
            limits(),
            &[set("a", Bson::Int32(1)), inc("max", Bson::Int32(1))],
            want.clone(),
        );
        on_both(
            limits(),
            &[inc("max", Bson::Int32(1)), set("a", Bson::Int32(1))],
            want.clone(),
        );
        assert!(matches!(
            apply_assignments(
                &limits(),
                "c",
                &[set("m.x", Bson::Int32(1)), inc("max", Bson::Int32(1))],
                &Document::new(),
                slate_ast::Dialect::Cosmos
            ),
            Err(ApplyError::NumericOverflow(_))
        ));
    }

    #[test]
    fn overflow_message_names_the_operator_and_path() {
        let err = ApplyError::NumericOverflow(NumericOverflow {
            operator: UpdateOp::Inc,
            path: "a.b".into(),
            found: "long",
        });
        assert_eq!(
            err.to_string(),
            "numeric overflow: $inc on 'a.b': the result overflows a 64-bit integer (stored long)"
        );
    }
}
