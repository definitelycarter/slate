//! The `Distinct` node — deduplicate the input stream by value.
//!
//! A lazy transform: emit the first occurrence of each distinct value, drop
//! later duplicates. Two values are the same when `GROUP BY` would put them in
//! one group ([`group_values_equal`]): numbers by value (`1`, `1.0` and a
//! decimal `1` are one value), `NaN` with `NaN`, arrays element by element and
//! documents field by field in any key order. Because v2 has expression
//! `Project`, this needs no field argument — `Project(c.city) → Distinct`
//! yields distinct cities; over documents it dedups whole documents.
//!
//! **Multikey:** an array input is flattened one level — its elements are the
//! distinct values, not the array as a whole. This matches v1's `distinct`
//! (the node's only caller today): `distinct("tags")` over `["a","b"]` and
//! `["b","c"]` yields `a, b, c`.

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hasher};

use bson::raw::RawBsonRef;
use bson::{Bson, RawBson};

use slate_eval::eval::group_values_equal;
use slate_eval::raweval::hash_group_raw;
use slate_eval::{EvalError, Value};

use crate::budget;
use crate::{ExecError, ValueIter};

/// Wrap `source`, emitting each distinct value once. When `flatten` is set an
/// array row is flattened one level (Mongo `distinct` multikey); otherwise the
/// whole array is one value (SQL `SELECT DISTINCT`, matching Cosmos).
///
/// `cap` is the materialization cap (Resource Limits RFC, B): the distinct set
/// (`seen`) is the buffer that grows, so the stream aborts with `LimitExceeded`
/// once it exceeds `cap`. `None` is unbounded.
pub(crate) fn execute<'a>(
    source: ValueIter<'a>,
    flatten: bool,
    cap: Option<usize>,
) -> ValueIter<'a> {
    let mut seen = Seen::default();
    Box::new(source.flat_map(move |item| {
        let mut emitted: Vec<Result<Option<RawBson>, ExecError>> = match item {
            Ok(Some(value)) => emit_distinct(value, flatten, &mut seen),
            Ok(None) => Vec::new(),
            Err(e) => vec![Err(e)],
        };
        // OOM guard: the distinct set is the buffer. Surface the cap breach on the
        // stream right after this row's values; the consumer stops on the error.
        if let Err(e) = budget::check_cap(seen.len, cap, "Distinct") {
            emitted.push(Err(e));
        }
        emitted.into_iter()
    }))
}

/// Emit the not-yet-seen values from `value`. With `flatten`, an array
/// contributes each of its elements (multikey); otherwise — and for any other
/// value — the value contributes itself.
fn emit_distinct(
    value: RawBson,
    flatten: bool,
    seen: &mut Seen,
) -> Vec<Result<Option<RawBson>, ExecError>> {
    match value {
        RawBson::Array(arr) if flatten => {
            let mut out = Vec::new();
            for entry in &arr {
                match entry {
                    Ok(elem) => match seen.insert(elem) {
                        Ok(true) => out.push(Ok(Some(RawBson::from(elem)))),
                        Ok(false) => {}
                        Err(e) => out.push(Err(e)),
                    },
                    Err(e) => out.push(Err(ExecError::Eval(EvalError {
                        message: format!("could not read array element: {e}"),
                    }))),
                }
            }
            out
        }
        other => match seen.insert(other.as_raw_bson_ref()) {
            Ok(true) => vec![Ok(Some(other))],
            Ok(false) => Vec::new(),
            Err(e) => vec![Err(e)],
        },
    }
}

/// The distinct values seen so far, bucketed by a hash that agrees with
/// [`group_values_equal`] ([`hash_group_raw`]). The values themselves are kept,
/// not just their hashes, so a hash collision can never merge two different
/// values: a hash match is confirmed by comparing the values.
#[derive(Default)]
struct Seen {
    buckets: HashMap<u64, Vec<RawBson>>,
    /// Distinct values kept, across all buckets (the materialization count).
    len: usize,
}

impl Seen {
    /// Record `value`; `true` if it's new (and now kept), `false` if an equal
    /// value was seen before.
    fn insert(&mut self, value: RawBsonRef<'_>) -> Result<bool, ExecError> {
        let mut hasher = DefaultHasher::new();
        hash_group_raw(value, &mut hasher)?;
        let bucket = self.buckets.entry(hasher.finish()).or_default();
        for kept in bucket.iter() {
            if same_value(kept.as_raw_bson_ref(), value)? {
                return Ok(false);
            }
        }
        // Copy the value to keep it: the caller emits its own copy, and the set
        // must outlive the row. This is one copy per *distinct* value, the
        // least that keeping values (rather than bare hashes) can cost;
        // duplicate rows copy nothing.
        bucket.push(RawBson::from(value));
        self.len += 1;
        Ok(true)
    }
}

/// [`group_values_equal`] over two raw values whose hashes matched. Identical
/// bytes of the same type are always equal (decoding them gives the same value),
/// so the common case — an exact repeat — compares without decoding. Otherwise
/// (`1` vs `1.0`, reordered keys, a hash collision) both are decoded and
/// compared by the `GROUP BY` rule.
fn same_value(a: RawBsonRef<'_>, b: RawBsonRef<'_>) -> Result<bool, ExecError> {
    if a == b {
        return Ok(true);
    }
    Ok(group_values_equal(&decode(a)?, &decode(b)?))
}

fn decode(r: RawBsonRef<'_>) -> Result<Value, ExecError> {
    let b = Bson::try_from(r).map_err(|e| {
        ExecError::Eval(EvalError {
            message: format!("could not read value: {e}"),
        })
    })?;
    Ok(Value::Defined(b))
}

#[cfg(test)]
mod tests {
    use super::{Seen, execute};
    use crate::collect;
    use crate::nodes::test_support::{bind_c, sv};
    use crate::nodes::{project, values};
    use bson::{RawBson, rawbson, rawdoc};
    use slate_planner::RowBinding;

    #[test]
    fn dedups_scalars_first_occurrence_order() {
        let out = collect(execute(
            values::execute(vec![
                RawBson::Int32(1),
                RawBson::Int32(2),
                RawBson::Int32(1),
                RawBson::Int32(3),
                RawBson::Int32(2),
            ]),
            true,
            None,
        ))
        .unwrap();
        assert_eq!(
            out,
            vec![RawBson::Int32(1), RawBson::Int32(2), RawBson::Int32(3)]
        );
    }

    #[test]
    fn dedups_identical_documents() {
        let doc = RawBson::Document(rawdoc! { "a": 1 });
        let out = collect(execute(
            values::execute(vec![doc.clone(), doc.clone()]),
            true,
            None,
        ))
        .unwrap();
        assert_eq!(out, vec![doc]);
    }

    #[test]
    fn distinct_over_project_yields_distinct_keys() {
        // SELECT DISTINCT VALUE c.team  →  ["a", "b"]
        let docs = vec![
            RawBson::Document(rawdoc! { "team": "a" }),
            RawBson::Document(rawdoc! { "team": "b" }),
            RawBson::Document(rawdoc! { "team": "a" }),
        ];
        let projected = project::execute(
            sv("c.team"),
            RowBinding::Env,
            bind_c(docs),
            crate::ExecEnv::new(),
        );
        let out = collect(execute(projected, true, None)).unwrap();
        assert_eq!(
            out,
            vec![RawBson::String("a".into()), RawBson::String("b".into())]
        );
    }

    #[test]
    fn flatten_true_unwraps_arrays_one_level() {
        // Mongo `distinct("tags")`: [a,b] and [b,c] → a, b, c.
        let rows = vec![bson::rawbson!(["a", "b"]), bson::rawbson!(["b", "c"])];
        let out = collect(execute(values::execute(rows), true, None)).unwrap();
        assert_eq!(
            out,
            vec![
                RawBson::String("a".into()),
                RawBson::String("b".into()),
                RawBson::String("c".into())
            ]
        );
    }

    #[test]
    fn flatten_false_keeps_whole_arrays() {
        // SQL `SELECT DISTINCT VALUE c.tags`: arrays are dedup'd whole, matching
        // Cosmos — [a,b] (×2) collapses to one, [b,c] stays.
        let ab = bson::rawbson!(["a", "b"]);
        let bc = bson::rawbson!(["b", "c"]);
        let rows = vec![ab.clone(), ab.clone(), bc.clone()];
        let out = collect(execute(values::execute(rows), false, None)).unwrap();
        assert_eq!(out, vec![ab, bc]);
    }

    fn dec(s: &str) -> RawBson {
        RawBson::Decimal128(s.parse().unwrap())
    }

    fn distinct(rows: Vec<RawBson>, flatten: bool) -> Vec<RawBson> {
        collect(execute(values::execute(rows), flatten, None)).unwrap()
    }

    /// #117: every Decimal128 used to hash alike, so distinct decimals merged.
    #[test]
    fn keeps_distinct_decimals_apart() {
        let rows = vec![dec("1.5"), dec("2.5"), dec("3.5"), dec("2.5")];
        for flatten in [false, true] {
            assert_eq!(
                distinct(rows.clone(), flatten),
                vec![dec("1.5"), dec("2.5"), dec("3.5")]
            );
        }
    }

    /// #117: equal values in different representations are one value, as in
    /// GROUP BY; the first one seen is kept.
    #[test]
    fn merges_equal_values_across_representations() {
        let cases: Vec<(Vec<RawBson>, usize)> = vec![
            (vec![RawBson::Int32(1), RawBson::Double(1.0)], 1),
            (vec![RawBson::Int64(1), dec("1"), RawBson::Int32(1)], 1),
            (vec![RawBson::Double(0.0), RawBson::Double(-0.0)], 1),
            (
                vec![
                    RawBson::Double(f64::NAN),
                    dec("NaN"),
                    RawBson::Double(-f64::NAN),
                ],
                1,
            ),
            (vec![rawbson!([1]), rawbson!([1.0])], 1),
            (vec![rawbson!({ "x": 1 }), rawbson!({ "x": 1.0 })], 1),
            (
                vec![rawbson!({ "a": 1, "b": 2 }), rawbson!({ "b": 2, "a": 1 })],
                1,
            ),
            (vec![RawBson::Int32(1), RawBson::String("1".into())], 2),
            (vec![rawbson!([1, 2]), rawbson!([2, 1])], 2),
        ];
        for (rows, want) in cases {
            let out = distinct(rows.clone(), false);
            assert_eq!(out.len(), want, "{rows:?} -> {out:?}");
            // Debug form, since `NaN != NaN`.
            assert_eq!(
                format!("{:?}", out[0]),
                format!("{:?}", rows[0]),
                "keeps the first"
            );
        }
    }

    /// Multikey (`flatten`): elements of different rows merge by value too.
    #[test]
    fn flatten_merges_elements_by_value() {
        let rows = vec![
            rawbson!([1, 1.5]),
            RawBson::Array({
                let mut a = bson::RawArrayBuf::new();
                a.push(RawBson::Double(1.0));
                a.push(dec("1.5"));
                a.push(dec("2.5"));
                a
            }),
            rawbson!([-0.0, 0]),
        ];
        assert_eq!(
            distinct(rows, true),
            vec![
                RawBson::Int32(1),
                RawBson::Double(1.5),
                dec("2.5"),
                RawBson::Double(-0.0)
            ]
        );
    }

    /// A hash match alone never merges: two different values that land in the
    /// same bucket (forced here, standing in for a 64-bit collision) both stay.
    #[test]
    fn hash_collision_does_not_merge_different_values() {
        let a = RawBson::String("a".into());
        let b = RawBson::String("b".into());
        let mut seen = Seen::default();
        assert!(seen.insert(b.as_raw_bson_ref()).unwrap());
        // Move `b` into `a`'s bucket, as if the two hashes collided.
        let mut h = std::hash::DefaultHasher::new();
        slate_eval::raweval::hash_group_raw(a.as_raw_bson_ref(), &mut h).unwrap();
        let kept: Vec<RawBson> = seen.buckets.drain().flat_map(|(_, v)| v).collect();
        seen.buckets.insert(std::hash::Hasher::finish(&h), kept);
        assert!(seen.insert(a.as_raw_bson_ref()).unwrap());
        assert!(!seen.insert(a.as_raw_bson_ref()).unwrap());
        assert_eq!(seen.len, 2);
    }

    /// The cap counts distinct values, not buckets or rows.
    #[test]
    fn cap_counts_distinct_values() {
        let rows = vec![RawBson::Int32(1), RawBson::Double(1.0), RawBson::Int32(2)];
        assert!(collect(execute(values::execute(rows.clone()), false, Some(2))).is_ok());
        assert!(collect(execute(values::execute(rows), false, Some(1))).is_err());
    }
}
