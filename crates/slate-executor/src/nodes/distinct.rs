//! The `Distinct` node — deduplicate the input stream.
//!
//! A lazy transform: emit the first occurrence of each distinct value, drop
//! later duplicates. What counts as the same value is the plan's
//! [`DistinctMode`]:
//!
//! - **Values** (SQL `SELECT DISTINCT`, Mongo `distinct`): two values are the
//!   same when `GROUP BY` would put them in one group under the query's dialect
//!   ([`raw_group_values_equal`], the raw form of `group_values_equal`):
//!   numbers by value (`1`, `1.0` and a decimal `1` are one value), `NaN` with
//!   `NaN`, arrays element by element and documents field by field in any key
//!   order (both dialects, for now). Because v2 has expression `Project`, this
//!   needs no field argument — `Project(c.city) → Distinct` yields distinct
//!   cities; over documents it dedups whole documents.
//! - **Ids** (the document ids of a multikey index scan): the same bytes of
//!   the same BSON type, whatever the dialect. Ids `1` and `1.0` name two
//!   documents.
//!
//! **Multikey:** with [`DistinctMode::FlattenedValues`] an array input is
//! flattened one level — its elements are the distinct values, not the array
//! as a whole. This matches Mongo's `distinct`: `distinct("tags")` over
//! `["a","b"]` and `["b","c"]` yields `a, b, c`.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::{BuildHasher, BuildHasherDefault, Hash, Hasher, RandomState};

use bson::RawBson;
use bson::raw::RawBsonRef;

use slate_ast::Dialect;
use slate_eval::EvalError;
use slate_eval::raweval::{hash_group_raw, raw_group_values_equal};
use slate_planner::DistinctMode;

use super::index_merge::DocId;
use crate::budget;
use crate::{ExecError, ValueIter};

/// Wrap `source`, emitting each distinct value once. `mode` says what counts
/// as the same value (see the module docs); `dialect` is the comparator
/// [`DistinctMode::Values`] and [`DistinctMode::FlattenedValues`] use.
///
/// `cap` is the materialization cap (Resource Limits RFC, B): the distinct set
/// (`seen`) is the buffer that grows, so the stream aborts with `LimitExceeded`
/// once it exceeds `cap`. `None` is unbounded.
pub(crate) fn execute<'a>(
    source: ValueIter<'a>,
    mode: DistinctMode,
    dialect: Dialect,
    cap: Option<usize>,
) -> ValueIter<'a> {
    let (flatten, equality) = match mode {
        DistinctMode::Values => (false, Equality::Value(dialect)),
        DistinctMode::FlattenedValues => (true, Equality::Value(dialect)),
        DistinctMode::Ids => (false, Equality::Bytes),
    };
    let mut seen = Seen::new(equality, RandomState::new());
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
    seen: &mut Seen<impl BuildHasher>,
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

/// When two values are the same for a [`Seen`] set.
#[derive(Clone, Copy)]
enum Equality {
    /// The `GROUP BY` equality under the dialect.
    Value(Dialect),
    /// The same BSON type and bytes.
    Bytes,
}

impl Equality {
    /// Whether `a` and `b`, whose hashes matched, are the same value.
    fn same(self, a: RawBsonRef<'_>, b: RawBsonRef<'_>) -> Result<bool, ExecError> {
        match self {
            Equality::Value(dialect) => same_value(a, b, dialect),
            Equality::Bytes => Ok(same_bytes(a, b)),
        }
    }
}

/// The distinct values seen so far, bucketed by a hash that agrees with the
/// set's [`Equality`] ([`Seen::hash`]). The values themselves are kept, not
/// just their hashes, so a hash collision can never merge two different
/// values: a hash match is confirmed by comparing the values.
///
/// `hash_keys` is a randomly keyed SipHash in production, for the same reason as
/// in the `Aggregate` node's `Groups` (which also explains the limit on wasm):
/// under a hash they could predict, crafted values would all share one bucket
/// and each would be compared with every other. Giving a cheap
/// multiply-and-rotate hash a random start isn't enough, because some inputs
/// collide whatever it starts from.
struct Seen<S> {
    buckets: HashMap<u64, Bucket, BuildHasherDefault<PassThrough>>,
    /// Distinct values kept, across all buckets (the materialization count).
    len: usize,
    /// When two values are the same.
    equality: Equality,
    hash_keys: S,
}

impl<S: BuildHasher> Seen<S> {
    fn new(equality: Equality, hash_keys: S) -> Self {
        Self {
            buckets: HashMap::default(),
            len: 0,
            equality,
            hash_keys,
        }
    }

    /// A hash of `value` that agrees with the set's [`Equality`].
    fn hash(&self, value: RawBsonRef<'_>) -> Result<u64, ExecError> {
        let mut hasher = self.hash_keys.build_hasher();
        match self.equality {
            Equality::Value(dialect) => {
                hash_group_raw(value, dialect, &self.hash_keys, &mut hasher)?;
            }
            // Not the value hash: many ids are equal by value but not by bytes
            // (every `NaN`, large `Int64`s), and those would share a bucket.
            Equality::Bytes => DocId(value).hash(&mut hasher),
        }
        Ok(hasher.finish())
    }

    /// Record `value`; `true` if it's new (and now kept), `false` if an equal
    /// value was seen before.
    fn insert(&mut self, value: RawBsonRef<'_>) -> Result<bool, ExecError> {
        let hash = self.hash(value)?;
        // Copying the value to keep it (`RawBson::from` below) happens once per
        // *distinct* value: the caller emits its own copy, and the set must
        // outlive the row. That is the least keeping values (rather than bare
        // hashes) can cost; duplicate rows copy nothing.
        match self.buckets.entry(hash) {
            Entry::Vacant(slot) => {
                slot.insert(Bucket {
                    first: RawBson::from(value),
                    rest: Vec::new(),
                });
            }
            Entry::Occupied(mut slot) => {
                let bucket = slot.get_mut();
                if self.equality.same(bucket.first.as_raw_bson_ref(), value)? {
                    return Ok(false);
                }
                for kept in &bucket.rest {
                    if self.equality.same(kept.as_raw_bson_ref(), value)? {
                        return Ok(false);
                    }
                }
                bucket.rest.push(RawBson::from(value));
            }
        }
        self.len += 1;
        Ok(true)
    }
}

/// The values sharing one hash. Almost every bucket holds one value, kept
/// inline; `rest` (empty, so unallocated, until then) takes values that are
/// different but hash the same.
struct Bucket {
    first: RawBson,
    rest: Vec<RawBson>,
}

/// The hasher for [`Seen::buckets`] (and the `Aggregate` node's group index),
/// whose keys are already hashes: it passes a `u64` key through instead of
/// hashing it a second time.
#[derive(Default)]
pub(super) struct PassThrough(u64);

impl Hasher for PassThrough {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }

    /// Not reached for a `u64` key; folds the bytes in so it is still a hash.
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(b);
        }
    }
}

/// The `GROUP BY` equality under `dialect` over two raw values whose hashes
/// matched. Identical bytes of the same type are always equal (decoding them
/// gives the same value), so the common case — an exact repeat — compares
/// without walking either value. Otherwise (`1` vs `1.0`, reordered keys, a hash
/// collision) [`raw_group_values_equal`] compares them in place: it counts a
/// document's fields and looks each one up by name, decoding only a document
/// with a repeated key.
fn same_value(a: RawBsonRef<'_>, b: RawBsonRef<'_>, dialect: Dialect) -> Result<bool, ExecError> {
    if a == b {
        return Ok(true);
    }
    Ok(raw_group_values_equal(a, b, dialect)?)
}

/// Whether `a` and `b` are the same BSON type with the same bytes. The derived
/// `==` compares a double as an `f64` (`0.0 == -0.0`, `NaN != NaN`), so
/// doubles compare by their bits; every other variant's `==` already compares
/// its stored contents exactly, and different variants are never equal.
pub(super) fn same_bytes(a: RawBsonRef<'_>, b: RawBsonRef<'_>) -> bool {
    match (a, b) {
        (RawBsonRef::Double(x), RawBsonRef::Double(y)) => x.to_bits() == y.to_bits(),
        _ => a == b,
    }
}

#[cfg(test)]
mod tests {
    use super::{Equality, Seen, execute};
    use crate::collect;
    use crate::nodes::test_support::{bind_c, sv};
    use crate::nodes::{project, values};
    use bson::{RawBson, rawbson, rawdoc};
    use slate_planner::DistinctMode;
    use slate_planner::RowBinding;
    use std::hash::RandomState;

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
            DistinctMode::FlattenedValues,
            slate_ast::Dialect::Cosmos,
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
            DistinctMode::FlattenedValues,
            slate_ast::Dialect::Cosmos,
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
            crate::ExecEnv::new(slate_ast::Dialect::Cosmos),
        );
        let out = collect(execute(
            projected,
            DistinctMode::FlattenedValues,
            slate_ast::Dialect::Cosmos,
            None,
        ))
        .unwrap();
        assert_eq!(
            out,
            vec![RawBson::String("a".into()), RawBson::String("b".into())]
        );
    }

    #[test]
    fn flatten_true_unwraps_arrays_one_level() {
        // Mongo `distinct("tags")`: [a,b] and [b,c] → a, b, c.
        let rows = vec![bson::rawbson!(["a", "b"]), bson::rawbson!(["b", "c"])];
        let out = collect(execute(
            values::execute(rows),
            DistinctMode::FlattenedValues,
            slate_ast::Dialect::Cosmos,
            None,
        ))
        .unwrap();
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
        let out = collect(execute(
            values::execute(rows),
            DistinctMode::Values,
            slate_ast::Dialect::Cosmos,
            None,
        ))
        .unwrap();
        assert_eq!(out, vec![ab, bc]);
    }

    /// Ids are deduplicated byte for byte: `1`, `1L`, `1.0`, `0.0` and `-0.0`
    /// name different documents, so none merge, while an exact repeat (also of
    /// a NaN) does.
    #[test]
    fn ids_mode_dedups_byte_for_byte() {
        let nan = RawBson::Double(f64::NAN);
        let rows = vec![
            RawBson::Int32(1),
            RawBson::Int64(1),
            RawBson::Double(1.0),
            dec("1"),
            RawBson::Double(0.0),
            RawBson::Double(-0.0),
            nan.clone(),
            RawBson::Int32(1),
            RawBson::Double(-0.0),
            nan.clone(),
        ];
        let out = collect(execute(
            values::execute(rows),
            DistinctMode::Ids,
            slate_ast::Dialect::Cosmos,
            None,
        ))
        .unwrap();
        assert_eq!(out.len(), 7, "{out:?}");
        assert_eq!(
            out[..6],
            [
                RawBson::Int32(1),
                RawBson::Int64(1),
                RawBson::Double(1.0),
                dec("1"),
                RawBson::Double(0.0),
                RawBson::Double(-0.0),
            ]
        );
        assert!(matches!(out[6], RawBson::Double(x) if x.is_nan()));
    }

    fn dec(s: &str) -> RawBson {
        RawBson::Decimal128(s.parse().unwrap())
    }

    fn distinct(rows: Vec<RawBson>, flatten: bool) -> Vec<RawBson> {
        collect(execute(
            values::execute(rows),
            if flatten {
                DistinctMode::FlattenedValues
            } else {
                DistinctMode::Values
            },
            slate_ast::Dialect::Cosmos,
            None,
        ))
        .unwrap()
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
        let mut seen = Seen::new(
            Equality::Value(slate_ast::Dialect::Cosmos),
            RandomState::new(),
        );
        assert!(seen.insert(b.as_raw_bson_ref()).unwrap());
        // Move `b` into `a`'s bucket, as if the two hashes collided.
        let hash = seen.hash(a.as_raw_bson_ref()).unwrap();
        let kept: Vec<super::Bucket> = seen.buckets.drain().map(|(_, v)| v).collect();
        assert_eq!(kept.len(), 1);
        for bucket in kept {
            seen.buckets.insert(hash, bucket);
        }
        assert!(seen.insert(a.as_raw_bson_ref()).unwrap());
        assert!(!seen.insert(a.as_raw_bson_ref()).unwrap());
        assert_eq!(seen.len, 2);
    }

    /// The cap counts distinct values, not buckets or rows.
    #[test]
    fn cap_counts_distinct_values() {
        let rows = vec![RawBson::Int32(1), RawBson::Double(1.0), RawBson::Int32(2)];
        assert!(
            collect(execute(
                values::execute(rows.clone()),
                DistinctMode::Values,
                slate_ast::Dialect::Cosmos,
                Some(2)
            ))
            .is_ok()
        );
        assert!(
            collect(execute(
                values::execute(rows),
                DistinctMode::Values,
                slate_ast::Dialect::Cosmos,
                Some(1)
            ))
            .is_err()
        );
    }

    /// The most values any one hash has in `seen`.
    fn largest_bucket(seen: &Seen<RandomState>) -> usize {
        let sizes = seen.buckets.values().map(|b| 1 + b.rest.len());
        sizes.max().unwrap_or(0)
    }

    /// Insert `values`, all different, and check that no two share a hash.
    fn assert_no_shared_bucket(equality: Equality, values: &[RawBson]) {
        let mut seen = Seen::new(equality, RandomState::new());
        for v in values {
            assert!(seen.insert(v.as_raw_bson_ref()).unwrap(), "repeat: {v:?}");
        }
        assert_eq!(seen.len, values.len());
        assert_eq!(largest_bucket(&seen), 1);
    }

    /// #151: the hash `DISTINCT` used to bucket by had no key, so values could
    /// be chosen that all had one hash. These two-number arrays did.
    #[test]
    fn arrays_crafted_against_the_old_hash_do_not_share_a_bucket() {
        /// The old hash's step, and its state after each word of an array.
        fn mix(state: u64, word: u64) -> u64 {
            (state.rotate_left(5) ^ word).wrapping_mul(0x517c_c1b7_2722_0a95)
        }
        let old_hash = |a: f64, b: f64| {
            [6, 1, a.to_bits(), 1, b.to_bits(), 2]
                .into_iter()
                .fold(0, mix)
        };
        // Choose the second number to bring every array to the same state.
        let pairs: Vec<(f64, f64)> = (1..=2_000)
            .map(|i| {
                let a = f64::from(i);
                let state = [6, 1, a.to_bits(), 1].into_iter().fold(0, mix);
                let b = f64::from_bits(state.rotate_left(5) ^ 0x1234_5678_9abc_def1);
                (a, b)
            })
            .filter(|(_, b)| b.is_finite() && *b != 0.0)
            .collect();
        assert!(pairs.len() > 1_900);
        let want = old_hash(pairs[0].0, pairs[0].1);
        assert!(pairs.iter().all(|&(a, b)| old_hash(a, b) == want));

        let values: Vec<RawBson> = pairs.iter().map(|&(a, b)| rawbson!([a, b])).collect();
        assert_no_shared_bucket(Equality::Value(slate_ast::Dialect::Cosmos), &values);
    }

    /// Ids that are equal by value but not by bytes don't share a bucket either.
    #[test]
    fn ids_equal_by_value_do_not_share_a_bucket() {
        let nans = (1..=200_u64).map(|i| RawBson::Double(f64::from_bits(f64::NAN.to_bits() | i)));
        let large = (0..200_i64).map(|i| RawBson::Int64(i64::MAX - i));
        let ones = [
            RawBson::Int32(1),
            RawBson::Int64(1),
            RawBson::Double(1.0),
            RawBson::Double(0.0),
            RawBson::Double(-0.0),
        ];
        let values: Vec<RawBson> = nans.chain(large).chain(ones).collect();
        assert_no_shared_bucket(Equality::Bytes, &values);
    }

    /// Queries come from untrusted users, so each query must use its own key.
    #[test]
    fn hash_is_keyed_per_query() {
        for equality in [Equality::Value(slate_ast::Dialect::Cosmos), Equality::Bytes] {
            let a = Seen::new(equality, RandomState::new());
            let b = Seen::new(equality, RandomState::new());
            let v = RawBson::String("k".into());
            let v = v.as_raw_bson_ref();
            assert_eq!(a.hash(v).unwrap(), a.hash(v).unwrap());
            assert_ne!(a.hash(v).unwrap(), b.hash(v).unwrap());
        }
    }
}
