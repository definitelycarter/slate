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
use std::hash::{BuildHasherDefault, Hasher};

use bson::RawBson;
use bson::raw::RawBsonRef;

use slate_ast::Dialect;
use slate_eval::EvalError;
use slate_eval::raweval::{hash_group_raw, raw_group_values_equal};
use slate_planner::DistinctMode;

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
    let mut seen = Seen::new(equality);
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

/// When two values are the same for a [`Seen`] set.
#[derive(Clone, Copy)]
enum Equality {
    /// The `GROUP BY` equality under the dialect.
    Value(Dialect),
    /// The same BSON type and bytes.
    Bytes,
}

impl Equality {
    /// The dialect whose [`hash_group_raw`] buckets the values. Byte-identical
    /// values are equal under every dialect, so they hash alike under any of
    /// them: [`Equality::Bytes`] can bucket by any dialect's value hash. Values
    /// that are equal but stored differently share a bucket and are told apart
    /// by [`Equality::same`].
    fn hash_dialect(self) -> Dialect {
        match self {
            Equality::Value(dialect) => dialect,
            Equality::Bytes => Dialect::Cosmos,
        }
    }

    /// Whether `a` and `b`, whose hashes matched, are the same value.
    fn same(self, a: RawBsonRef<'_>, b: RawBsonRef<'_>) -> Result<bool, ExecError> {
        match self {
            Equality::Value(dialect) => same_value(a, b, dialect),
            Equality::Bytes => Ok(same_bytes(a, b)),
        }
    }
}

/// The distinct values seen so far, bucketed by a hash that agrees with the
/// set's [`Equality`] ([`hash_group_raw`]). The values themselves are kept, not
/// just their hashes, so a hash collision can never merge two different
/// values: a hash match is confirmed by comparing the values.
struct Seen {
    buckets: HashMap<u64, Bucket, BuildHasherDefault<PassThrough>>,
    /// Distinct values kept, across all buckets (the materialization count).
    len: usize,
    /// When two values are the same.
    equality: Equality,
}

impl Seen {
    fn new(equality: Equality) -> Self {
        Self {
            buckets: HashMap::default(),
            len: 0,
            equality,
        }
    }

    /// Record `value`; `true` if it's new (and now kept), `false` if an equal
    /// value was seen before.
    fn insert(&mut self, value: RawBsonRef<'_>) -> Result<bool, ExecError> {
        let mut hasher = ValueHasher::default();
        hash_group_raw(value, self.equality.hash_dialect(), &mut hasher)?;
        // Copying the value to keep it (`RawBson::from` below) happens once per
        // *distinct* value: the caller emits its own copy, and the set must
        // outlive the row. That is the least keeping values (rather than bare
        // hashes) can cost; duplicate rows copy nothing.
        match self.buckets.entry(hasher.finish()) {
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

/// The hasher behind [`Seen`]'s value hash: an Fx-style multiply-and-rotate
/// over 8-byte words, with a MurmurHash3 finalizer so every bit of the result
/// (hashbrown reads both the low and the top bits) depends on the input. It is
/// much cheaper than SipHash on the short inputs DISTINCT hashes per row.
/// Collisions only cost a comparison, since every hash match is confirmed with
/// [`raw_group_values_equal`]. Like the `DefaultHasher::new()` it replaces, it is
/// unkeyed, so crafted input can force collisions (slower, never wrong).
#[derive(Default)]
struct ValueHasher(u64);

impl ValueHasher {
    const K: u64 = 0x517c_c1b7_2722_0a95;

    fn mix(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(Self::K);
    }
}

impl Hasher for ValueHasher {
    fn finish(&self) -> u64 {
        let mut h = self.0;
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^= h >> 33;
        h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        h ^ (h >> 33)
    }

    fn write(&mut self, bytes: &[u8]) {
        let (words, rest) = bytes.as_chunks::<8>();
        for word in words {
            self.mix(u64::from_le_bytes(*word));
        }
        // `as_chunks` leaves fewer than 8 bytes in `rest`, so this is in bounds.
        let mut word = [0_u8; 8];
        word[..rest.len()].copy_from_slice(rest);
        // The length keeps "a" and "a\0" apart.
        self.mix(u64::from_le_bytes(word) ^ ((rest.len() as u64) << 56));
    }

    fn write_u8(&mut self, n: u8) {
        self.mix(u64::from(n));
    }

    fn write_u32(&mut self, n: u32) {
        self.mix(u64::from(n));
    }

    fn write_u64(&mut self, n: u64) {
        self.mix(n);
    }

    fn write_usize(&mut self, n: usize) {
        self.mix(n as u64);
    }

    fn write_i64(&mut self, n: i64) {
        self.mix(n as u64);
    }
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
        let mut seen = Seen::new(Equality::Value(slate_ast::Dialect::Cosmos));
        assert!(seen.insert(b.as_raw_bson_ref()).unwrap());
        // Move `b` into `a`'s bucket, as if the two hashes collided.
        let mut h = super::ValueHasher::default();
        slate_eval::raweval::hash_group_raw(
            a.as_raw_bson_ref(),
            slate_ast::Dialect::Cosmos,
            &mut h,
        )
        .unwrap();
        let kept: Vec<super::Bucket> = seen.buckets.drain().map(|(_, v)| v).collect();
        assert_eq!(kept.len(), 1);
        for bucket in kept {
            seen.buckets.insert(std::hash::Hasher::finish(&h), bucket);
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

    /// The value hasher separates byte strings that differ only in length or
    /// trailing zeros, and spreads small integers over the low bits too.
    #[test]
    fn value_hasher_separates_lengths_and_spreads_bits() {
        use std::hash::Hasher;
        let hash = |bytes: &[u8]| {
            let mut h = super::ValueHasher::default();
            h.write(bytes);
            h.finish()
        };
        let inputs: [&[u8]; 6] = [b"", b"\0", b"a", b"a\0", b"abcdefgh", b"abcdefgh\0"];
        for (i, a) in inputs.iter().enumerate() {
            for b in &inputs[i + 1..] {
                assert_ne!(hash(a), hash(b), "{a:?} vs {b:?}");
            }
        }
        let low: std::collections::HashSet<u64> = (0..64_u64)
            .map(|n| {
                let mut h = super::ValueHasher::default();
                h.write_u64(n);
                h.finish() & 0xff
            })
            .collect();
        assert!(low.len() > 32, "low byte takes {} values", low.len());
    }
}
