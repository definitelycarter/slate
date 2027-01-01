//! The `Aggregate` node — `GROUP BY` and aggregate functions.
//!
//! A *blocking* transform: it buffers the source, groups rows by the group-key
//! expressions (no keys → one group over the whole input), folds each
//! aggregate's [`Accumulator`] per group, and emits one **environment** row per
//! group of the form `{ $key0: …, $agg0: … }`. With no group keys and an empty
//! input it still emits a single row, so `COUNT` is `0`. The downstream
//! `Project` reads the `$keyN`/`$aggN` slots.
//!
//! Groups are found by hash once there are more than a few ([`Groups`]), so the
//! work grows with the rows, not with rows × groups.

use std::collections::HashMap;
use std::hash::{BuildHasher, BuildHasherDefault, Hasher, RandomState};

use bson::{Document, RawBson, RawDocumentBuf};
use slate_ast::Dialect;
use slate_eval::agg::{Accumulator, AggFunc};
use slate_eval::eval::{group_values_equal, hash_group_value};
use slate_eval::raweval::{self, Compiled};
use slate_eval::{EvalError, Value};
use slate_planner::{AggregateExpr, GroupKey, RowBinding};

use super::distinct::PassThrough;
use super::env::{sole_alias, with_row_env};
use crate::budget::{self, Ticker};
use crate::{ExecEnv, ExecError, ValueIter};

/// Buffer `source`, group by `group_keys`, accumulate `aggregates`, emit one
/// environment row per group.
pub(crate) fn execute<'a>(
    group_keys: Vec<GroupKey>,
    aggregates: Vec<AggregateExpr>,
    binding: RowBinding,
    source: ValueIter<'a>,
    env: ExecEnv<'a>,
) -> Result<ValueIter<'a>, ExecError> {
    // Resolve each aggregate's function name once (the planner only routes real
    // aggregates here, so an unknown name is an internal error).
    let funcs: Vec<AggFunc> = aggregates
        .iter()
        .map(|a| {
            AggFunc::from_name(&a.func).ok_or_else(|| EvalError {
                message: format!("not an aggregate function: {}", a.func),
            })
        })
        .collect::<Result<_, _>>()?;

    // Compile the group keys and aggregate arguments once (see
    // `raweval::compile`, which also resolves `udf.*` calls, as in `WHERE`); each
    // row evaluates the resolved forms.
    let sole = sole_alias(&binding);
    let key_programs: Vec<Compiled> = group_keys
        .iter()
        .map(|gk| raweval::compile(&gk.expr, sole, env.compile_ctx()))
        .collect();
    let arg_programs: Vec<Compiled> = aggregates
        .iter()
        .map(|agg| raweval::compile(&agg.arg, sole, env.compile_ctx()))
        .collect();

    let new_accumulators = || funcs.iter().map(|f| f.accumulator()).collect();
    let mut groups = Groups::new(env.dialect, RandomState::new());
    // OOM guard (Resource Limits RFC, B): cap the *rows consumed*, which bounds
    // both the group vector and the per-group accumulator buffers (e.g. an
    // ARRAY_AGG folding every row into a single group) — the one number that
    // bounds the aggregate's total materialization.
    let mut consumed = 0usize;

    for item in source {
        let Some(row) = item? else { continue };
        consumed += 1;
        budget::check_cap(consumed, env.materialization_cap, "GroupBy")?;
        let (keys, args) = with_row_env(&row, &binding, &env, |renv| {
            let mut keys = Vec::with_capacity(key_programs.len());
            for program in &key_programs {
                keys.push(raweval::eval_compiled(program, renv)?.into_value()?);
            }
            let mut args = Vec::with_capacity(arg_programs.len());
            for program in &arg_programs {
                args.push(raweval::eval_compiled(program, renv)?.into_value()?);
            }
            Ok((keys, args))
        })?;

        let accs = groups.find_or_insert(keys, new_accumulators);
        for (acc, value) in accs.iter_mut().zip(args) {
            acc.accumulate(value);
        }
    }

    // A bare aggregate (no group keys) over an empty input still yields one row.
    if group_keys.is_empty() && groups.list.is_empty() {
        groups.find_or_insert(Vec::new(), new_accumulators);
    }

    let mut out: Vec<RawBson> = Vec::with_capacity(groups.list.len());
    for Group { keys, accs, .. } in groups.list {
        // Build the environment row; undefined slot values are omitted, matching
        // how undefined is dropped from documents everywhere else.
        let mut doc = Document::new();
        for (gk, key) in group_keys.iter().zip(keys) {
            if let Value::Defined(b) = key {
                doc.insert(gk.slot.as_str(), b);
            }
        }
        for (agg, acc) in aggregates.iter().zip(accs) {
            if let Value::Defined(b) = acc.finalize() {
                doc.insert(agg.slot.as_str(), b);
            }
        }
        let raw = RawDocumentBuf::try_from(&doc).map_err(|e| EvalError {
            message: format!("could not build aggregate row: {e}"),
        })?;
        out.push(RawBson::Document(raw));
    }

    // The source is drained, so its deadline checks are over. Keep checking here
    // for the work the nodes above do per group.
    let mut ticker = Ticker::new(env.deadline);
    Ok(Box::new(out.into_iter().map(move |v| {
        ticker.tick()?;
        Ok(Some(v))
    })))
}

/// Up to this many groups, a row finds its group by comparing keys one by one:
/// for a handful of groups that is cheaper than hashing every row's keys.
const LINEAR_GROUPS: usize = 8;

/// One group: its key tuple plus one accumulator per aggregate.
struct Group {
    keys: Vec<Value>,
    accs: Vec<Accumulator>,
    /// The previous group (an index into [`Groups::list`]) whose keys have the
    /// same hash. Almost always `None`.
    same_hash: Option<usize>,
}

/// The groups seen so far, in order of first appearance.
///
/// The first [`LINEAR_GROUPS`] groups are searched one by one. Past that,
/// `index` maps each hash of a key tuple ([`hash_group_value`]) to the groups
/// that have it. A hash match only nominates a group: [`keys_eq`] always
/// confirms it, so a collision costs a comparison and never merges two groups.
///
/// `hash_keys` is a randomly keyed SipHash in production, because queries can
/// come from untrusted users and a query can supply its own keys (`JOIN x IN
/// [...]`): with an unkeyed hash, crafted keys could all share one bucket and
/// bring back the rows × groups search. [`hash_group_value`] uses it for
/// document fields too. On `wasm32-unknown-unknown` the standard library has no
/// randomness and keys [`RandomState`] with memory addresses, so there the key
/// may be predictable.
struct Groups<S> {
    list: Vec<Group>,
    /// Hash → the newest group with it; older ones follow `Group::same_hash`.
    /// Empty until there are more than [`LINEAR_GROUPS`] groups. Its keys are
    /// already well-mixed hashes, so they aren't hashed again.
    index: HashMap<u64, usize, BuildHasherDefault<PassThrough>>,
    hash_keys: S,
    dialect: Dialect,
}

impl<S: BuildHasher> Groups<S> {
    fn new(dialect: Dialect, hash_keys: S) -> Self {
        Self {
            list: Vec::new(),
            index: HashMap::default(),
            hash_keys,
            dialect,
        }
    }

    /// The accumulators of the group with these keys, adding the group (with
    /// `new_accumulators`) if this is its first row.
    fn find_or_insert(
        &mut self,
        keys: Vec<Value>,
        new_accumulators: impl FnOnce() -> Vec<Accumulator>,
    ) -> &mut Vec<Accumulator> {
        let new = self.list.len();
        let mut same_hash = None;
        let found = if new <= LINEAR_GROUPS {
            self.list
                .iter()
                .position(|g| keys_eq(&g.keys, &keys, self.dialect))
        } else {
            let hash = self.hash(&keys);
            same_hash = self.index.get(&hash).copied();
            let mut candidate = same_hash;
            while let Some(i) = candidate {
                if keys_eq(&self.list[i].keys, &keys, self.dialect) {
                    break;
                }
                candidate = self.list[i].same_hash;
            }
            if candidate.is_none() {
                self.index.insert(hash, new);
            }
            candidate
        };

        let at = found.unwrap_or(new);
        if found.is_none() {
            self.list.push(Group {
                keys,
                accs: new_accumulators(),
                same_hash,
            });
            if new == LINEAR_GROUPS {
                self.index_all();
            }
        }
        &mut self.list[at].accs
    }

    /// Index every group so far, on outgrowing the linear search.
    fn index_all(&mut self) {
        for i in 0..self.list.len() {
            let hash = self.hash(&self.list[i].keys);
            self.list[i].same_hash = self.index.insert(hash, i);
        }
    }

    /// A hash of a key tuple that agrees with [`keys_eq`]: equal tuples hash
    /// alike.
    fn hash(&self, keys: &[Value]) -> u64 {
        let mut hasher = self.hash_keys.build_hasher();
        for key in keys {
            hash_group_value(key, self.dialect, &self.hash_keys, &mut hasher);
        }
        hasher.finish()
    }
}

/// Two group-key tuples are equal when each pair holds the same value under
/// the query's `dialect` (see [`group_values_equal`]): numbers coerce (`1`
/// groups with `1.0`), `NaN` groups with `NaN`, undefined with undefined, and
/// arrays, documents and `ObjectId`s group by value rather than by type.
fn keys_eq(a: &[Value], b: &[Value], dialect: Dialect) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(x, y)| group_values_equal(x, y, dialect))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collect;
    use crate::nodes::test_support::{bind_c, sv};
    use bson::oid::ObjectId;
    use bson::{Bson, bson, rawdoc};

    /// A hasher that keeps only the low `BITS` bits of a real hash: with 0 every
    /// key collides, with 2 every bucket is shared by many different keys.
    #[derive(Default)]
    struct Weak<const BITS: u32>(std::hash::DefaultHasher);

    impl<const BITS: u32> Hasher for Weak<BITS> {
        fn finish(&self) -> u64 {
            self.0.finish() & ((1 << BITS) - 1)
        }
        fn write(&mut self, bytes: &[u8]) {
            self.0.write(bytes);
        }
    }

    type WeakKeys<const BITS: u32> = BuildHasherDefault<Weak<BITS>>;

    /// Values that are easy to group wrongly: equal across types, or different
    /// but close. The comments name the values each one groups with.
    fn tricky_values() -> Vec<Value> {
        let decimal = |s: &str| Bson::Decimal128(s.parse().unwrap());
        let oid = ObjectId::from_bytes([7; 12]);
        let mut out = vec![Value::Undefined];
        out.extend(
            [
                Bson::Null,
                bson!(1),
                bson!(1_i64),   // 1
                bson!(1.0),     // 1
                decimal("1.0"), // 1
                bson!("1"),
                bson!(true),
                bson!(0.0),
                bson!(-0.0), // 0.0
                bson!(0),    // 0.0
                bson!(f64::NAN),
                bson!(-f64::NAN), // NaN
                decimal("NaN"),   // NaN
                bson!(f64::INFINITY),
                bson!(""),
                bson!([]),
                bson!({}),
                bson!([1]),
                bson!([1.0]), // [1]
                bson!([[1]]),
                bson!([1, 2]),
                bson!([2, 1]),
                bson!([f64::NAN, -0.0]),
                bson!([f64::NAN, 0]), // [NaN, -0.0]
                bson!({"a": 1, "b": [2]}),
                bson!({"b": [2.0], "a": 1.0}), // {a: 1, b: [2]}
                bson!({"a": 1}),
                bson!({"a": null}),
                bson!({"a": {"b": 1, "c": 2}}),
                bson!({"a": {"c": 2.0, "b": 1}}), // {a: {b: 1, c: 2}}
                Bson::ObjectId(oid),
                bson!(oid.to_hex()),
                Bson::DateTime(bson::DateTime::from_millis(1)),
                Bson::Timestamp(bson::Timestamp {
                    time: 0,
                    increment: 1,
                }),
            ]
            .map(Value::Defined),
        );
        out
    }

    /// Group `rows` through [`Groups`] and by a plain search of every group,
    /// and check they give the same groups, in the same order, with the same
    /// kept keys and the same rows in each.
    fn assert_groups_like_a_full_search<S: BuildHasher>(rows: &[Vec<Value>], hash_keys: S) {
        let dialect = Dialect::Cosmos;
        let mut groups = Groups::new(dialect, hash_keys);
        let mut expected: Vec<(Vec<Value>, Vec<Bson>)> = Vec::new();
        for (i, keys) in rows.iter().enumerate() {
            let row = Bson::Int64(i as i64);
            match expected.iter_mut().find(|(k, _)| keys_eq(k, keys, dialect)) {
                Some((_, members)) => members.push(row.clone()),
                None => expected.push((keys.clone(), vec![row.clone()])),
            }
            let accs = groups.find_or_insert(keys.clone(), || {
                vec![AggFunc::from_name("ARRAY_AGG").unwrap().accumulator()]
            });
            accs[0].accumulate(Value::Defined(row));
        }

        // `Debug`, unlike `==`, tells `1` from `1.0` and prints `NaN` alike.
        let actual: Vec<String> = groups
            .list
            .into_iter()
            .map(|mut g| format!("{:?} {:?}", g.keys, g.accs.remove(0).finalize()))
            .collect();
        let expected: Vec<String> = expected
            .into_iter()
            .map(|(k, rows)| format!("{k:?} {:?}", Value::Defined(Bson::Array(rows))))
            .collect();
        assert_eq!(actual, expected);
    }

    fn assert_groups_under_every_hasher(rows: &[Vec<Value>]) {
        assert_groups_like_a_full_search(rows, RandomState::new());
        assert_groups_like_a_full_search(rows, WeakKeys::<2>::default());
        assert_groups_like_a_full_search(rows, WeakKeys::<0>::default());
    }

    #[test]
    fn groups_tricky_keys_like_a_full_search() {
        let values = tricky_values();
        // Start at every value, so each one is met before and after the switch
        // from the linear search to the index, and every group is met again.
        for start in 0..values.len() {
            let mut rows: Vec<Vec<Value>> = values.iter().map(|v| vec![v.clone()]).collect();
            rows.rotate_left(start);
            rows.extend(rows.clone());
            assert_groups_under_every_hasher(&rows);
        }
    }

    #[test]
    fn groups_multi_key_tuples_like_a_full_search() {
        let values = tricky_values();
        let mut rows = Vec::new();
        for a in &values {
            for b in &values {
                rows.push(vec![a.clone(), b.clone()]);
            }
        }
        assert_groups_under_every_hasher(&rows);
    }

    #[test]
    fn groups_around_the_switch_to_the_index() {
        for distinct in LINEAR_GROUPS - 1..=LINEAR_GROUPS + 2 {
            let rows: Vec<Vec<Value>> = (0..distinct * 3)
                .map(|i| vec![Value::Defined(Bson::Int64((i % distinct) as i64))])
                .collect();
            assert_groups_under_every_hasher(&rows);
        }
    }

    /// Queries come from untrusted users, so the hash must be keyed afresh for
    /// each query: two queries must not bucket the same keys alike.
    #[test]
    fn hash_is_keyed_per_query() {
        let keys = [Value::Defined(bson!("k"))];
        let a = Groups::new(Dialect::Cosmos, RandomState::new());
        let b = Groups::new(Dialect::Cosmos, RandomState::new());
        assert_eq!(a.hash(&keys), a.hash(&keys));
        assert_ne!(a.hash(&keys), b.hash(&keys));
    }

    /// `SELECT c.a, c.b, SUM(c.v) … GROUP BY c.a, c.b` over `docs`.
    fn sum_by_a_b(docs: Vec<RawBson>, cap: Option<usize>) -> Result<Vec<Document>, ExecError> {
        let key = |slot: &str, src: &str| GroupKey {
            slot: slot.into(),
            expr: sv(src),
        };
        let mut env = ExecEnv::new(Dialect::Cosmos);
        env.materialization_cap = cap;
        let out = collect(execute(
            vec![key("$key0", "c.a"), key("$key1", "c.b")],
            vec![AggregateExpr {
                func: "SUM".into(),
                arg: sv("c.v"),
                slot: "$agg0".into(),
            }],
            RowBinding::Env,
            bind_c(docs),
            env,
        )?)?;
        Ok(out
            .into_iter()
            .map(|row| match Bson::try_from(row).unwrap() {
                Bson::Document(d) => d,
                other => panic!("expected a document, got {other:?}"),
            })
            .collect())
    }

    #[test]
    fn many_groups_come_out_in_first_appearance_order() {
        // 500 groups, each met three times, in a scrambled order. Every third
        // has no `b`, and the last pass spells `a` as a double.
        let order: Vec<i32> = (0..500).map(|i| (i * 7) % 500).collect();
        let mut docs = Vec::new();
        for pass in 0..3 {
            for &k in &order {
                let mut d = rawdoc! {};
                match pass {
                    2 => d.append(bson::cstr!("a"), f64::from(k)),
                    _ => d.append(bson::cstr!("a"), k),
                }
                if k % 3 != 0 {
                    d.append(bson::cstr!("b"), "x");
                }
                d.append(bson::cstr!("v"), 1_i64);
                docs.push(RawBson::Document(d));
            }
        }
        let out = sum_by_a_b(docs, None).unwrap();
        assert_eq!(out.len(), order.len());
        for (row, &k) in out.iter().zip(&order) {
            assert_eq!(row.get("$key0"), Some(&Bson::Int32(k)));
            assert_eq!(row.contains_key("$key1"), k % 3 != 0);
            assert_eq!(number(row, "$agg0"), 3.0);
        }
    }

    fn number(row: &Document, key: &str) -> f64 {
        match row.get(key) {
            Some(Bson::Int32(n)) => f64::from(*n),
            Some(Bson::Int64(n)) => *n as f64,
            Some(Bson::Double(n)) => *n,
            other => panic!("expected a number, got {other:?}"),
        }
    }

    #[test]
    fn cap_counts_rows_not_groups() {
        let docs = |groups: i32| -> Vec<RawBson> {
            (0..50)
                .map(|i| RawBson::Document(rawdoc! { "a": i % groups, "b": 0, "v": 1 }))
                .collect()
        };
        for groups in [2, 50] {
            assert_eq!(
                sum_by_a_b(docs(groups), Some(50)).unwrap().len(),
                groups as usize
            );
            assert!(matches!(
                sum_by_a_b(docs(groups), Some(49)),
                Err(ExecError::LimitExceeded(_))
            ));
        }
    }
}
