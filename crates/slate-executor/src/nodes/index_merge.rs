//! The `IndexMerge` node — combine two ID streams by AND (intersection) or OR
//! (union), deduplicating by document identity.
//!
//! A *blocking, binary* transform: both sides are buffered. `Or` keeps the first
//! row with each ID; `And` keeps the left rows whose ID is on the right.
//! Identity is the document's primary key (for documents) or the value itself
//! (for bare IDs from an `IndexScan`), compared exactly: the same bytes of the
//! same BSON type, so `1` and `1.0` name two documents. A hash only picks the
//! bucket; it never decides that two IDs are the same.

use std::borrow::Cow;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};

use bson::RawBson;
use bson::raw::RawBsonRef;
use slate_engine::{Catalog, EngineTransaction};
use slate_planner::{CollectionRef, LogicalOp};

use super::distinct::same_bytes;
use crate::budget;
use crate::{ExecError, ValueIter};

pub(crate) fn execute<'a, T: EngineTransaction + Catalog>(
    txn: &'a T,
    collection: &CollectionRef,
    logical: LogicalOp,
    left: ValueIter<'a>,
    right: ValueIter<'a>,
    cap: Option<usize>,
) -> Result<ValueIter<'a>, ExecError> {
    let handle = txn.collection(&collection.cf, &collection.collection)?;
    let pk_path = handle.pk_path();

    // OOM guard (Resource Limits RFC, B): both legs are buffered eagerly, so cap
    // the rows pulled from each side as they accumulate.
    match logical {
        LogicalOp::Or => {
            let left = collect_capped(left, cap)?;
            let right = collect_capped(right, cap)?;

            // `seen` borrows the ids from the buffered rows, so decide which
            // rows to keep first and move them out after it is gone.
            let mut seen = HashSet::with_capacity(left.len() + right.len());
            let mut keep = Vec::with_capacity(left.len() + right.len());
            for row in left.iter().chain(&right) {
                keep.push(match row_id(row, pk_path)? {
                    Some(id) => seen.insert(DocId(id)),
                    None => true,
                });
            }
            drop(seen);
            let rows = left.into_iter().chain(right).zip(keep);
            Ok(Box::new(
                rows.filter_map(|(row, keep)| keep.then_some(Ok(row))),
            ))
        }
        LogicalOp::And => {
            let mut ids = Vec::new();
            for item in right {
                if let Some(id) = into_id(item?, pk_path)? {
                    ids.push(id);
                }
                budget::check_cap(ids.len(), cap, "IndexMerge")?;
            }
            // Built once the size is known, so it never grows: growing hashes
            // every id again. It points at the ids in the buffer, because an id
            // is seven times the size of a pointer and a set has empty slots.
            let mut right_ids = HashSet::with_capacity(ids.len());
            right_ids.extend(ids.iter().map(BufferedId));
            let mut merged = Vec::new();
            for row in collect_capped(left, cap)? {
                if let Some(id) = whole_id(&row, pk_path)?
                    && right_ids.contains(&BufferedId(&id))
                {
                    merged.push(Ok(row));
                }
            }
            Ok(Box::new(merged.into_iter()))
        }
    }
}

/// Drain a side into a buffer, tripping the materialization cap as it grows.
fn collect_capped(
    side: ValueIter<'_>,
    cap: Option<usize>,
) -> Result<Vec<Option<RawBson>>, ExecError> {
    let mut out = Vec::new();
    for item in side {
        out.push(item?);
        budget::check_cap(out.len(), cap, "IndexMerge")?;
    }
    Ok(out)
}

/// A row's identity: the pk for documents, the value itself for bare IDs.
/// `None` for an empty row or a document without a pk.
fn row_id<'r>(
    row: &'r Option<RawBson>,
    pk_path: &str,
) -> Result<Option<RawBsonRef<'r>>, ExecError> {
    match row {
        Some(RawBson::Document(d)) => d
            .get(pk_path)
            .map_err(|e| ExecError::malformed_document("could not read the document id", e)),
        Some(id) => Ok(Some(id.as_raw_bson_ref())),
        None => Ok(None),
    }
}

/// [`row_id`], owned. A bare ID (what an index scan yields) is moved, not
/// copied; only a document's pk is copied out, so the document can be dropped.
fn into_id(row: Option<RawBson>, pk_path: &str) -> Result<Option<RawBson>, ExecError> {
    match row {
        Some(RawBson::Document(_)) => Ok(row_id(&row, pk_path)?.map(RawBson::from)),
        bare => Ok(bare),
    }
}

/// [`row_id`] as a whole value, to look up among [`BufferedId`]s. A bare ID is
/// borrowed; only a document's pk is copied out.
fn whole_id<'r>(
    row: &'r Option<RawBson>,
    pk_path: &str,
) -> Result<Option<Cow<'r, RawBson>>, ExecError> {
    match row {
        Some(RawBson::Document(_)) => {
            Ok(row_id(row, pk_path)?.map(|id| Cow::Owned(RawBson::from(id))))
        }
        bare => Ok(bare.as_ref().map(Cow::Borrowed)),
    }
}

/// A document id as a set key, equal only to the same bytes of the same BSON
/// type.
pub(super) struct DocId<'a>(pub(super) RawBsonRef<'a>);

impl PartialEq for DocId<'_> {
    fn eq(&self, other: &Self) -> bool {
        same_bytes(self.0, other.0)
    }
}

impl Eq for DocId<'_> {}

impl Hash for DocId<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u8(self.0.element_type() as u8);
        match self.0 {
            RawBsonRef::String(s) => s.hash(state),
            RawBsonRef::ObjectId(oid) => oid.bytes().hash(state),
            RawBsonRef::Int32(i) => i.hash(state),
            RawBsonRef::Int64(i) => i.hash(state),
            // By its bits, as `same_bytes` compares it.
            RawBsonRef::Double(d) => d.to_bits().hash(state),
            RawBsonRef::DateTime(d) => d.timestamp_millis().hash(state),
            RawBsonRef::Boolean(b) => b.hash(state),
            // The engine accepts no other type as an id. If it ever does, such
            // ids share a bucket: slower, but `eq` still tells them apart.
            _ => {}
        }
    }
}

/// A [`DocId`] as a pointer to a buffered id, a fifth of the size.
struct BufferedId<'a>(&'a RawBson);

impl BufferedId<'_> {
    fn doc_id(&self) -> DocId<'_> {
        DocId(self.0.as_raw_bson_ref())
    }
}

impl PartialEq for BufferedId<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.doc_id() == other.doc_id()
    }
}

impl Eq for BufferedId<'_> {}

impl Hash for BufferedId<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.doc_id().hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::BufferedId;
    use crate::nodes::test_support::{people_ref, seeded_people};
    use crate::nodes::values;
    use crate::{ExecError, Executor};
    use bson::{Bson, RawBson};
    use slate_engine::Engine;
    use slate_planner::{IndexScanRange, LogicalOp, Node, Plan, ScanDirection};
    use std::collections::HashSet;
    use std::hash::{BuildHasherDefault, Hasher};

    fn eq(age: i64) -> Node {
        Node::IndexScan {
            collection: people_ref(),
            field: "age".into(),
            range: IndexScanRange::Eq(Bson::Int64(age)),
            direction: ScanDirection::Forward,
            limit: None,
            covering: false,
        }
    }

    fn ge(age: i32) -> Node {
        Node::IndexScan {
            collection: people_ref(),
            field: "age".into(),
            range: IndexScanRange::Range {
                lower: Some((Bson::Int32(age), true)),
                upper: None,
            },
            direction: ScanDirection::Forward,
            limit: None,
            covering: false,
        }
    }

    fn merge(logical: LogicalOp, lhs: Node, rhs: Node) -> Vec<RawBson> {
        let engine = seeded_people();
        let txn = engine.begin(true).unwrap();
        let plan = Plan::Query(Node::IndexMerge {
            collection: people_ref(),
            logical,
            lhs: Box::new(lhs),
            rhs: Box::new(rhs),
        });
        Executor::new(&txn, slate_ast::Dialect::Cosmos)
            .execute_collect(plan)
            .unwrap()
    }

    fn id(s: &str) -> RawBson {
        RawBson::String(s.into())
    }

    #[test]
    fn or_unions_and_dedups() {
        // {2} ∪ {2,3} = {2,3}, id 2 deduped, first-occurrence order
        assert_eq!(merge(LogicalOp::Or, eq(41), ge(41)), vec![id("2"), id("3")]);
    }

    #[test]
    fn and_intersects() {
        // {2,3} ∩ {3} = {3}
        assert_eq!(merge(LogicalOp::And, ge(41), eq(44)), vec![id("3")]);
    }

    /// Ids of every type, each a different document: a union keeps them all and
    /// drops only exact repeats, and an intersection keeps only exact matches.
    /// Decimals stand in for a type the hash doesn't cover, so they all collide.
    #[test]
    fn ids_are_compared_exactly() {
        let date = |ms| RawBson::DateTime(bson::DateTime::from_millis(ms));
        let dec = |s: &str| RawBson::Decimal128(s.parse().unwrap());
        let ids = vec![
            RawBson::Int32(1),
            RawBson::Int64(1),
            RawBson::Double(1.0),
            id("1"),
            RawBson::Boolean(true),
            RawBson::Boolean(false),
            date(1),
            date(2),
            RawBson::Double(0.0),
            RawBson::Double(-0.0),
            RawBson::Double(f64::NAN),
            RawBson::ObjectId(bson::oid::ObjectId::from_bytes([1; 12])),
            dec("1"),
            dec("2"),
        ];
        // Debug form: `NaN != NaN` and `0.0 == -0.0` as values.
        let shown = |rows: &[RawBson]| format!("{rows:?}");
        let values = |rows: &[RawBson]| Node::Values(rows.to_vec());

        let union = merge(LogicalOp::Or, values(&ids), values(&ids));
        assert_eq!(shown(&union), shown(&ids));
        for (i, one) in ids.iter().enumerate() {
            let one = std::slice::from_ref(one);
            let both = merge(LogicalOp::And, values(&ids), values(one));
            assert_eq!(shown(&both), shown(one));
            let mut others = ids.clone();
            others.remove(i);
            assert!(merge(LogicalOp::And, values(one), values(&others)).is_empty());
        }
    }

    /// A row that is a whole document is identified by its pk.
    #[test]
    fn documents_are_identified_by_pk() {
        let doc = |id: f64, v: i32| RawBson::Document(bson::rawdoc! { "_id": id, "v": v });
        let docs = || Node::Values(vec![doc(1.0, 1), doc(2.0, 2)]);
        let other = || Node::Values(vec![RawBson::Double(2.0), doc(3.0, 3)]);
        assert_eq!(
            merge(LogicalOp::Or, docs(), other()),
            vec![doc(1.0, 1), doc(2.0, 2), doc(3.0, 3)]
        );
        assert_eq!(merge(LogicalOp::And, docs(), other()), vec![doc(2.0, 2)]);
        assert_eq!(
            merge(LogicalOp::And, other(), docs()),
            vec![RawBson::Double(2.0)]
        );
    }

    #[test]
    fn and_disjoint_is_empty() {
        assert!(merge(LogicalOp::And, eq(36), eq(44)).is_empty());
    }

    /// Hashes every key to the same value.
    #[derive(Default)]
    struct Collide;

    impl Hasher for Collide {
        fn finish(&self) -> u64 {
            0
        }
        fn write(&mut self, _: &[u8]) {}
    }

    /// The set of buffered ids tells ids apart when every hash is the same.
    #[test]
    fn colliding_buffered_ids_stay_distinct() {
        let ids = [
            RawBson::Int32(1),
            RawBson::Int64(1),
            RawBson::Double(1.0),
            RawBson::Double(0.0),
            RawBson::Double(-0.0),
            RawBson::Double(f64::NAN),
            RawBson::Boolean(true),
            RawBson::DateTime(bson::DateTime::from_millis(1)),
            RawBson::ObjectId(bson::oid::ObjectId::from_bytes([1; 12])),
            id("1"),
            id("2"),
        ];
        for (i, one) in ids.iter().enumerate() {
            let others = ids.iter().enumerate().filter(|(j, _)| *j != i);
            let mut set: HashSet<_, BuildHasherDefault<Collide>> =
                others.map(|(_, id)| BufferedId(id)).collect();
            assert_eq!(set.len(), ids.len() - 1);
            assert!(!set.contains(&BufferedId(one)), "{one:?}");
            // A copy, so it is found by its contents and not its address.
            let copy = one.clone();
            assert!(set.insert(BufferedId(one)));
            assert!(set.contains(&BufferedId(&copy)), "{one:?}");
            assert!(!set.insert(BufferedId(&copy)), "{one:?}");
        }
    }

    /// An intersection of enough ids to fill many buckets, with repeats: every
    /// left row whose id is on the right stays, in left order.
    #[test]
    fn and_keeps_left_order_and_repeats() {
        let ids = |ns: &mut dyn Iterator<Item = i32>| {
            Node::Values(ns.map(|n| id(&format!("rec-{n}"))).collect())
        };
        let left = ids(&mut (0..1000).chain([600, 1]));
        let right = ids(&mut (500..1500).chain(500..600));
        let want: Vec<_> = (500..1000)
            .chain([600])
            .map(|n| id(&format!("rec-{n}")))
            .collect();
        assert_eq!(merge(LogicalOp::And, left, right), want);
    }

    /// Either side of either merge trips the cap at one row over it, not at it.
    #[test]
    fn cap_applies_to_each_side() {
        let engine = seeded_people();
        let txn = engine.begin(true).unwrap();
        let rows = |n: i32| values::execute((0..n).map(RawBson::Int32).collect());
        let run = |logical, left, right| {
            super::execute(
                &txn,
                &people_ref(),
                logical,
                rows(left),
                rows(right),
                Some(3),
            )
            .and_then(crate::collect)
        };
        for logical in [LogicalOp::And, LogicalOp::Or] {
            assert_eq!(run(logical, 3, 3).unwrap().len(), 3);
            for (left, right) in [(4, 1), (1, 4)] {
                let result = run(logical, left, right);
                assert!(
                    matches!(result, Err(ExecError::LimitExceeded(_))),
                    "{left} and {right} rows: {result:?}"
                );
            }
        }
    }
}
