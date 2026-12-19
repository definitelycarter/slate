//! v2 read surface: the `distinct` builder.
//!
//! Phase 0, slice A. Reached as a `find` stage —
//! [`FindBuilder::distinct`](super::FindBuilder::distinct) — it narrows the read
//! to the distinct values of one field (the find filter becomes the predicate).
//! It is value-oriented, so its `.sort` takes a [`SortDirection`] (the values are
//! scalars), and `.offset`/`.limit` page the value list; the terminals
//! `iter_raw` ([`RawBson`](crate::RawBson)) and `iter::<T>` (deserialized) each
//! yield a std [`Iterator`].
//!
//! Real, self-contained body: builds the `Distinct` statement and cursor itself.

use serde::Serialize;
use serde::de::DeserializeOwned;
use slate_store::Store;

use crate::cursor::{Cursor, RawValuesIter, ValuesIter};
use crate::database::Transaction;
use crate::error::DbError;
use crate::{QueryLimits, SortDirection};

/// A lazily-built distinct-values read. Built by
/// [`FindBuilder::distinct`](super::FindBuilder::distinct); inert until a
/// terminal runs it.
#[must_use = "a distinct builder does nothing until a terminal (.iter_raw/.iter) runs it"]
pub struct DistinctBuilder<'a, F> {
    cf: &'a str,
    collection: &'a str,
    field: String,
    filter: F,
    sort: Option<SortDirection>,
    skip: Option<usize>,
    take: Option<usize>,
    /// Per-query resource-limit override (Resource Limits RFC); `None` fields
    /// inherit the database-wide default.
    limits: QueryLimits,
}

impl<'a, F> DistinctBuilder<'a, F> {
    pub(super) fn new(cf: &'a str, collection: &'a str, field: &str, filter: F) -> Self {
        Self {
            cf,
            collection,
            field: field.to_string(),
            filter,
            sort: None,
            skip: None,
            take: None,
            limits: QueryLimits::default(),
        }
    }

    /// Override the query *deadline* for this distinct read (Resource Limits RFC,
    /// A), replacing the database-wide default: it aborts with
    /// [`DbError::Timeout`](crate::DbError::Timeout) if it runs longer.
    pub fn deadline(mut self, deadline: std::time::Duration) -> Self {
        self.limits.deadline = Some(deadline);
        self
    }

    /// Override the *materialization cap* for this distinct read (Resource Limits
    /// RFC, B), replacing the database-wide default: it aborts with
    /// [`DbError::LimitExceeded`](crate::DbError::LimitExceeded) if the distinct
    /// set grows past `rows`.
    pub fn materialization_cap(mut self, rows: usize) -> Self {
        self.limits.materialization_cap = Some(rows);
        self
    }

    /// Order the distinct values ascending or descending.
    pub fn sort(mut self, direction: SortDirection) -> Self {
        self.sort = Some(direction);
        self
    }

    /// Skip the first `n` distinct values (SQL `OFFSET`).
    pub fn offset(mut self, n: usize) -> Self {
        self.skip = Some(n);
        self
    }

    /// Cap the result at `n` distinct values (SQL `LIMIT`).
    pub fn limit(mut self, n: usize) -> Self {
        self.take = Some(n);
        self
    }
}

/// The shared `distinct` read core: build the `Distinct` plan and cursor. Called
/// by both the v2 [`DistinctBuilder`] terminals and the (inverted) flat
/// `Transaction::distinct`, so the two surfaces run one body. Distinct scans the
/// container directly, so it needs no index metadata (`CollectionMeta::default()`).
/// `sort` is the already-mapped AST direction.
// The args are all distinct and meaningful (container + field + filter + paging
// + txn); bundling them into a struct just to satisfy the lint would add
// indirection without clarity.
#[allow(clippy::too_many_arguments)]
pub(crate) fn distinct_cursor<'t, 'db, F, S>(
    cf: &str,
    collection: &str,
    field: &str,
    filter: &F,
    sort: Option<slate_ast::SortDirection>,
    skip: Option<usize>,
    take: Option<usize>,
    limits: QueryLimits,
    txn: &'t Transaction<'db, S>,
) -> Result<Cursor<'db, 't, S>, DbError>
where
    F: Serialize,
    S: Store + 'db,
{
    let plan = distinct_plan(cf, collection, field, filter, sort, skip, take, txn)?;
    let env = txn
        .exec_env(None, limits)
        .with_udf_bindings(txn.udf_bindings(cf, collection));
    Ok(Cursor::new(txn.engine_txn(), plan, env))
}

/// Lower a `distinct` request to its plan (see [`distinct_cursor`]).
#[allow(clippy::too_many_arguments)]
pub(crate) fn distinct_plan<F: Serialize, S: Store>(
    cf: &str,
    collection: &str,
    field: &str,
    filter: &F,
    sort: Option<slate_ast::SortDirection>,
    skip: Option<usize>,
    take: Option<usize>,
    txn: &Transaction<'_, S>,
) -> Result<slate_planner::Plan, DbError> {
    let filter_raw = bson::serialize_to_raw_document_buf(filter)?;
    let predicate = slate_query::translate_filter(&filter_raw)?;
    let stmt = slate_planner::Statement::Distinct {
        // `distinct` is a Mongo API request.
        dialect: slate_planner::Dialect::Mongo,
        alias: slate_query::ALIAS.to_string(),
        field: field.to_string(),
        predicate,
        sort,
        skip: skip.map(|n| n as u64),
        take: take.map(|n| n as u64),
    };
    let ctx = slate_planner::PlanContext {
        container: slate_planner::CollectionRef {
            cf: cf.to_string(),
            collection: collection.to_string(),
        },
        meta: slate_planner::CollectionMeta::default(),
        validators: Vec::new(),
        triggers: Vec::new(),
        udfs: txn.udf_bindings_map(cf, collection),
    };
    Ok(slate_planner::plan(stmt, &ctx)?)
}

impl<F: Serialize> DistinctBuilder<'_, F> {
    fn build_cursor<'t, 'db, S>(
        self,
        txn: &'t Transaction<'db, S>,
    ) -> Result<Cursor<'db, 't, S>, DbError>
    where
        S: Store + 'db,
    {
        let sort = self.sort.map(|dir| match dir {
            SortDirection::Asc => slate_ast::SortDirection::Asc,
            SortDirection::Desc => slate_ast::SortDirection::Desc,
        });
        distinct_cursor(
            self.cf,
            self.collection,
            &self.field,
            &self.filter,
            sort,
            self.skip,
            self.take,
            self.limits,
            txn,
        )
    }

    /// Stream the distinct values as raw BSON ([`RawBson`]). Just an [`Iterator`];
    /// `collect`/`count`/`next`/… come from the standard library.
    pub fn iter_raw<'t, 'db, S>(
        self,
        txn: &'t Transaction<'db, S>,
    ) -> Result<RawValuesIter<'t>, DbError>
    where
        S: Store + 'db,
    {
        self.build_cursor(txn)?.iter_raw_values()
    }

    /// Stream the distinct values deserialized into `T` (the typed counterpart of
    /// [`iter_raw`](Self::iter_raw)).
    pub fn iter<'t, 'db, T>(
        self,
        txn: &'t Transaction<'db, impl Store + 'db>,
    ) -> Result<ValuesIter<'t, T>, DbError>
    where
        T: DeserializeOwned,
    {
        self.build_cursor(txn)?.iter_values::<T>()
    }
}

#[cfg(test)]
mod tests {
    use bson::{RawBson, doc};
    use slate_store::MemoryStore;

    use crate::{Database, DatabaseBuilder, SortDirection};

    fn seed() -> Database<MemoryStore> {
        let db = DatabaseBuilder::new().open(MemoryStore::new()).unwrap();
        let txn = db.begin(false).unwrap();
        db.collections().create("users").execute(&txn).unwrap();
        db.collection("users")
            .insert_many(vec![
                doc! { "_id": 1, "name": "ana", "age": 30 },
                doc! { "_id": 2, "name": "bo", "age": 20 },
                doc! { "_id": 3, "name": "cy", "age": 40 },
                doc! { "_id": 4, "name": "di", "age": 30 },
            ])
            .execute(&txn)
            .unwrap();
        txn.commit().unwrap();
        db
    }

    #[test]
    fn distinct_values_sort_count_first() {
        let db = seed();
        let txn = db.begin(true).unwrap();
        let users = db.collection("users");

        // distinct ages, sorted ascending: {20, 30, 40}
        let ages = users
            .find(doc! {})
            .distinct("age")
            .sort(SortDirection::Asc)
            .iter_raw(&txn)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            ages,
            vec![RawBson::Int32(20), RawBson::Int32(30), RawBson::Int32(40)]
        );

        // count of distinct values
        let n = users
            .find(doc! {})
            .distinct("age")
            .iter_raw(&txn)
            .unwrap()
            .count();
        assert_eq!(n, 3);

        // first, descending
        let top = users
            .find(doc! {})
            .distinct("age")
            .sort(SortDirection::Desc)
            .iter_raw(&txn)
            .unwrap()
            .next()
            .transpose()
            .unwrap();
        assert_eq!(top, Some(RawBson::Int32(40)));

        // with a filter
        let filtered = users
            .find(doc! { "age": { "$gte": 30 } })
            .distinct("age")
            .sort(SortDirection::Asc)
            .iter_raw(&txn)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(filtered, vec![RawBson::Int32(30), RawBson::Int32(40)]);
    }
}
