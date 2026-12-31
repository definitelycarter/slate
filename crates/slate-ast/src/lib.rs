//! `slate-ast` — the shared query AST.
//!
//! The single intermediate representation that every query surface targets:
//! `slate-sql` parses SQL text into it, `slate-query` translates a Mongo-style
//! find into it, `slate-planner` lowers it to a physical plan, and `slate-eval`
//! gives it meaning. It depends only on `bson` — never on a query *surface* or
//! a semantics crate — so all of those share one expression language and one
//! statement type without any front-end depending on a sibling. Writes are
//! expressed *in* that language: an `UPDATE` is a list of [`Assignment`]s whose
//! right-hand side is an ordinary [`Expression`] (so `$inc`/`$push` are just
//! `n + 1` / `rpush(arr, x)`), not a separate mutation type.
//!
//! The shapes here intentionally leave room to grow (see the `Future:` notes)
//! without reshaping existing variants:
//! - [`FromSource`] will gain a `Collection { name, alias }` variant for the
//!   cross-collection-join extension.

use std::collections::BTreeSet;

use bson::{RawBson, RawDocumentBuf};

/// The deepest nesting a query may have, in levels.
///
/// Every pass over a query (validation, lowering, compiling, evaluation, even
/// `drop`) recurses once per level, and a stack overflow aborts the process, so
/// a front-end must reject a query for which [`Query::within_depth_limit`] is
/// false rather than return it. The value is what the most stack-hungry pass
/// fits in a 2 MB thread in an unoptimized build; an optimized build needs a
/// fraction of that. The *length* of an `AND`/`OR` chain or an `IN` list isn't
/// limited: [`Expression::chain`] nests it by the logarithm of its length.
pub const MAX_QUERY_DEPTH: usize = 64;

/// Combine `parts` pairwise with `join`, keeping their order, into a tree whose
/// depth is the base-2 logarithm of their number. `None` if there are none.
///
/// Neighbours are paired from the left at every round — `((a b) (c d)) e` — so
/// the first two parts always end up under one node. That matters for `OR`: the
/// planner and the evaluator recognise a predicate and its array twin
/// (`f = v OR ARRAY_CONTAINS(f, v)`) by finding them as one node's operands.
pub fn balanced<T>(mut parts: Vec<T>, mut join: impl FnMut(T, T) -> T) -> Option<T> {
    while parts.len() > 1 {
        let mut round = Vec::with_capacity(parts.len().div_ceil(2));
        let mut rest = parts.into_iter();
        while let Some(left) = rest.next() {
            round.push(match rest.next() {
                Some(right) => join(left, right),
                None => left,
            });
        }
        parts = round;
    }
    parts.pop()
}

/// A literal scalar value as written in the source.
///
/// Kept distinct from `bson::Bson` so the AST stays `PartialEq` and free of
/// BSON-only variants; the evaluator (`slate-eval`) lowers these to `Bson` at
/// eval time.
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

/// A value-producing expression (the core of `SELECT VALUE`, `WHERE`, etc.).
#[derive(Debug, Clone, PartialEq)]
pub enum Expression {
    /// A literal written in source text (SQL) — kept BSON-free so it stays
    /// purely syntactic.
    Literal(Literal),
    /// An already-materialized BSON value. Unlike [`Literal`], this preserves
    /// the exact BSON type (e.g. `Int32` vs `Int64`) and can hold non-textual
    /// values (`DateTime`, `ObjectId`). The Mongo front-end emits these so a
    /// filter literal round-trips with the same type it had in the request —
    /// which matters for index bounds, whose key encoding is type-tagged.
    Value(bson::Bson),
    /// A bare name — resolves against the FROM/JOIN bindings (e.g. `c`, `t`).
    Identifier(String),
    /// `@name` query parameter.
    Parameter(String),
    /// `<base>.<field>` member access.
    Member {
        base: Box<Expression>,
        field: String,
    },
    /// `<base>[<index>]` — array index or object-key access.
    Index {
        base: Box<Expression>,
        index: Box<Expression>,
    },
    Unary {
        op: UnaryOp,
        expr: Box<Expression>,
    },
    Binary {
        op: BinOp,
        lhs: Box<Expression>,
        rhs: Box<Expression>,
    },
    /// `NAME(arg, ...)` — scalar function call (built-in).
    Function {
        name: String,
        args: Vec<Expression>,
    },
    /// `udf.NAME(arg, ...)` — a user-defined-function call. Distinct from
    /// [`Function`](Self::Function): a UDF resolves against the registered UDFs
    /// (the `slate-udf` bag), never the built-in scalar dispatch, and the
    /// `udf.` namespace keeps the two from ever colliding.
    Udf {
        name: String,
        args: Vec<Expression>,
    },
    /// `{ "k": expr, ... }` object literal.
    Object(Vec<(String, Expression)>),
    /// `[ expr, ... ]` array literal.
    Array(Vec<Expression>),

    // ── Mongo-only constructs ───────────────────────────────────
    //
    // These have no SQL syntax — only the Mongo front-end constructs them, to
    // express semantics Cosmos SQL doesn't share (array-distributing paths,
    // multikey matching). Member access / SQL never traverse arrays, so these
    // are kept distinct rather than overloading `Member`/`Function`.
    /// Resolve a dotted `path` against `base`, **distributing over arrays**: an
    /// array applies the remaining path to each element and flattens one level.
    /// Mongo path semantics, used by `distinct` over array paths.
    PathGet {
        base: Box<Expression>,
        path: Vec<String>,
    },
    /// Explicit multikey-array equality: true when an array reachable at the
    /// `.[]` path `index_path` contains `value`. `index_path` is kept verbatim
    /// (e.g. `"tags.[]"`) so the planner can match it to a multikey index.
    MultikeyEq {
        base: Box<Expression>,
        index_path: String,
        value: Box<Expression>,
    },

    /// A subquery used in scalar position — `(SELECT …)`, `EXISTS (…)`, or
    /// `ARRAY (…)`. The inner [`Query`] ranges over an in-document array (its
    /// `FROM x IN <array>`) and may reference the outer row (correlated). The
    /// planner extracts these out of the surrounding expression into a
    /// correlated-apply node, so the evaluators never see this variant directly.
    Subquery {
        query: Box<Query>,
        kind: SubqueryKind,
    },
}

/// How a [`Expression::Subquery`]'s row stream is reduced to a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubqueryKind {
    /// `(SELECT …)` — the single produced value, or undefined if none.
    Scalar,
    /// `EXISTS (…)` — whether the subquery produced any row.
    Exists,
    /// `ARRAY (…)` — the produced values collected into an array.
    Array,
}

/// What [`Expression::shape`] measures: the levels an expression nests, and the
/// subqueries it contains (not counting those inside another subquery).
#[derive(Default)]
struct Shape {
    levels: usize,
    subqueries: usize,
}

impl Expression {
    /// Chain `parts` with `op` (`AND` or `OR`), or `None` if there are none.
    ///
    /// Both operators are associative, undefined operands included, and
    /// short-circuit left to right, so the grouping doesn't change the result.
    /// The tree is [`balanced`], which keeps a long chain shallow enough for the
    /// recursive passes. Don't use it for an operator that isn't associative.
    pub fn chain(op: BinOp, parts: Vec<Expression>) -> Option<Expression> {
        balanced(parts, |lhs, rhs| Expression::Binary {
            op,
            lhs: Box::new(lhs),
            rhs: Box::new(rhs),
        })
    }

    /// Whether this expression nests at most [`MAX_QUERY_DEPTH`] levels. Itself
    /// recurses no deeper than that.
    pub fn within_depth_limit(&self) -> bool {
        self.shape(MAX_QUERY_DEPTH).is_some()
    }

    /// The number of nodes in this expression, subqueries included.
    pub fn node_count(&self) -> usize {
        let mut count = 1;
        self.for_each_child(&mut |child| count += child.node_count());
        count
    }

    /// The [`Shape`] of this expression, or `None` if it nests more than
    /// `budget` levels.
    fn shape(&self, budget: usize) -> Option<Shape> {
        let below = budget.checked_sub(1)?;
        if let Expression::Subquery { query, .. } = self {
            // Two levels: each query pass is a function of its own between the
            // outer expression and the inner ones.
            let levels = query.levels(below.checked_sub(1)?)? + 2;
            return Some(Shape {
                levels,
                subqueries: 1,
            });
        }
        let mut children = Some(Shape::default());
        self.for_each_child(&mut |child| {
            children = children.take().and_then(|seen| {
                let shape = child.shape(below)?;
                Some(Shape {
                    levels: seen.levels.max(shape.levels),
                    subqueries: seen.subqueries + shape.subqueries,
                })
            });
        });
        children.map(|c| Shape {
            levels: c.levels + 1,
            subqueries: c.subqueries,
        })
    }

    /// Call `f` on each direct sub-expression (for a subquery, on each of its
    /// clauses' expressions).
    fn for_each_child(&self, f: &mut dyn FnMut(&Expression)) {
        match self {
            Expression::Literal(_)
            | Expression::Value(_)
            | Expression::Identifier(_)
            | Expression::Parameter(_) => {}
            Expression::Member { base, .. } | Expression::PathGet { base, .. } => f(base),
            Expression::Index { base, index } => {
                f(base);
                f(index);
            }
            Expression::Unary { expr, .. } => f(expr),
            Expression::Binary { lhs, rhs, .. } => {
                f(lhs);
                f(rhs);
            }
            Expression::MultikeyEq { base, value, .. } => {
                f(base);
                f(value);
            }
            Expression::Function { args, .. }
            | Expression::Udf { args, .. }
            | Expression::Array(args) => args.iter().for_each(f),
            Expression::Object(fields) => fields.iter().for_each(|(_, e)| f(e)),
            Expression::Subquery { query, .. } => query.for_each_expr(f),
        }
    }

    /// Add the names of every `@parameter` referenced in this expression
    /// (recursively, without the leading `@`) to `out`.
    pub fn collect_parameters<'a>(&'a self, out: &mut BTreeSet<&'a str>) {
        match self {
            Expression::Parameter(name) => {
                out.insert(name.as_str());
            }
            Expression::Literal(_) | Expression::Value(_) | Expression::Identifier(_) => {}
            Expression::Member { base, .. } | Expression::PathGet { base, .. } => {
                base.collect_parameters(out)
            }
            Expression::Index { base, index } => {
                base.collect_parameters(out);
                index.collect_parameters(out);
            }
            Expression::Unary { expr, .. } => expr.collect_parameters(out),
            Expression::Binary { lhs, rhs, .. } => {
                lhs.collect_parameters(out);
                rhs.collect_parameters(out);
            }
            Expression::MultikeyEq { base, value, .. } => {
                base.collect_parameters(out);
                value.collect_parameters(out);
            }
            Expression::Function { args, .. }
            | Expression::Udf { args, .. }
            | Expression::Array(args) => {
                for e in args {
                    e.collect_parameters(out);
                }
            }
            Expression::Object(fields) => {
                for (_, e) in fields {
                    e.collect_parameters(out);
                }
            }
            // A subquery may reference outer `@params`; descend into it.
            Expression::Subquery { query, .. } => query.collect_parameters(out),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Not,
    Neg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    And,
    Or,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDirection {
    Asc,
    Desc,
}

/// The query API a statement came through, which decides how it compares
/// values.
///
/// Slate serves two query APIs whose value equality and sort order differ, so
/// the comparator is a property of the query's execution, not of the plan. The
/// db layer picks the dialect for the API it was called through and puts it in
/// the query's execution environment. The evaluator then bakes it into the
/// compiled comparisons (`=`, `!=`, the Mongo implicit equality, multikey
/// equality, `ARRAY_CONTAINS` and the set functions) and the
/// `GROUP BY`/`DISTINCT` hashers, and the sort picks its order by it.
///
/// Both dialects compare numbers by value (`1`, `1L`, `1.0` and a decimal `1`
/// are equal), arrays element by element in order, and every other BSON type
/// by exact value. They differ on embedded documents:
///
/// - [`Dialect::Mongo`]: key order is significant. `{a: 1, b: 2}` and
///   `{b: 2, a: 1}` are different values, as in MongoDB, which compares
///   documents field by field in stored (BSON) order.
/// - [`Dialect::Cosmos`]: key order is ignored. JSON objects are unordered in
///   Cosmos DB, so the two documents above are one value (for `=`, `GROUP BY`
///   and `DISTINCT`).
///
/// Sorting depends on the dialect too: `find().sort()` and a sorted `distinct`
/// follow MongoDB's sort order, and `ORDER BY` follows Cosmos DB's (see
/// `slate_eval::sort`). The ordering comparisons (`<`, `<=`, `>`, `>=`) and
/// `MIN`/`MAX` don't.
///
/// For now both dialects use the Cosmos rule for equality; giving
/// [`Dialect::Mongo`] its ordered document equality is planned work (see the
/// roadmap). Only the plumbing is in place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Dialect {
    /// The Mongo-style API (`find`, `distinct`, updates and deletes by filter,
    /// BSON-filter watches).
    Mongo,
    /// The Cosmos DB SQL API (SQL text, SQL watches).
    Cosmos,
}

/// A complete query.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub select: SelectClause,
    /// `SELECT DISTINCT …` — deduplicate the projected result rows by value
    /// (an array value counts as one whole value, matching Cosmos).
    pub distinct: bool,
    /// `FROM …` — `None` for a FROM-less query (`SELECT VALUE 1`), which Cosmos
    /// evaluates exactly once over a single implicit row. `SELECT *` is invalid
    /// without a `FROM` (rejected by the front-end).
    pub from: Option<FromClause>,
    pub filter: Option<Expression>,
    /// `GROUP BY <expr>, …` — empty when absent. Rows are collapsed into one per
    /// distinct tuple of these expressions, and the `SELECT` may then reference
    /// only these expressions or aggregates.
    pub group_by: Vec<Expression>,
    /// `HAVING <expr>` — `None` when absent. A post-aggregation filter over the
    /// group rows: like `SELECT`, it may reference only the group-key expressions
    /// and aggregates (a bare ungrouped column is rejected). Distinct from
    /// `WHERE`, which filters input rows *before* grouping.
    pub having: Option<Expression>,
    pub order_by: Vec<OrderByItem>,
    pub offset: Option<u64>,
    pub limit: Option<u64>,
}

impl Query {
    /// Whether this query nests at most [`MAX_QUERY_DEPTH`] levels, counting
    /// what its plan nests as well: each `JOIN` and each subquery is an operator
    /// wrapped around the ones before it. Itself recurses no deeper than that.
    pub fn within_depth_limit(&self) -> bool {
        self.levels(MAX_QUERY_DEPTH).is_some()
    }

    /// The levels this query nests, or `None` if more than `budget`.
    fn levels(&self, budget: usize) -> Option<usize> {
        let mut deepest = 0;
        let mut operators = 0;
        if let Some(from) = &self.from {
            operators += from.joins.len();
            if let FromSource::Subroot { path, .. } = &from.source {
                // Lowered to the member chain `base.p1.p2…`.
                deepest = path.len() + 1;
            }
        }
        let mut within = true;
        self.for_each_expr(&mut |expr| {
            if !within {
                return;
            }
            match expr.shape(budget) {
                Some(shape) => {
                    deepest = deepest.max(shape.levels);
                    operators += shape.subqueries;
                }
                None => within = false,
            }
        });
        if matches!(self.select, SelectClause::Projections(_)) {
            // Lowered to one object literal around the projected expressions.
            deepest += 1;
        }
        let levels = deepest + operators;
        (within && levels <= budget).then_some(levels)
    }

    /// Call `f` on the top-level expression(s) of every clause.
    fn for_each_expr(&self, f: &mut dyn FnMut(&Expression)) {
        match &self.select {
            SelectClause::Value(e) => f(e),
            SelectClause::Star => {}
            SelectClause::Projections(items) => items.iter().for_each(|it| f(&it.expr)),
        }
        if let Some(from) = &self.from {
            if let FromSource::Array { array, .. } = &from.source {
                f(array);
            }
            from.joins.iter().for_each(|join| f(&join.array));
        }
        self.filter.iter().for_each(&mut *f);
        self.group_by.iter().for_each(&mut *f);
        self.having.iter().for_each(&mut *f);
        self.order_by.iter().for_each(|item| f(&item.expr));
    }

    /// The names of every `@parameter` referenced anywhere in the query — the
    /// projection, `JOIN … IN`/`FROM … IN` array expressions, `WHERE`,
    /// `GROUP BY`, `HAVING`, `ORDER BY`, and any nested subqueries — with the
    /// leading `@` stripped, deduplicated and sorted. Used to validate that a
    /// caller supplied a value for each referenced parameter.
    pub fn parameter_names(&self) -> BTreeSet<&str> {
        let mut out = BTreeSet::new();
        self.collect_parameters(&mut out);
        out
    }

    /// Add every referenced `@parameter` name to `out` (recursing into nested
    /// subqueries). Shared by [`parameter_names`](Self::parameter_names) and the
    /// subquery arm of [`Expression::collect_parameters`].
    pub fn collect_parameters<'a>(&'a self, out: &mut BTreeSet<&'a str>) {
        match &self.select {
            SelectClause::Value(e) => e.collect_parameters(out),
            SelectClause::Star => {}
            SelectClause::Projections(items) => {
                for it in items {
                    it.expr.collect_parameters(out);
                }
            }
        }
        if let Some(from) = &self.from {
            if let FromSource::Array { array, .. } = &from.source {
                array.collect_parameters(out);
            }
            for join in &from.joins {
                join.array.collect_parameters(out);
            }
        }
        if let Some(filter) = &self.filter {
            filter.collect_parameters(out);
        }
        for key in &self.group_by {
            key.collect_parameters(out);
        }
        if let Some(having) = &self.having {
            having.collect_parameters(out);
        }
        for item in &self.order_by {
            item.expr.collect_parameters(out);
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SelectClause {
    /// `SELECT VALUE <expr>` — yields exactly one value per surviving row.
    Value(Expression),
    /// `SELECT *` — yields the whole bound row (the identity projection).
    Star,
    /// `SELECT <expr> [AS <key>], ...` — yields a document of the projected
    /// fields. Each key is resolved by the front-end (the last path segment of
    /// a member access, an explicit `AS`, or a positional `$N` for an unnamed
    /// computed column). Unlike a Mongo find projection, nothing is auto-added
    /// (no primary key) and member values are not trimmed — `SELECT c.address`
    /// yields `{ "address": <the whole sub-document> }`.
    Projections(Vec<SelectItem>),
}

/// One column of a tabular `SELECT` projection: a resolved output `key` and the
/// expression producing its value.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectItem {
    pub key: String,
    pub expr: Expression,
}

impl SelectClause {
    /// Resolve the projection to the single value expression each surviving row
    /// produces: `VALUE e` → `e`; `*` → the row identity (`alias`); a tabular
    /// list → an object literal `{ key: expr, ... }`. `alias` is the `FROM`
    /// alias, used only by `*`.
    pub fn into_value_expr(self, alias: &str) -> Expression {
        match self {
            SelectClause::Value(expr) => expr,
            SelectClause::Star => Expression::Identifier(alias.to_string()),
            SelectClause::Projections(items) => {
                Expression::Object(items.into_iter().map(|it| (it.key, it.expr)).collect())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FromClause {
    pub source: FromSource,
    pub joins: Vec<Join>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FromSource {
    /// `FROM <alias>` — the alias binds to each document of the container
    /// chosen out-of-band by the caller. There is no collection name in the
    /// SQL text (matching Cosmos).
    ImplicitContainer { alias: String },
    /// `FROM <alias> IN <array>` — the alias binds to each element of an array
    /// expression, with no container scan. Used by subqueries, whose source is
    /// an in-document array (correlated) or a literal (uncorrelated).
    Array { alias: String, array: Expression },
    /// `FROM <base>.<path> <alias>` — scope iteration to a sub-path of each
    /// container document: `alias` binds to `base.path` (the whole sub-value,
    /// object or array — no unwinding), one row per document, dropping documents
    /// where the path is undefined. `base` names the container root.
    Subroot {
        base: String,
        path: Vec<String>,
        alias: String,
    },
    // Future: `Collection { name: String, alias: String }` for cross-collection joins.
}

/// `JOIN <alias> IN <array_expr>` — intra-document array unwind.
///
/// This is the Cosmos-compatible join: `array` is evaluated against the
/// current row's bindings and each element produces a new row with `alias`
/// bound to it.
#[derive(Debug, Clone, PartialEq)]
pub struct Join {
    pub alias: String,
    pub array: Expression,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderByItem {
    pub expr: Expression,
    pub direction: SortDirection,
}

/// A single operation to plan — the shared input that every query surface
/// targets and `slate-planner` lowers to a physical plan. `slate-sql` parses
/// SQL text into one; `slate-query` translates a Mongo request into one. Having
/// reads *and* writes share this one type is what lets a single fallible
/// `plan()` serve both surfaces (and keeps them from drifting).
///
/// A statement says *what* to do, free of catalog state: the target collection,
/// its indexes, and its triggers/validators are supplied separately at plan time
/// (so the same statement plans identically wherever it runs). Filter-bearing
/// writes carry the [`Query`] that selects their target documents; the planner
/// lowers that to the read source and wraps it with the write op.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    /// A read: `SELECT …` (SQL) or a Mongo `find`.
    Query(Query),
    /// Insert each document (a primary key is generated when absent).
    Insert { docs: Vec<RawBson> },
    /// Insert-or-(replace|merge) each document by primary key.
    Upsert {
        docs: Vec<RawBson>,
        mode: UpsertMode,
    },
    /// Update the documents `query` selects by applying `assignments`.
    Update {
        query: Query,
        assignments: Vec<Assignment>,
    },
    /// Replace the documents `query` selects with `replacement` (pk preserved).
    Replace {
        query: Query,
        replacement: RawDocumentBuf,
    },
    /// Delete the documents `query` selects.
    Delete { query: Query },
    /// Distinct values of `alias`.`field` among documents matching `predicate`,
    /// flattening array values one level (Mongo `distinct` semantics, which —
    /// unlike SQL `SELECT DISTINCT` — treats each array element as a value).
    Distinct {
        alias: String,
        field: String,
        predicate: Option<Expression>,
        sort: Option<SortDirection>,
        skip: Option<u64>,
        take: Option<u64>,
    },
}

/// How an upsert writes over an existing document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpsertMode {
    /// Overwrite the existing document entirely (preserving its primary key).
    Replace,
    /// Field-merge the new document into the existing one.
    Merge,
}

/// One field assignment of a [`Statement::Update`]: write `value` to the dotted
/// `path` on each matched document. `value` is an ordinary [`Expression`]
/// evaluated against the current document, so the Mongo operators reduce to it:
/// `$set` → a literal, `$inc` → `inc(path, k)`, `$push` → `rpush(path, v)`. A
/// `value` that evaluates to *undefined* removes the field (so `$unset` is
/// `= undefined`, and `$rename` desugars to two assignments).
///
/// `op` records which update operator produced the assignment. The functions
/// `$inc`/`$push`/`$lpush`/`$pop` desugar to return *undefined* on a value of the
/// wrong type (like every SQL function), so the update path uses `op` to tell
/// "the operator rejected the stored value" (an error) from "remove the field".
#[derive(Debug, Clone, PartialEq)]
pub struct Assignment {
    pub path: Vec<String>,
    pub value: Expression,
    pub op: UpdateOp,
}

/// The update operator an [`Assignment`] came from. It decides what an
/// *undefined* result means and which stored types the operator accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateOp {
    /// `$set` (or a bare field): write the value.
    Set,
    /// `$unset`: remove the field.
    Unset,
    /// `$inc`: the stored value must be a number (or missing).
    Inc,
    /// `$push`: the stored value must be an array (or missing).
    Push,
    /// `$lpush`: the stored value must be an array (or missing).
    LPush,
    /// `$pop`: the stored value must be an array (or missing).
    Pop,
    /// `$rename`'s write to the new field. An undefined value (the source is
    /// missing) leaves the target alone instead of removing it.
    RenameTarget,
    /// `$rename`'s removal of the old field.
    RenameSource,
}

impl UpdateOp {
    /// The Mongo operator name (`"$inc"`), for error messages.
    pub fn name(self) -> &'static str {
        match self {
            UpdateOp::Set => "$set",
            UpdateOp::Unset => "$unset",
            UpdateOp::Inc => "$inc",
            UpdateOp::Push => "$push",
            UpdateOp::LPush => "$lpush",
            UpdateOp::Pop => "$pop",
            UpdateOp::RenameTarget | UpdateOp::RenameSource => "$rename",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn param(n: &str) -> Expression {
        Expression::Parameter(n.into())
    }

    /// An expression of exactly `n` levels.
    fn nested(n: usize) -> Expression {
        (1..n).fold(param("p"), |e, _| Expression::Unary {
            op: UnaryOp::Not,
            expr: Box::new(e),
        })
    }

    fn select(expr: Expression) -> Query {
        Query {
            select: SelectClause::Value(expr),
            distinct: false,
            from: None,
            filter: None,
            group_by: vec![],
            having: None,
            order_by: vec![],
            offset: None,
            limit: None,
        }
    }

    #[test]
    fn balanced_keeps_order_and_pairs_the_first_two() {
        let group = |n: usize| {
            let parts = (0..n).map(|i| i.to_string()).collect();
            balanced(parts, |a, b| format!("({a} {b})"))
        };
        assert_eq!(group(0), None);
        assert_eq!(group(1).as_deref(), Some("0"));
        assert_eq!(group(2).as_deref(), Some("(0 1)"));
        assert_eq!(group(3).as_deref(), Some("((0 1) 2)"));
        assert_eq!(group(5).as_deref(), Some("(((0 1) (2 3)) 4)"));
    }

    #[test]
    fn a_chain_nests_by_the_logarithm_of_its_length() {
        let parts = (0..20_000).map(|_| param("p")).collect();
        let shape = Expression::chain(BinOp::Or, parts)
            .and_then(|e| e.shape(MAX_QUERY_DEPTH))
            .unwrap();
        assert_eq!(shape.levels, 16); // 15 levels of OR, then the leaf
    }

    #[test]
    fn depth_limit_is_exact() {
        assert!(nested(MAX_QUERY_DEPTH).within_depth_limit());
        assert!(!nested(MAX_QUERY_DEPTH + 1).within_depth_limit());
        assert!(select(nested(MAX_QUERY_DEPTH)).within_depth_limit());
        assert!(!select(nested(MAX_QUERY_DEPTH + 1)).within_depth_limit());
    }

    /// Joins and subqueries stack plan operators, so they add up instead of
    /// taking the deepest one.
    #[test]
    fn depth_counts_joins_and_subqueries() {
        let sub = |e| Expression::Subquery {
            query: Box::new(select(e)),
            kind: SubqueryKind::Scalar,
        };
        // Two levels for the subquery, one for its leaf, one operator.
        assert_eq!(select(sub(param("p"))).levels(MAX_QUERY_DEPTH), Some(4));
        let siblings = |n| select(Expression::Array((0..n).map(|_| sub(param("p"))).collect()));
        assert_eq!(siblings(3).levels(MAX_QUERY_DEPTH), Some(1 + 3 + 3));
        assert!(!siblings(MAX_QUERY_DEPTH).within_depth_limit());

        let mut joined = select(param("p"));
        joined.from = Some(FromClause {
            source: FromSource::ImplicitContainer { alias: "c".into() },
            joins: (0..MAX_QUERY_DEPTH)
                .map(|_| Join {
                    alias: "j".into(),
                    array: param("p"),
                })
                .collect(),
        });
        assert!(!joined.within_depth_limit());
    }

    #[test]
    fn collect_parameters_walks_nested_expressions() {
        // (@a + c.x) OR F(@b, [@c, @a]) — three distinct names, `a` repeated.
        let expr = Expression::Binary {
            op: BinOp::Or,
            lhs: Box::new(Expression::Binary {
                op: BinOp::Add,
                lhs: Box::new(param("a")),
                rhs: Box::new(Expression::Member {
                    base: Box::new(Expression::Identifier("c".into())),
                    field: "x".into(),
                }),
            }),
            rhs: Box::new(Expression::Function {
                name: "F".into(),
                args: vec![param("b"), Expression::Array(vec![param("c"), param("a")])],
            }),
        };
        let mut out = BTreeSet::new();
        expr.collect_parameters(&mut out);
        assert_eq!(out.into_iter().collect::<Vec<_>>(), vec!["a", "b", "c"]);
    }

    #[test]
    fn parameter_names_covers_all_clauses() {
        let q = Query {
            select: SelectClause::Value(param("sel")),
            distinct: false,
            from: Some(FromClause {
                source: FromSource::ImplicitContainer { alias: "c".into() },
                joins: vec![Join {
                    alias: "t".into(),
                    array: param("arr"),
                }],
            }),
            filter: Some(param("flt")),
            group_by: vec![param("grp")],
            having: Some(param("hav")),
            order_by: vec![OrderByItem {
                expr: param("ord"),
                direction: SortDirection::Asc,
            }],
            offset: None,
            limit: None,
        };
        assert_eq!(
            q.parameter_names().into_iter().collect::<Vec<_>>(),
            vec!["arr", "flt", "grp", "hav", "ord", "sel"]
        );
    }
}
