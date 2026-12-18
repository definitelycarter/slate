//! Validation: the semantic checks Cosmos applies before a query is planned.
//!
//! [`validate_bindings`] rejects unqualified identifiers (every property
//! reference must be bound, like `c.x`); [`validate_grouping`] enforces the
//! `GROUP BY` / aggregate column rule; [`validate_udfs`] rejects a `udf.NAME`
//! not bound on the collection, and [`validate_functions`] a plain function name
//! that is not a builtin. All run before [`lower`](crate::lower) and surface a
//! [`PlanError`]. The aggregate-detection helpers live here too, shared with
//! lowering's group/aggregate rewrite.

use std::collections::HashMap;

use slate_ast::{Expression, FromSource, Query, SelectClause};

use crate::lower::DOCUMENTID;

/// A query the planner accepts syntactically but cannot plan.
#[derive(Debug, Clone, PartialEq)]
pub struct PlanError {
    pub message: String,
}

/// Reject unqualified identifiers (Cosmos requires every property reference to be
/// bound — `SELECT id FROM c` is invalid; it must be `c.id`). An identifier is
/// valid only if it names a binding in scope (the `FROM`/`JOIN` aliases, plus the
/// enclosing aliases inside a subquery) or one of the special value words.
pub fn validate_bindings(query: &Query) -> Result<(), PlanError> {
    check_query(query, &[])
}

/// `undefined`/`NaN`/`Infinity` are value words, not bound identifiers — Cosmos
/// accepts them anywhere a value is expected.
fn is_special_ident(name: &str) -> bool {
    matches!(name, "undefined" | "NaN" | "Infinity")
}

fn check_query(query: &Query, outer: &[&str]) -> Result<(), PlanError> {
    let mut scope: Vec<&str> = outer.to_vec();
    if let Some(from) = &query.from {
        match &from.source {
            FromSource::ImplicitContainer { alias } => scope.push(alias),
            // The array is evaluated before its alias is bound.
            FromSource::Array { alias, array } => {
                check_expr(array, &scope)?;
                scope.push(alias);
            }
            // `base` names the container root (valid by construction); only the
            // bound `alias` enters scope for the rest of the query.
            FromSource::Subroot { alias, .. } => scope.push(alias),
        }
        for join in &from.joins {
            check_expr(&join.array, &scope)?;
            scope.push(&join.alias);
        }
    }
    match &query.select {
        SelectClause::Star => {}
        SelectClause::Value(e) => check_expr(e, &scope)?,
        SelectClause::Projections(items) => {
            for it in items {
                check_expr(&it.expr, &scope)?;
            }
        }
    }
    if let Some(f) = &query.filter {
        check_expr(f, &scope)?;
    }
    for k in &query.group_by {
        check_expr(k, &scope)?;
    }
    if let Some(having) = &query.having {
        check_expr(having, &scope)?;
    }
    for o in &query.order_by {
        check_expr(&o.expr, &scope)?;
    }
    Ok(())
}

fn check_expr(expr: &Expression, scope: &[&str]) -> Result<(), PlanError> {
    match expr {
        Expression::Identifier(name) => {
            if scope.contains(&name.as_str()) || is_special_ident(name) || name.starts_with('$') {
                Ok(())
            } else {
                Err(PlanError {
                    message: format!(
                        "unqualified identifier `{name}` — Cosmos requires a bound path \
                         (did you mean an alias like `c.{name}`?)"
                    ),
                })
            }
        }
        Expression::Subquery { query, .. } => check_query(query, scope),
        Expression::Member { base, .. } => check_expr(base, scope),
        Expression::Index { base, index } => {
            check_expr(base, scope)?;
            check_expr(index, scope)
        }
        Expression::Unary { expr, .. } => check_expr(expr, scope),
        Expression::Binary { lhs, rhs, .. } => {
            check_expr(lhs, scope)?;
            check_expr(rhs, scope)
        }
        Expression::Function { args, .. } | Expression::Udf { args, .. } => {
            for a in args {
                check_expr(a, scope)?;
            }
            Ok(())
        }
        Expression::Object(fields) => {
            for (_, v) in fields {
                check_expr(v, scope)?;
            }
            Ok(())
        }
        Expression::Array(items) => {
            for i in items {
                check_expr(i, scope)?;
            }
            Ok(())
        }
        Expression::PathGet { base, .. } => check_expr(base, scope),
        Expression::MultikeyEq { base, value, .. } => {
            check_expr(base, scope)?;
            check_expr(value, scope)
        }
        // Literals, pre-converted values, and `@parameter`s bind no identifier.
        Expression::Literal(_) | Expression::Value(_) | Expression::Parameter(_) => Ok(()),
    }
}

/// Reject any `udf.NAME` reference whose name is not bound on the collection.
/// `udfs` is the per-query binding map (`query_name -> native_name`) the caller
/// resolved from the catalog (via [`PlanContext`](crate::PlanContext)). A
/// dangling reference is caught here, at plan build, before any row is touched —
/// the same point triggers/validators resolve. The native name itself is looked
/// up later, in the executor's bag.
pub fn validate_udfs(query: &Query, udfs: &HashMap<String, String>) -> Result<(), PlanError> {
    check_query_calls(query, &|callee| match callee {
        Callee::Udf(name) => udfs.contains_key(name),
        Callee::Builtin(_) => true,
    })
    .map_err(|name| PlanError {
        message: format!("user-defined function `udf.{name}` is not bound on this collection"),
    })
}

/// Reject a plain function call (`NAME(...)`, not `udf.NAME(...)`) whose name
/// is not a builtin, in every clause. The evaluator would report it only when a
/// row reaches the call, so on an empty collection (or one no row reaches it in)
/// the typo would pass. Builtin names come from
/// [`slate_eval::functions::is_builtin`], the list the evaluator dispatches on,
/// plus the planner-only `DOCUMENTID` (desugared during lowering). Only the name
/// is checked: a wrong argument count is still reported per row (#104). The message
/// upper-cases the name, as the evaluator's does.
pub fn validate_functions(query: &Query) -> Result<(), PlanError> {
    check_query_calls(query, &accept_known_function).map_err(|name| PlanError {
        message: format!("unknown function: {}", name.to_ascii_uppercase()),
    })
}

/// The name of the first plain function call anywhere in `expr` (including
/// inside function arguments and subqueries) that [`validate_functions`] would
/// reject, or `None` if every name is known. For surfaces that compile an
/// expression without planning a query, such as a watch filter.
pub fn find_unknown_function(expr: &Expression) -> Option<&str> {
    check_expr_calls(expr, &accept_known_function).err()
}

/// The [`validate_functions`] rule: a plain call must name a builtin; `udf.NAME`
/// calls are left to [`validate_udfs`].
fn accept_known_function(callee: Callee<'_>) -> bool {
    match callee {
        Callee::Builtin(name) => {
            slate_eval::functions::is_builtin(name) || name.eq_ignore_ascii_case(DOCUMENTID)
        }
        Callee::Udf(_) => true,
    }
}

/// The name of the first `udf.NAME` call anywhere in `expr` (including inside
/// function arguments and subqueries), or `None` if it calls no UDF. For
/// surfaces that cannot resolve UDFs at all, such as a watch filter.
pub fn find_udf(expr: &Expression) -> Option<&str> {
    check_expr_calls(expr, &|callee| matches!(callee, Callee::Builtin(_))).err()
}

/// A function call the [`check_query_calls`] walker offers to its `accept`
/// predicate: a plain `NAME(...)` or a `udf.NAME(...)`, with its name.
enum Callee<'a> {
    Builtin(&'a str),
    Udf(&'a str),
}

/// The call walker shared by [`validate_udfs`], [`validate_functions`] and
/// [`find_udf`]: fails with the name of the first call (in any clause, function
/// argument or subquery) that `accept` rejects.
fn check_query_calls<'a>(
    query: &'a Query,
    accept: &dyn Fn(Callee<'_>) -> bool,
) -> Result<(), &'a str> {
    if let Some(from) = &query.from {
        if let FromSource::Array { array, .. } = &from.source {
            check_expr_calls(array, accept)?;
        }
        for join in &from.joins {
            check_expr_calls(&join.array, accept)?;
        }
    }
    match &query.select {
        SelectClause::Star => {}
        SelectClause::Value(e) => check_expr_calls(e, accept)?,
        SelectClause::Projections(items) => {
            for it in items {
                check_expr_calls(&it.expr, accept)?;
            }
        }
    }
    if let Some(f) = &query.filter {
        check_expr_calls(f, accept)?;
    }
    for k in &query.group_by {
        check_expr_calls(k, accept)?;
    }
    if let Some(having) = &query.having {
        check_expr_calls(having, accept)?;
    }
    for o in &query.order_by {
        check_expr_calls(&o.expr, accept)?;
    }
    Ok(())
}

fn check_expr_calls<'a>(
    expr: &'a Expression,
    accept: &dyn Fn(Callee<'_>) -> bool,
) -> Result<(), &'a str> {
    match expr {
        Expression::Udf { name, args } => {
            if !accept(Callee::Udf(name)) {
                return Err(name);
            }
            for a in args {
                check_expr_calls(a, accept)?;
            }
            Ok(())
        }
        Expression::Function { name, args } => {
            if !accept(Callee::Builtin(name)) {
                return Err(name);
            }
            for a in args {
                check_expr_calls(a, accept)?;
            }
            Ok(())
        }
        Expression::Array(args) => {
            for a in args {
                check_expr_calls(a, accept)?;
            }
            Ok(())
        }
        Expression::Member { base, .. } | Expression::PathGet { base, .. } => {
            check_expr_calls(base, accept)
        }
        Expression::Index { base, index } => {
            check_expr_calls(base, accept)?;
            check_expr_calls(index, accept)
        }
        Expression::Unary { expr, .. } => check_expr_calls(expr, accept),
        Expression::Binary { lhs, rhs, .. } => {
            check_expr_calls(lhs, accept)?;
            check_expr_calls(rhs, accept)
        }
        Expression::MultikeyEq { base, value, .. } => {
            check_expr_calls(base, accept)?;
            check_expr_calls(value, accept)
        }
        Expression::Object(fields) => {
            for (_, v) in fields {
                check_expr_calls(v, accept)?;
            }
            Ok(())
        }
        Expression::Subquery { query, .. } => check_query_calls(query, accept),
        Expression::Literal(_)
        | Expression::Value(_)
        | Expression::Identifier(_)
        | Expression::Parameter(_) => Ok(()),
    }
}

/// Enforce the `GROUP BY`/aggregate column rule (Cosmos): when a query groups or
/// aggregates, every projected — and `ORDER BY` — expression must be built from
/// the group keys, aggregates, and constants. A bare row reference (a column
/// neither grouped nor inside an aggregate) is rejected, as is `SELECT *`. Any
/// `HAVING` counts as grouping.
///
/// The rule applies to every subquery too, in any clause and at any depth, so a
/// subquery is rejected exactly when the same query at the top level would be.
pub fn validate_grouping(query: &Query) -> Result<(), PlanError> {
    check_query_grouping(query)?;
    for_each_query_expr(query, &mut check_subquery_grouping)
}

/// Run [`validate_grouping`] on every subquery inside `expr`.
fn check_subquery_grouping(expr: &Expression) -> Result<(), PlanError> {
    match expr {
        Expression::Subquery { query, .. } => validate_grouping(query),
        Expression::Member { base, .. } | Expression::PathGet { base, .. } => {
            check_subquery_grouping(base)
        }
        Expression::Index { base, index } => {
            check_subquery_grouping(base)?;
            check_subquery_grouping(index)
        }
        Expression::Unary { expr, .. } => check_subquery_grouping(expr),
        Expression::Binary { lhs, rhs, .. } => {
            check_subquery_grouping(lhs)?;
            check_subquery_grouping(rhs)
        }
        Expression::MultikeyEq { base, value, .. } => {
            check_subquery_grouping(base)?;
            check_subquery_grouping(value)
        }
        Expression::Function { args, .. }
        | Expression::Udf { args, .. }
        | Expression::Array(args) => args.iter().try_for_each(check_subquery_grouping),
        Expression::Object(fields) => fields
            .iter()
            .try_for_each(|(_, v)| check_subquery_grouping(v)),
        Expression::Literal(_)
        | Expression::Value(_)
        | Expression::Identifier(_)
        | Expression::Parameter(_) => Ok(()),
    }
}

/// Call `f` on each top-level expression of `query`'s clauses: the `FROM` and
/// `JOIN` arrays, the projection, `WHERE`, `GROUP BY`, `HAVING` and `ORDER BY`.
fn for_each_query_expr(
    query: &Query,
    f: &mut dyn FnMut(&Expression) -> Result<(), PlanError>,
) -> Result<(), PlanError> {
    if let Some(from) = &query.from {
        if let FromSource::Array { array, .. } = &from.source {
            f(array)?;
        }
        for join in &from.joins {
            f(&join.array)?;
        }
    }
    match &query.select {
        SelectClause::Star => {}
        SelectClause::Value(e) => f(e)?,
        SelectClause::Projections(items) => {
            for it in items {
                f(&it.expr)?;
            }
        }
    }
    if let Some(filter) = &query.filter {
        f(filter)?;
    }
    for k in &query.group_by {
        f(k)?;
    }
    if let Some(having) = &query.having {
        f(having)?;
    }
    for o in &query.order_by {
        f(&o.expr)?;
    }
    Ok(())
}

/// The grouping rule for one query level, without descending into subqueries.
fn check_query_grouping(query: &Query) -> Result<(), PlanError> {
    let grouping = !query.group_by.is_empty()
        || select_has_aggregate(&query.select)
        || query.having.is_some()
        || query.order_by.iter().any(|i| contains_aggregate(&i.expr));
    if !grouping {
        return Ok(());
    }

    // FROM-less aggregate (e.g. `SELECT COUNT(1)`) has no row bindings.
    let mut bindings: Vec<&str> = Vec::new();
    if let Some(from) = &query.from {
        match &from.source {
            FromSource::ImplicitContainer { alias }
            | FromSource::Array { alias, .. }
            | FromSource::Subroot { alias, .. } => bindings.push(alias.as_str()),
        }
        for join in &from.joins {
            bindings.push(join.alias.as_str());
        }
    }

    match &query.select {
        SelectClause::Star => {
            return Err(PlanError {
                message: "SELECT * is not allowed with GROUP BY or aggregates".into(),
            });
        }
        SelectClause::Value(e) => check_grounded(e, &query.group_by, &bindings)?,
        SelectClause::Projections(items) => {
            for it in items {
                check_grounded(&it.expr, &query.group_by, &bindings)?;
            }
        }
    }
    // HAVING runs after grouping, so — like the projection — it may reference only
    // the group keys and aggregates (a bare ungrouped column is rejected).
    if let Some(having) = &query.having {
        check_grounded(having, &query.group_by, &bindings)?;
    }
    for item in &query.order_by {
        check_grounded(&item.expr, &query.group_by, &bindings)?;
    }
    Ok(())
}

/// Whether the projection contains an aggregate call.
fn select_has_aggregate(select: &SelectClause) -> bool {
    match select {
        SelectClause::Value(e) => contains_aggregate(e),
        SelectClause::Projections(items) => items.iter().any(|it| contains_aggregate(&it.expr)),
        SelectClause::Star => false,
    }
}

/// Check one expression against the grouping rule: it's fine if it equals a
/// group key, is an aggregate call (its arguments are evaluated per row, so we
/// don't descend), or is built only from constants and such. A reference to a
/// binding (the `FROM`/`JOIN` alias) that isn't a group key is the violation.
fn check_grounded(
    expr: &Expression,
    group_keys: &[Expression],
    bindings: &[&str],
) -> Result<(), PlanError> {
    if group_keys.iter().any(|k| k == expr) {
        return Ok(());
    }
    match expr {
        Expression::Function { name, .. } if is_aggregate_name(name) => Ok(()),
        // A subquery is self-contained (its inner correlation is its own scope),
        // like an aggregate — it's a valid grouped projection.
        Expression::Subquery { .. } => Ok(()),
        Expression::Identifier(name) if bindings.contains(&name.as_str()) => Err(PlanError {
            message: format!("'{name}' must appear in GROUP BY or be used in an aggregate"),
        }),
        Expression::Identifier(_)
        | Expression::Literal(_)
        | Expression::Value(_)
        | Expression::Parameter(_) => Ok(()),
        Expression::Member { base, .. } | Expression::PathGet { base, .. } => {
            check_grounded(base, group_keys, bindings)
        }
        Expression::Index { base, index } => {
            check_grounded(base, group_keys, bindings)?;
            check_grounded(index, group_keys, bindings)
        }
        Expression::Unary { expr, .. } => check_grounded(expr, group_keys, bindings),
        Expression::Binary { lhs, rhs, .. } => {
            check_grounded(lhs, group_keys, bindings)?;
            check_grounded(rhs, group_keys, bindings)
        }
        Expression::MultikeyEq { base, value, .. } => {
            check_grounded(base, group_keys, bindings)?;
            check_grounded(value, group_keys, bindings)
        }
        Expression::Function { args, .. } | Expression::Udf { args, .. } => {
            for a in args {
                check_grounded(a, group_keys, bindings)?;
            }
            Ok(())
        }
        Expression::Object(fields) => {
            for (_, v) in fields {
                check_grounded(v, group_keys, bindings)?;
            }
            Ok(())
        }
        Expression::Array(items) => {
            for i in items {
                check_grounded(i, group_keys, bindings)?;
            }
            Ok(())
        }
    }
}

/// Whether `name` (case-insensitive) is an aggregate function. `ARRAY_AGG` and
/// its synonym `COLLECT` gather a group's values into an array.
pub(crate) fn is_aggregate_name(name: &str) -> bool {
    matches!(
        name.to_ascii_uppercase().as_str(),
        "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "ARRAY_AGG" | "COLLECT"
    )
}

/// Read-only check for whether `expr` mentions any aggregate, so lowering can
/// skip the (allocating) rewrite for the common non-aggregate projection.
pub(crate) fn contains_aggregate(expr: &Expression) -> bool {
    match expr {
        Expression::Function { name, args } => {
            is_aggregate_name(name) || args.iter().any(contains_aggregate)
        }
        Expression::Udf { args, .. } => args.iter().any(contains_aggregate),
        Expression::Binary { lhs, rhs, .. } => contains_aggregate(lhs) || contains_aggregate(rhs),
        Expression::Unary { expr, .. } => contains_aggregate(expr),
        Expression::Member { base, .. } => contains_aggregate(base),
        Expression::Index { base, index } => contains_aggregate(base) || contains_aggregate(index),
        Expression::Object(fields) => fields.iter().any(|(_, v)| contains_aggregate(v)),
        Expression::Array(items) => items.iter().any(contains_aggregate),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter(sql: &str) -> Expression {
        slate_sql::parse(sql).unwrap().filter.unwrap()
    }

    #[test]
    fn find_udf_reports_the_first_call_anywhere_in_the_tree() {
        assert_eq!(
            find_udf(&filter("SELECT * FROM c WHERE udf.f(c.x) = 1")),
            Some("f")
        );
        assert_eq!(
            find_udf(&filter("SELECT * FROM c WHERE ABS(udf.g(c.x)) = 1")),
            Some("g")
        );
        assert_eq!(
            find_udf(&filter(
                "SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags WHERE udf.h(t))"
            )),
            Some("h")
        );
        assert_eq!(
            find_udf(&filter(
                "SELECT * FROM c WHERE c.a > 1 AND [1, udf.k(c.b)][1] = 2"
            )),
            Some("k")
        );
    }

    fn functions(sql: &str) -> Result<(), PlanError> {
        validate_functions(&slate_sql::parse(sql).unwrap())
    }

    #[test]
    fn validate_functions_rejects_an_unknown_name_in_every_clause() {
        for sql in [
            "SELECT NOSUCHFN(c.a) FROM c",
            "SELECT VALUE NOSUCHFN(c.a) FROM c",
            "SELECT * FROM c WHERE NOSUCHFN(c.a)",
            "SELECT * FROM c WHERE ABS(NOSUCHFN(c.a)) = 1",
            "SELECT * FROM c WHERE udf.f(NOSUCHFN(c.a))",
            "SELECT c.k FROM c GROUP BY NOSUCHFN(c.k)",
            "SELECT COUNT(1) FROM c GROUP BY c.k HAVING NOSUCHFN(c.k)",
            "SELECT * FROM c ORDER BY NOSUCHFN(c.a)",
            "SELECT * FROM c JOIN t IN NOSUCHFN(c.tags)",
            "SELECT * FROM t IN NOSUCHFN([1])",
            "SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags WHERE NOSUCHFN(t))",
            "SELECT [1, {a: NOSUCHFN(c.a)}] FROM c",
        ] {
            let err = functions(sql).unwrap_err();
            assert_eq!(err.message, "unknown function: NOSUCHFN", "{sql}");
        }
        // The message upper-cases the name, like the evaluator's.
        assert_eq!(
            functions("SELECT VALUE nosuchFn(c.a) FROM c")
                .unwrap_err()
                .message,
            "unknown function: NOSUCHFN"
        );
    }

    #[test]
    fn validate_functions_accepts_every_kind_of_builtin() {
        for sql in [
            "SELECT VALUE upper(c.a) FROM c",
            "SELECT VALUE CONCAT(LOWER(c.a), 'x') FROM c",
            "SELECT VALUE COUNT(1) FROM c",
            "SELECT VALUE array_agg(c.a) FROM c",
            "SELECT VALUE GETCURRENTDATETIME() FROM c",
            "SELECT VALUE RAND() FROM c",
            "SELECT VALUE DOCUMENTID(c) FROM c",
            "SELECT * FROM c WHERE IS_DEFINED(c.a) AND ARRAY_CONTAINS(c.t, 1)",
            "SELECT * FROM c WHERE REGEXMATCH(c.s, 'a.*')",
            "SELECT * FROM c WHERE c.s LIKE 'a%'",
            "SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags)",
            "SELECT VALUE ARRAY(SELECT VALUE t FROM t IN c.tags) FROM c",
            // UDF names are `validate_udfs`'s concern, not this check's.
            "SELECT VALUE udf.nosuch(c.a) FROM c",
        ] {
            assert_eq!(functions(sql), Ok(()), "{sql}");
        }
    }

    #[test]
    fn validate_functions_does_not_check_arity() {
        // A wrong argument count for a known name is still reported per row.
        // Rejecting it at plan time is tracked in #104.
        assert_eq!(functions("SELECT VALUE ABS(1, 2) FROM c"), Ok(()));
    }

    #[test]
    fn validate_udfs_ignores_builtin_names() {
        let q = slate_sql::parse("SELECT VALUE NOSUCHFN(udf.f(c.a)) FROM c").unwrap();
        let bound = HashMap::from([("f".to_string(), "native_f".to_string())]);
        assert_eq!(validate_udfs(&q, &bound), Ok(()));
        let err = validate_udfs(&q, &HashMap::new()).unwrap_err();
        assert!(err.message.contains("udf.f"), "{err:?}");
    }

    #[test]
    fn find_unknown_function_reports_the_first_unknown_name_anywhere() {
        assert_eq!(
            find_unknown_function(&filter("SELECT * FROM c WHERE NOSUCHFN(c.x)")),
            Some("NOSUCHFN")
        );
        assert_eq!(
            find_unknown_function(&filter("SELECT * FROM c WHERE ABS(nosuch(c.x)) = 1")),
            Some("nosuch")
        );
        assert_eq!(
            find_unknown_function(&filter(
                "SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags WHERE BAD(t))"
            )),
            Some("BAD")
        );
        assert_eq!(
            find_unknown_function(&filter(
                "SELECT * FROM c WHERE UPPER(c.s) = 'A' AND udf.f(c.x) AND IS_DEFINED(c.y)"
            )),
            None
        );
    }

    #[test]
    fn find_udf_is_none_without_a_udf_call() {
        assert_eq!(
            find_udf(&filter("SELECT * FROM c WHERE ABS(c.x) = 1 AND c.udf = 2")),
            None
        );
    }

    fn grouping(sql: &str) -> Result<(), PlanError> {
        validate_grouping(&slate_sql::parse(sql).unwrap())
    }

    #[test]
    fn validate_grouping_rejects_an_ungrouped_column_in_a_subquery_anywhere() {
        // `t` is neither grouped nor aggregated inside a grouping subquery. Each
        // clause a subquery can sit in, and a nested subquery, is checked.
        for sql in [
            // ARRAY(...) in the projection, with a HAVING that has no aggregate.
            "SELECT VALUE ARRAY(SELECT VALUE t FROM t IN c.tags HAVING t > 1) FROM c",
            // ...and with an aggregate in the HAVING (rejected on main only at the
            // top level).
            "SELECT VALUE ARRAY(SELECT VALUE t FROM t IN c.tags HAVING COUNT(1) > 0) FROM c",
            // A scalar subquery.
            "SELECT VALUE (SELECT VALUE t FROM t IN c.tags HAVING true) FROM c",
            // EXISTS in WHERE.
            "SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags HAVING t > 3)",
            // A projected column next to an aggregate, with no HAVING.
            "SELECT * FROM c WHERE EXISTS(SELECT VALUE [t, COUNT(1)] FROM t IN c.tags)",
            // A subquery as the FROM array and as a JOIN array.
            "SELECT VALUE t FROM t IN (SELECT VALUE u FROM u IN [1, 2] HAVING true)",
            "SELECT VALUE c FROM c JOIN t IN (SELECT VALUE u FROM u IN c.tags HAVING true)",
            // GROUP BY, HAVING and ORDER BY of the outer query.
            "SELECT VALUE COUNT(1) FROM c GROUP BY (SELECT VALUE t FROM t IN c.tags HAVING true)",
            "SELECT VALUE COUNT(1) FROM c HAVING EXISTS(SELECT VALUE t FROM t IN [1] HAVING true)",
            "SELECT VALUE c FROM c ORDER BY (SELECT VALUE t FROM t IN c.tags HAVING true)",
            // A subquery nested in a subquery.
            "SELECT VALUE ARRAY(SELECT VALUE ARRAY(SELECT VALUE u FROM u IN c.tags HAVING u > 1) \
             FROM t IN c.tags) FROM c",
        ] {
            assert!(grouping(sql).is_err(), "should be rejected: {sql}");
        }
    }

    #[test]
    fn validate_grouping_accepts_valid_subqueries() {
        for sql in [
            "SELECT VALUE ARRAY(SELECT VALUE COUNT(1) FROM t IN c.tags HAVING COUNT(1) > 0) FROM c",
            "SELECT VALUE (SELECT VALUE COUNT(1) FROM t IN c.tags) FROM c",
            "SELECT VALUE ARRAY(SELECT VALUE t FROM t IN c.tags WHERE t > 1) FROM c",
            "SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t > 3)",
            // A grouped subquery may use the outer alias: it is one value per
            // outer row, not a column of the grouped input.
            "SELECT VALUE ARRAY(SELECT VALUE [t, c.name] FROM t IN c.tags GROUP BY t) FROM c",
            // A valid grouped subquery nested in a valid subquery.
            "SELECT VALUE ARRAY(SELECT VALUE (SELECT VALUE COUNT(1) FROM u IN c.tags) \
             FROM t IN c.tags) FROM c",
        ] {
            assert!(grouping(sql).is_ok(), "should be accepted: {sql}");
        }
    }
}
