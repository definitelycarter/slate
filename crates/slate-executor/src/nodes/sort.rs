//! The `Sort` node — `ORDER BY <expr> [ASC|DESC], ...`.
//!
//! A *blocking* transform: it buffers the whole source, evaluates each row's
//! sort keys against the row environment with the shared evaluator,
//! sorts, then emits. The keys are compiled once per execution (see
//! `raweval::compile`), so they resolve `udf.*` calls exactly as `WHERE` does.
//! Because it consumes the source eagerly (which can fail), its `execute` is
//! fallible. The query's dialect picks the sort order: MongoDB's for `find` and
//! `distinct`, Cosmos DB's for SQL (see `slate_eval::sort`).

use bson::RawBson;
use slate_ast::OrderByItem;
use slate_eval::raweval::{self, Compiled};
use slate_eval::sort::{SortKey, compare_keys};
use slate_planner::RowBinding;

use super::env::{sole_alias, with_row_env};
use crate::budget::{self, Ticker};
use crate::{ExecEnv, ExecError, ValueIter};

/// Buffer, sort by `keys` (evaluated against each row environment), emit.
pub(crate) fn execute<'a>(
    keys: Vec<OrderByItem>,
    binding: RowBinding,
    source: ValueIter<'a>,
    env: ExecEnv<'a>,
) -> Result<ValueIter<'a>, ExecError> {
    // Compile the key expressions once; each row evaluates the resolved form.
    let programs: Vec<Compiled> = keys
        .iter()
        .map(|key| raweval::compile(&key.expr, sole_alias(&binding), env.compile_ctx()))
        .collect();
    let mut rows: Vec<(Vec<SortKey>, RawBson)> = Vec::new();
    for item in source {
        // Undefined upstream rows are dropped (they'd be dropped at the
        // output boundary anyway).
        let Some(row) = item? else { continue };
        let key_values = eval_keys(&row, &binding, &keys, &programs, &env)?;
        rows.push((key_values, row));
        // OOM guard: cap the buffered rows (Resource Limits RFC, B).
        budget::check_cap(rows.len(), env.materialization_cap, "Sort")?;
    }

    rows.sort_by(|a, b| compare_keys(&a.0, &b.0, &keys, env.dialect));

    // The source is drained, so its deadline checks are over. Keep checking here
    // for the work the nodes above do per row.
    let mut ticker = Ticker::new(env.deadline);
    Ok(Box::new(rows.into_iter().map(move |(_, row)| {
        ticker.tick()?;
        Ok(Some(row))
    })))
}

/// Evaluate each compiled sort key against one row environment.
fn eval_keys(
    row: &RawBson,
    binding: &RowBinding,
    keys: &[OrderByItem],
    programs: &[Compiled],
    env: &ExecEnv,
) -> Result<Vec<SortKey>, ExecError> {
    with_row_env(row, binding, env, |renv| {
        let mut out = Vec::with_capacity(programs.len());
        for (key, program) in keys.iter().zip(programs) {
            // Sort keys are buffered, so they materialize to an owned value.
            let value = raweval::eval_compiled(program, renv)?.into_value()?;
            out.push(SortKey::new(value, env.dialect, key.direction));
        }
        Ok(out)
    })
}

#[cfg(test)]
mod tests {
    use super::execute;
    use crate::collect;
    use crate::nodes::project;
    use crate::nodes::test_support::{bind_c, sv};
    use bson::{RawBson, rawdoc};
    use slate_ast::OrderByItem;
    use slate_planner::RowBinding;

    /// Parse `ORDER BY <src>` out of a query.
    fn order_by(src: &str) -> Vec<OrderByItem> {
        let q = slate_sql::parse(&format!("SELECT VALUE c FROM c ORDER BY {src}")).unwrap();
        q.order_by
    }

    /// Sort `docs` (bound to `c`) and recover the documents via `SELECT VALUE c`.
    fn sorted(order_src: &str, docs: Vec<RawBson>) -> Vec<RawBson> {
        let sorted = execute(
            order_by(order_src),
            RowBinding::Env,
            bind_c(docs),
            crate::ExecEnv::new(slate_ast::Dialect::Cosmos),
        )
        .unwrap();
        collect(project::execute(
            sv("c"),
            RowBinding::Env,
            sorted,
            crate::ExecEnv::new(slate_ast::Dialect::Cosmos),
        ))
        .unwrap()
    }

    fn people() -> Vec<RawBson> {
        vec![
            RawBson::Document(rawdoc! { "name": "ada", "age": 36 }),
            RawBson::Document(rawdoc! { "name": "grace", "age": 44 }),
            RawBson::Document(rawdoc! { "name": "alan", "age": 41 }),
        ]
    }

    #[test]
    fn ascending_by_field() {
        assert_eq!(
            sorted("c.age ASC", people()),
            vec![
                RawBson::Document(rawdoc! { "name": "ada", "age": 36 }),
                RawBson::Document(rawdoc! { "name": "alan", "age": 41 }),
                RawBson::Document(rawdoc! { "name": "grace", "age": 44 }),
            ]
        );
    }

    #[test]
    fn descending_by_field() {
        assert_eq!(
            sorted("c.age DESC", people()),
            vec![
                RawBson::Document(rawdoc! { "name": "grace", "age": 44 }),
                RawBson::Document(rawdoc! { "name": "alan", "age": 41 }),
                RawBson::Document(rawdoc! { "name": "ada", "age": 36 }),
            ]
        );
    }

    #[test]
    fn by_expression() {
        // ORDER BY -age ASC == age DESC
        assert_eq!(
            sorted("-c.age ASC", people()),
            vec![
                RawBson::Document(rawdoc! { "name": "grace", "age": 44 }),
                RawBson::Document(rawdoc! { "name": "alan", "age": 41 }),
                RawBson::Document(rawdoc! { "name": "ada", "age": 36 }),
            ]
        );
    }

    #[test]
    fn multi_key() {
        let docs = vec![
            RawBson::Document(rawdoc! { "team": "b", "age": 30 }),
            RawBson::Document(rawdoc! { "team": "a", "age": 20 }),
            RawBson::Document(rawdoc! { "team": "a", "age": 40 }),
        ];
        assert_eq!(
            sorted("c.team ASC, c.age DESC", docs),
            vec![
                RawBson::Document(rawdoc! { "team": "a", "age": 40 }),
                RawBson::Document(rawdoc! { "team": "a", "age": 20 }),
                RawBson::Document(rawdoc! { "team": "b", "age": 30 }),
            ]
        );
    }
}
