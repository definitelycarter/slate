//! The `Unwind` node — `JOIN <alias> IN <array>` intra-document array unwind.
//!
//! For each row, evaluates `array` against the current environment and emits
//! one row per element, extending the environment with `{alias: element}`. A
//! non-array or undefined `array` yields no rows (inner-join semantics). The
//! array expression is compiled once per execution (see `raweval::compile`), so
//! it resolves `udf.*` calls exactly as `WHERE` does.
//!
//! The array can come from the query itself (`JOIN x IN [1, 2, …]`), and nested
//! joins multiply, so one stored document can become millions of rows. The node
//! therefore checks the deadline itself, like a source node.

use bson::raw::{BindRawBsonRef, CStr, CString, RawBsonRef, RawDocumentBuf};
use bson::{Bson, RawBson};
use slate_ast::Expression;
use slate_eval::EvalError;
use slate_eval::raweval::{self, Compiled, RawValue};

use super::env::{bindings_of, row_env};
use crate::budget::Ticker;
use crate::{ExecEnv, ExecError, ValueIter};

/// Unwind `array` into the binding `alias` for each incoming environment row.
///
/// One ticker covers the whole stream, so short arrays over many rows add up to
/// a check like one long array does. Each row ticks twice: when it is built,
/// because one input row's output is built in one go, and when it is handed on,
/// because the nodes above do their work for it then.
pub(crate) fn execute<'a>(
    alias: String,
    array: Expression,
    mut source: ValueIter<'a>,
    env: ExecEnv<'a>,
) -> ValueIter<'a> {
    // The unwind alias is stable for the whole stream, so validate it into a
    // `CString` once and append it by reference for every emitted row rather than
    // re-allocating it per element. A rejected alias (interior NUL — vanishingly
    // rare) aborts the stream with the same error.
    let alias_key = match CString::try_from(alias.as_str()) {
        Ok(key) => key,
        Err(e) => {
            let err = ExecError::Eval(EvalError {
                message: format!("invalid binding alias '{alias}': {e}"),
            });
            return Box::new(std::iter::once(Err(err)));
        }
    };
    // Compile the array expression once. The node reads environment rows (each
    // row's top-level fields are the bindings, see `row_env`), so there is no
    // sole alias: identifiers resolve by name, as in the interpreter.
    let program = raweval::compile(&array, None, env.compile_ctx());
    let mut ticker = Ticker::new(env.deadline.clone());
    let mut rows = Vec::new().into_iter();
    Box::new(std::iter::from_fn(move || {
        loop {
            if let Some(row) = rows.next() {
                return Some(ticker.tick().map(|()| Some(row)));
            }
            match source.next()? {
                Ok(Some(row)) => match expand(&row, &alias_key, &program, &env, &mut ticker) {
                    Ok(expanded) => rows = expanded.into_iter(),
                    Err(e) => return Some(Err(e)),
                },
                Ok(None) => {}
                Err(e) => return Some(Err(e)),
            }
        }
    }))
}

/// Produce the extended environment rows for one input row. `alias_key` is the
/// unwind alias, validated once by the caller. Ticks `ticker` for each row.
fn expand(
    row: &RawBson,
    alias_key: &CStr,
    array: &Compiled,
    env: &ExecEnv,
    ticker: &mut Ticker,
) -> Result<Vec<RawBson>, ExecError> {
    let bindings = bindings_of(row)?;
    let renv = row_env(&bindings, env);

    // Validate the existing binding keys into `CString`s once for this row, so
    // each emitted element reuses them by reference instead of re-validating.
    let keyed: Vec<(CString, RawBsonRef)> = bindings
        .iter()
        .map(|(k, v)| Ok((cstring(k)?, *v)))
        .collect::<Result<_, ExecError>>()?;

    let mut out = Vec::new();
    // Each output row is `{<existing bindings>, alias: <element>}`, built by
    // appending raw refs — no whole-document decode. A non-array / undefined
    // `array` yields no rows (inner-join semantics).
    match raweval::eval_compiled(array, &renv)? {
        RawValue::Ref(RawBsonRef::Array(a)) => {
            for elem in a {
                ticker.tick()?;
                let elem = elem.map_err(|e| EvalError {
                    message: format!("could not read array element: {e}"),
                })?;
                out.push(extend_env(&keyed, alias_key, elem));
            }
        }
        // Computed array (e.g. from an object/function): elements are owned.
        RawValue::Owned(Bson::Array(items)) => {
            for item in items {
                ticker.tick()?;
                let raw = RawBson::try_from(item).map_err(|e| EvalError {
                    message: format!("could not encode unwound element: {e}"),
                })?;
                out.push(extend_env(&keyed, alias_key, raw));
            }
        }
        // A constructed array kept in raw form — an array literal (`[…]`) or a
        // function/subquery result.
        RawValue::OwnedRaw(RawBson::Array(arr)) => {
            for elem in &*arr {
                ticker.tick()?;
                let elem = elem.map_err(|e| EvalError {
                    message: format!("could not read array element: {e}"),
                })?;
                out.push(extend_env(&keyed, alias_key, elem));
            }
        }
        _ => {}
    }
    Ok(out)
}

/// Build one extended environment document: the existing `keyed` bindings plus
/// `alias_key -> elem`. `elem` may be a borrowed `RawBsonRef` or an owned
/// `RawBson` (both bind into the buffer). Keys are pre-validated, so this cannot
/// fail.
fn extend_env(
    keyed: &[(CString, RawBsonRef<'_>)],
    alias_key: &CStr,
    elem: impl BindRawBsonRef,
) -> RawBson {
    let mut doc = RawDocumentBuf::new();
    for (k, v) in keyed {
        doc.append(k, *v);
    }
    doc.append(alias_key, elem);
    RawBson::Document(doc)
}

fn cstring(s: &str) -> Result<CString, ExecError> {
    CString::try_from(s).map_err(|e| {
        EvalError {
            message: format!("invalid binding alias '{s}': {e}"),
        }
        .into()
    })
}

#[cfg(test)]
mod tests {
    use super::execute;
    use crate::budget::Deadline;
    use crate::nodes::test_support::sv;
    use crate::nodes::{bind, project, values};
    use crate::{ExecError, collect};
    use bson::{RawBson, rawdoc};
    use slate_planner::RowBinding;
    use std::cell::Cell;
    use std::rc::Rc;

    fn person(name: &str, tags: &[&str]) -> RawBson {
        let tag_arr: Vec<_> = tags
            .iter()
            .map(|t| bson::Bson::String((*t).into()))
            .collect();
        let doc = bson::doc! { "name": name, "tags": tag_arr };
        RawBson::try_from(bson::Bson::Document(doc)).unwrap()
    }

    /// `SELECT VALUE { "who": c.name, "tag": t } FROM c JOIN t IN c.tags`
    fn join_project(docs: Vec<RawBson>) -> Vec<RawBson> {
        let bound = bind::execute("c".into(), values::execute(docs));
        let unwound = execute(
            "t".into(),
            sv("c.tags"),
            bound,
            crate::ExecEnv::new(slate_ast::Dialect::Cosmos),
        );
        let projected = project::execute(
            sv(r#"{ "who": c.name, "tag": t }"#),
            RowBinding::Env,
            unwound,
            crate::ExecEnv::new(slate_ast::Dialect::Cosmos),
        );
        collect(projected).unwrap()
    }

    #[test]
    fn unwinds_array_into_rows() {
        let out = join_project(vec![person("ada", &["x", "y"])]);
        assert_eq!(
            out,
            vec![
                RawBson::Document(rawdoc! { "who": "ada", "tag": "x" }),
                RawBson::Document(rawdoc! { "who": "ada", "tag": "y" }),
            ]
        );
    }

    #[test]
    fn cross_product_across_documents() {
        let out = join_project(vec![person("ada", &["x"]), person("alan", &["y", "z"])]);
        assert_eq!(
            out,
            vec![
                RawBson::Document(rawdoc! { "who": "ada", "tag": "x" }),
                RawBson::Document(rawdoc! { "who": "alan", "tag": "y" }),
                RawBson::Document(rawdoc! { "who": "alan", "tag": "z" }),
            ]
        );
    }

    #[test]
    fn empty_array_drops_row() {
        assert!(join_project(vec![person("grace", &[])]).is_empty());
    }

    #[test]
    fn missing_array_drops_row() {
        // c has no `tags` field → undefined → inner join drops it.
        let doc = RawBson::Document(rawdoc! { "name": "noone" });
        assert!(join_project(vec![doc]).is_empty());
    }

    /// Unwind `docs` by `c.tags` under a deadline `at` and a clock that moves one
    /// millisecond per read. Returns the result and the number of reads.
    fn unwind_with_deadline(docs: Vec<RawBson>, at: i64) -> (Result<usize, ExecError>, i64) {
        let now = Rc::new(Cell::new(0));
        let clock = Rc::clone(&now);
        let deadline = Deadline::new(
            Rc::new(move || {
                clock.set(clock.get() + 1);
                clock.get()
            }),
            at,
        );
        let rows = execute(
            "t".into(),
            sv("c.tags"),
            bind::execute("c".into(), values::execute(docs)),
            crate::ExecEnv::new(slate_ast::Dialect::Cosmos).with_deadline(Some(Rc::new(deadline))),
        );
        (collect(rows).map(|rows| rows.len()), now.get())
    }

    #[test]
    fn deadline_checks_count_across_input_rows() {
        // 3,000 rows of one tag each are 6,000 ticks: 6 clock reads, not one
        // per input row.
        let docs = vec![person("ada", &["x"]); 3000];
        let (rows, reads) = unwind_with_deadline(docs.clone(), i64::MAX);
        assert_eq!((rows.unwrap(), reads), (3000, 6));

        let (rows, reads) = unwind_with_deadline(docs, 3);
        assert!(matches!(rows, Err(ExecError::Timeout)), "got {rows:?}");
        assert_eq!(reads, 4);
    }

    #[test]
    fn deadline_stops_building_one_long_array() {
        // All of one input row's output is built before any is handed on, so
        // these reads happen during the build.
        let doc = person("ada", &["x"; 5000]);
        let (rows, reads) = unwind_with_deadline(vec![doc], 2);
        assert!(matches!(rows, Err(ExecError::Timeout)), "got {rows:?}");
        assert_eq!(reads, 3);
    }
}
