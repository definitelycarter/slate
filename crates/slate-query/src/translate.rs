//! Mongo-style find → [`slate_ast::Query`] translation.
//!
//! This is the second query *surface* (the first being SQL text in
//! `slate-sql`): it turns a `(filter, FindOptions)` request — a document of
//! `$`-operators plus sort/skip/take/projection — into the shared query AST,
//! which `slate-planner` then lowers exactly as it lowers a parsed SQL query.
//! There is no separate planner for find; the filter becomes a `WHERE`
//! predicate and goes through the one sargability pass.
//!
//! The synthetic alias the request binds to is always [`ALIAS`] (`c`), so a
//! field path `"a.b"` becomes `c.a.b`.

use bson::raw::{RawBsonRef, RawDocument};
use slate_ast::{
    Assignment, BinOp, Dialect, Expression, FromClause, FromSource, Literal, OrderByItem, Query,
    SelectClause, SortDirection, UnaryOp, UpdateOp,
};

use crate::error::{Input, Result, TranslateError};
use crate::{FindOptions, SortDirection as FindSort};

/// The alias a find request binds its documents to.
pub const ALIAS: &str = "c";

/// Translate a full find request into a query AST.
///
/// The same `filter` translation is reused by the write APIs (which select
/// their documents with a find predicate), so this is the single definition of
/// what a Mongo filter *means*.
pub fn find_to_query(filter: &RawDocument, options: &FindOptions) -> Result<Query> {
    let filter = translate_filter(filter)?;

    let order_by = options
        .sort
        .iter()
        .map(|s| OrderByItem {
            expr: path(&s.field),
            direction: match s.direction {
                FindSort::Asc => SortDirection::Asc,
                FindSort::Desc => SortDirection::Desc,
            },
        })
        .collect();

    Ok(Query {
        // A find request (and the writes, which select with one) is the Mongo
        // API.
        dialect: Dialect::Mongo,
        select: projection(options.columns.as_deref()),
        // `find` has no DISTINCT; Mongo `distinct` takes the dedicated path.
        distinct: false,
        from: Some(FromClause {
            source: FromSource::ImplicitContainer {
                alias: ALIAS.into(),
            },
            joins: Vec::new(),
        }),
        filter,
        group_by: Vec::new(),
        // `find` never groups, so it never has a `HAVING`.
        having: None,
        order_by,
        offset: options.skip.map(|n| n as u64),
        limit: options.take.map(|n| n as u64),
    })
}

/// Translate a find filter document into a `WHERE` predicate.
///
/// `Ok(None)` is the match-all (empty) filter; `Ok(Some(_))` a predicate;
/// `Err` an unsupported or malformed filter. Exposed for the write paths.
pub fn translate_filter(doc: &RawDocument) -> Result<Option<Expression>> {
    let mut conjuncts = Vec::new();
    for entry in doc.iter() {
        let (key, value) = entry.map_err(malformed)?;
        match key.as_str() {
            "$and" => extend(&mut conjuncts, translate_logical(value, BinOp::And)?),
            "$or" => extend(&mut conjuncts, translate_logical(value, BinOp::Or)?),
            k if k.starts_with('$') => {
                return Err(TranslateError::Unsupported(
                    Input::Filter,
                    format!("top-level operator {k}"),
                ));
            }
            field => conjuncts.push(translate_field(field, value)?),
        }
    }
    Ok(fold(conjuncts, BinOp::And))
}

/// `SELECT VALUE` clause: identity (whole document) when no projection,
/// otherwise a nested object built from the pk plus the selected columns. A
/// dotted column nests — `"address.city"` projects `{address: {city: ...}}`,
/// and columns sharing a prefix merge under it — matching v1/Mongo, not a flat
/// `{"address.city": ...}` key.
fn projection(columns: Option<&[String]>) -> SelectClause {
    let Some(cols) = columns else {
        return SelectClause::Value(Expression::Identifier(ALIAS.into()));
    };
    // The pk is always included, mirroring v1.
    let mut tree = PathTree::default();
    for col in std::iter::once("_id").chain(cols.iter().map(|s| s.as_str())) {
        tree.insert(&col.split('.').collect::<Vec<_>>());
    }
    SelectClause::Value(tree.to_object(""))
}

/// An ordered tree of projected field paths, built by splitting columns on `.`.
#[derive(Default)]
struct PathTree {
    order: Vec<String>,
    children: std::collections::HashMap<String, PathTree>,
}

impl PathTree {
    fn insert(&mut self, segments: &[&str]) {
        let Some((head, rest)) = segments.split_first() else {
            return;
        };
        if !self.children.contains_key(*head) {
            self.order.push((*head).to_string());
            self.children
                .insert((*head).to_string(), PathTree::default());
        }
        if let Some(child) = self.children.get_mut(*head) {
            child.insert(rest);
        }
    }

    /// Convert to an object expression. `prefix` is the accumulated dotted path
    /// from the root; a leaf (no children) projects `c.<prefix>`, a branch
    /// projects a nested object over its children.
    fn to_object(&self, prefix: &str) -> Expression {
        if self.children.is_empty() {
            return path(prefix);
        }
        let fields = self
            .order
            .iter()
            .filter_map(|seg| {
                let child = self.children.get(seg)?;
                let child_prefix = if prefix.is_empty() {
                    seg.clone()
                } else {
                    format!("{prefix}.{seg}")
                };
                Some((seg.clone(), child.to_object(&child_prefix)))
            })
            .collect();
        Expression::Object(fields)
    }
}

/// `$and` / `$or`: fold a non-empty list of sub-filters.
///
/// An empty list is rejected, as Mongo does (an empty `$or` would otherwise
/// fold to match-all). A match-all (`{}`) sub-filter contributes nothing to an
/// `$and`, but makes the whole `$or` match-all.
fn translate_logical(value: RawBsonRef, op: BinOp) -> Result<Option<Expression>> {
    let RawBsonRef::Array(arr) = value else {
        return Err(TranslateError::Malformed(
            Input::Filter,
            "$and/$or expects an array".into(),
        ));
    };
    let mut parts = Vec::new();
    let mut any = false;
    let mut matches_all = false;
    for elem in arr.into_iter() {
        any = true;
        let RawBsonRef::Document(sub) = elem.map_err(malformed)? else {
            return Err(TranslateError::Malformed(
                Input::Filter,
                "$and/$or operands must be documents".into(),
            ));
        };
        match translate_filter(sub)? {
            Some(p) => parts.push(p),
            None => matches_all = true,
        }
    }
    if !any {
        return Err(TranslateError::Malformed(
            Input::Filter,
            "$and/$or expects a non-empty array".into(),
        ));
    }
    if matches_all && op == BinOp::Or {
        return Ok(None);
    }
    Ok(fold(parts, op))
}

/// A `{field: ...}` clause — either an operator sub-document or implicit
/// equality.
fn translate_field(field: &str, value: RawBsonRef) -> Result<Expression> {
    if let RawBsonRef::Document(sub) = value
        && let Some(first) = sub.iter().next()
        && first.map_err(malformed)?.0.as_str().starts_with('$')
    {
        return translate_operators(field, sub);
    }
    eq_or_contains(field, value)
}

/// Mongo `{field: value}` equality, which matches a scalar field *or* an array
/// field containing the value — `c.field = value OR ARRAY_CONTAINS(c.field, value)`.
///
/// The `null` value is special: Mongo's `{field: null}` matches an explicit
/// null, an array containing null, **and a missing field**, so it also tests
/// `NOT IS_DEFINED(c.field)`.
fn eq_or_contains(field: &str, value: RawBsonRef) -> Result<Expression> {
    // An explicit multikey path (`tags.[]`, `items.[].sku`) is array-membership,
    // tested via MULTIKEY_EQ (which the planner can match to a `.[]` index).
    if field.contains("[]") {
        return multikey_eq(field, value);
    }
    // `literal` is built twice rather than cloned (both are cheap leaf nodes).
    let eq = binary(BinOp::Eq, path(field), literal(value)?);
    let contains = Expression::Function {
        name: "ARRAY_CONTAINS".into(),
        args: vec![path(field), literal(value)?],
    };
    let matches = binary(BinOp::Or, eq, contains);

    if matches!(value, RawBsonRef::Null) {
        let missing = Expression::Unary {
            op: UnaryOp::Not,
            expr: Box::new(Expression::Function {
                name: "IS_DEFINED".into(),
                args: vec![path(field)],
            }),
        };
        Ok(binary(BinOp::Or, missing, matches))
    } else {
        Ok(matches)
    }
}

/// Explicit multikey equality `{field.[]: value}` → a [`Expression::MultikeyEq`]
/// carrying the verbatim `.[]` path (so the planner can match it to a `.[]`
/// index by name).
fn multikey_eq(field: &str, value: RawBsonRef) -> Result<Expression> {
    Ok(Expression::MultikeyEq {
        base: Box::new(Expression::Identifier(ALIAS.into())),
        index_path: field.to_string(),
        value: Box::new(literal(value)?),
    })
}

/// A `{field: {$op: v, ...}}` operator sub-document.
fn translate_operators(field: &str, doc: &RawDocument) -> Result<Expression> {
    // `$regex` (with optional `$options`) is special: it maps to REGEXMATCH and
    // doesn't compose with other operators in the same sub-document.
    if let Some(expr) = translate_regex(field, doc)? {
        return Ok(expr);
    }

    let mut conds = Vec::new();
    for entry in doc.iter() {
        let (op, value) = entry.map_err(malformed)?;
        // Only equality (`$eq`, `$in`) is supported on an explicit multikey
        // path; range, `$exists`, `$ne` and `$nin` over `.[]` are rejected.
        let multikey = field.contains("[]");
        let cond = match op.as_str() {
            "$eq" => eq_or_contains(field, value)?,
            "$gt" if !multikey => binary(BinOp::Gt, path(field), literal(value)?),
            "$gte" if !multikey => binary(BinOp::Gte, path(field), literal(value)?),
            "$lt" if !multikey => binary(BinOp::Lt, path(field), literal(value)?),
            "$lte" if !multikey => binary(BinOp::Lte, path(field), literal(value)?),
            "$exists" if !multikey => translate_exists(field, value)?,
            "$in" => translate_in(field, value)?,
            "$ne" if !multikey => not_matching(eq_or_contains(field, value)?),
            "$nin" if !multikey => match in_disjunction(field, value)? {
                Some(any) => not_matching(any),
                // `$nin: []` excludes nothing.
                None => Expression::Literal(Literal::Bool(true)),
            },
            other => {
                return Err(TranslateError::Unsupported(
                    Input::Filter,
                    format!("operator {other} on field '{field}'"),
                ));
            }
        };
        conds.push(cond);
    }
    fold(conds, BinOp::And).ok_or_else(|| {
        TranslateError::Malformed(
            Input::Filter,
            format!("empty operator document for '{field}'"),
        )
    })
}

/// `$in: [a, b, …]` → `eq(a) OR eq(b) OR …`, each branch the same
/// [`eq_or_contains`] an `$eq` produces (so an array field matches when any
/// element is in the list, and a `null` entry also matches a missing field).
/// This is the SQL `IN` desugaring with Mongo equality per branch; every branch
/// stays an indexable equality, so the planner unions them as an
/// `IndexMerge(Or)`. An empty list matches nothing.
fn translate_in(field: &str, value: RawBsonRef) -> Result<Expression> {
    Ok(in_disjunction(field, value)?.unwrap_or(Expression::Literal(Literal::Bool(false))))
}

/// The disjunction behind `$in`/`$nin`, or `None` for an empty list.
fn in_disjunction(field: &str, value: RawBsonRef) -> Result<Option<Expression>> {
    let RawBsonRef::Array(arr) = value else {
        return Err(TranslateError::Malformed(
            Input::Filter,
            format!("$in/$nin on field '{field}' expects an array"),
        ));
    };
    let mut branches = Vec::new();
    for elem in arr.into_iter() {
        let elem = elem.map_err(malformed)?;
        // Mongo matches a regex inside `$in` as a pattern; that isn't translated.
        if matches!(elem, RawBsonRef::RegularExpression(_)) {
            return Err(TranslateError::Unsupported(
                Input::Filter,
                format!("regex inside $in/$nin on field '{field}'"),
            ));
        }
        branches.push(eq_or_contains(field, elem)?);
    }
    Ok(fold(branches, BinOp::Or))
}

/// Negate a Mongo match for `$ne`/`$nin`: `IIF(m, false, true)`.
///
/// A plain `NOT` would be wrong here. A Mongo equality evaluates to undefined
/// rather than `false` when it doesn't match a scalar (its `ARRAY_CONTAINS`
/// branch is undefined on a non-array) or when the field is missing, and
/// `NOT undefined` is still undefined — it would drop exactly the documents
/// `$ne` must keep. `IIF` takes its false branch for anything but a boolean
/// `true`, so this matches every document the equality doesn't, missing field
/// included, as Mongo does.
fn not_matching(matches: Expression) -> Expression {
    Expression::Function {
        name: "IIF".into(),
        args: vec![
            matches,
            Expression::Literal(Literal::Bool(false)),
            Expression::Literal(Literal::Bool(true)),
        ],
    }
}

/// `$regex`/`$options` → `REGEXMATCH(c.field, "(?<opts>)<pat>")`, or `None` if
/// this sub-document has no `$regex`.
fn translate_regex(field: &str, doc: &RawDocument) -> Result<Option<Expression>> {
    let mut pattern: Option<String> = None;
    let mut options: Option<String> = None;
    let mut has_other = false;
    for entry in doc.iter() {
        let (op, value) = entry.map_err(malformed)?;
        match op.as_str() {
            "$regex" => match value {
                RawBsonRef::String(s) => pattern = Some(s.to_string()),
                _ => {
                    return Err(TranslateError::Malformed(
                        Input::Filter,
                        "$regex expects a string".into(),
                    ));
                }
            },
            "$options" => match value {
                RawBsonRef::String(s) => options = Some(s.to_string()),
                _ => {
                    return Err(TranslateError::Malformed(
                        Input::Filter,
                        "$options expects a string".into(),
                    ));
                }
            },
            _ => has_other = true,
        }
    }
    let Some(pat) = pattern else {
        return Ok(None);
    };
    if has_other {
        return Err(TranslateError::Unsupported(
            Input::Filter,
            "$regex combined with other operators".into(),
        ));
    }
    let full = match options {
        // Drivers often send `$options: ""`; `(?)` is not a valid flag group.
        Some(opts) if !opts.is_empty() => format!("(?{opts}){pat}"),
        _ => pat,
    };
    // `REGEXMATCH` yields undefined (no match) for a pattern it can't compile,
    // which would make a bad pattern silently match nothing.
    if let Err(e) = regex::Regex::new(&full) {
        return Err(TranslateError::Malformed(
            Input::Filter,
            format!("invalid $regex on field '{field}': {e}"),
        ));
    }
    Ok(Some(Expression::Function {
        name: "REGEXMATCH".into(),
        args: vec![path(field), Expression::Literal(Literal::Str(full))],
    }))
}

/// `$exists: bool` → `IS_DEFINED(c.field)` (negated when false).
fn translate_exists(field: &str, value: RawBsonRef) -> Result<Expression> {
    let RawBsonRef::Boolean(b) = value else {
        return Err(TranslateError::Malformed(
            Input::Filter,
            "$exists expects a boolean".into(),
        ));
    };
    let is_def = Expression::Function {
        name: "IS_DEFINED".into(),
        args: vec![path(field)],
    };
    Ok(if b {
        is_def
    } else {
        Expression::Unary {
            op: UnaryOp::Not,
            expr: Box::new(is_def),
        }
    })
}

/// Build the member-access path `c.a.b.c` for a dotted field.
/// Translate a Mongo update document into a list of [`Assignment`]s — the write
/// counterpart of [`translate_filter`]. Each operator reduces to "write an
/// expression to a path": `$set` → a literal, `$inc` → `field + k`, `$push` →
/// `rpush(field, v)`, `$unset` → assign `undefined` (which removes the field),
/// `$rename` → set the new field from the old then unset the old. A bare
/// (non-`$`) field is treated as an implicit `$set`. As in MongoDB, an update
/// that writes the same path twice, or a path and a path inside it (`d` and
/// `d.e`), is rejected as malformed. The primary-key check is the planner's job
/// (it needs the catalog), so this is catalog-free.
pub fn update_to_assignments(update: &RawDocument) -> Result<Vec<Assignment>> {
    let mut out = Vec::new();
    for entry in update.iter() {
        let (key, value) = entry.map_err(malformed_update)?;
        match key.as_str() {
            "$set" => set_op(value, &mut out)?,
            "$unset" => unset_op(value, &mut out)?,
            "$inc" => inc_op(value, &mut out)?,
            "$push" => array_op("$push", value, &mut out)?,
            "$lpush" => array_op("$lpush", value, &mut out)?,
            "$pop" => pop_op(value, &mut out)?,
            "$rename" => rename_op(value, &mut out)?,
            k if k.starts_with('$') => {
                return Err(TranslateError::Unsupported(
                    Input::Update,
                    format!("unknown update operator: {k}"),
                ));
            }
            // A bare field is an implicit `$set`.
            field => out.push(Assignment {
                path: split_path(field),
                value: value_expr(value)?,
                op: UpdateOp::Set,
            }),
        }
    }
    if out.is_empty() {
        return Err(TranslateError::Malformed(
            Input::Update,
            "empty update document".into(),
        ));
    }
    check_conflicts(&out)?;
    Ok(out)
}

fn split_path(field: &str) -> Vec<String> {
    field.split('.').map(String::from).collect()
}

/// The undefined value-word — assigning it removes the target field.
fn undefined() -> Expression {
    Expression::Identifier("undefined".into())
}

/// Any scalar/document/array operand as an `Expression::Value` (unlike a filter
/// `literal`, an update value may be a whole document or array).
fn value_expr(value: RawBsonRef) -> Result<Expression> {
    let b = bson::Bson::try_from(value).map_err(|e| {
        TranslateError::Malformed(Input::Update, format!("could not read update value: {e}"))
    })?;
    Ok(Expression::Value(b))
}

/// An operator's value as the field→operand sub-document it must be.
fn op_subdoc<'a>(value: RawBsonRef<'a>, op: &str) -> Result<&'a RawDocument> {
    match value {
        RawBsonRef::Document(d) => Ok(d),
        _ => Err(TranslateError::Malformed(
            Input::Update,
            format!("{op} value must be a document"),
        )),
    }
}

fn set_op(value: RawBsonRef, out: &mut Vec<Assignment>) -> Result<()> {
    for entry in op_subdoc(value, "$set")?.iter() {
        let (field, v) = entry.map_err(malformed_update)?;
        out.push(Assignment {
            path: split_path(field.as_str()),
            value: value_expr(v)?,
            op: UpdateOp::Set,
        });
    }
    Ok(())
}

fn unset_op(value: RawBsonRef, out: &mut Vec<Assignment>) -> Result<()> {
    for entry in op_subdoc(value, "$unset")?.iter() {
        let (field, _) = entry.map_err(malformed_update)?;
        out.push(Assignment {
            path: split_path(field.as_str()),
            value: undefined(),
            op: UpdateOp::Unset,
        });
    }
    Ok(())
}

fn inc_op(value: RawBsonRef, out: &mut Vec<Assignment>) -> Result<()> {
    for entry in op_subdoc(value, "$inc")?.iter() {
        let (field, v) = entry.map_err(malformed_update)?;
        // `INC` yields undefined for a non-numeric amount; refuse it here so
        // the update path only ever sees a type mismatch in the stored value.
        if !matches!(
            v,
            RawBsonRef::Int32(_) | RawBsonRef::Int64(_) | RawBsonRef::Double(_)
        ) {
            return Err(TranslateError::Malformed(
                Input::Update,
                format!("$inc on field '{}' expects a number", field.as_str()),
            ));
        }
        // Type-preserving increment (Mongo `$inc`), not Cosmos `+` widening.
        out.push(Assignment {
            path: split_path(field.as_str()),
            value: Expression::Function {
                name: "inc".into(),
                args: vec![path(field.as_str()), value_expr(v)?],
            },
            op: UpdateOp::Inc,
        });
    }
    Ok(())
}

/// `$push` → `rpush(field, v)`, `$lpush` → `lpush(field, v)`.
fn array_op(operator: &str, value: RawBsonRef, out: &mut Vec<Assignment>) -> Result<()> {
    let (func, op) = if operator == "$lpush" {
        ("lpush", UpdateOp::LPush)
    } else {
        ("rpush", UpdateOp::Push)
    };
    for entry in op_subdoc(value, operator)?.iter() {
        let (field, v) = entry.map_err(malformed_update)?;
        out.push(Assignment {
            path: split_path(field.as_str()),
            value: Expression::Function {
                name: func.into(),
                args: vec![path(field.as_str()), value_expr(v)?],
            },
            op,
        });
    }
    Ok(())
}

fn pop_op(value: RawBsonRef, out: &mut Vec<Assignment>) -> Result<()> {
    for entry in op_subdoc(value, "$pop")?.iter() {
        let (field, v) = entry.map_err(malformed_update)?;
        // `POP` removes the last element: Mongo's `1`. Its `-1` removes the
        // first, which `POP` can't do, so refuse it rather than pop the wrong end.
        let n = match v {
            RawBsonRef::Int32(n) => Some(f64::from(n)),
            RawBsonRef::Int64(n) => Some(n as f64),
            RawBsonRef::Double(n) => Some(n),
            _ => None,
        };
        match n {
            Some(1.0) => {}
            Some(-1.0) => {
                return Err(TranslateError::Unsupported(
                    Input::Update,
                    format!(
                        "$pop -1 (remove the first element) on field '{}'",
                        field.as_str()
                    ),
                ));
            }
            _ => {
                return Err(TranslateError::Malformed(
                    Input::Update,
                    format!("$pop on field '{}' expects 1", field.as_str()),
                ));
            }
        }
        out.push(Assignment {
            path: split_path(field.as_str()),
            value: Expression::Function {
                name: "pop".into(),
                args: vec![path(field.as_str())],
            },
            op: UpdateOp::Pop,
        });
    }
    Ok(())
}

fn rename_op(value: RawBsonRef, out: &mut Vec<Assignment>) -> Result<()> {
    for entry in op_subdoc(value, "$rename")?.iter() {
        let (from, to) = entry.map_err(malformed_update)?;
        let RawBsonRef::String(to) = to else {
            return Err(TranslateError::Malformed(
                Input::Update,
                "$rename target must be a string".into(),
            ));
        };
        check_rename_paths(from.as_str(), to)?;
        // Set the new field from the old's current value, then remove the old.
        // (apply evaluates every RHS against the original doc, so order is moot.)
        // A missing source makes the first value undefined; `RenameTarget` makes
        // that a no-op rather than removing an existing target.
        out.push(Assignment {
            path: split_path(to),
            value: path(from.as_str()),
            op: UpdateOp::RenameTarget,
        });
        out.push(Assignment {
            path: split_path(from.as_str()),
            value: undefined(),
            op: UpdateOp::RenameSource,
        });
    }
    Ok(())
}

/// Refuse a `$rename` whose source and target are the same field, or where one
/// is a path inside the other (`d` → `d.f`, `d.f` → `d`), as MongoDB does
/// (error code 2). Its two assignments would otherwise overlap: unsetting `d`
/// removes the `d.f` just written. Paths compare by whole segments, so `a` →
/// `ab` is fine.
fn check_rename_paths(from: &str, to: &str) -> Result<()> {
    let (from_path, to_path) = (split_path(from), split_path(to));
    if from_path == to_path {
        return Err(TranslateError::Malformed(
            Input::Update,
            format!("the source and target field for $rename must differ: '{from}' → '{to}'"),
        ));
    }
    if is_prefix(&from_path, &to_path) || is_prefix(&to_path, &from_path) {
        return Err(TranslateError::Malformed(
            Input::Update,
            format!(
                "the source and target field for $rename must not be on the same path: '{from}' → '{to}'"
            ),
        ));
    }
    Ok(())
}

/// Whether `prefix` is a whole-segment prefix of `path` (or equal to it).
fn is_prefix(prefix: &[String], path: &[String]) -> bool {
    path.starts_with(prefix)
}

/// Refuse an update where two assignments write the same path, or one writes a
/// path inside the other's (`d` and `d.e`), as MongoDB does (error code 40):
/// the result would depend on the order the operators are applied in. A
/// `$rename`'s source and target are both written, so each counts against
/// every other assignment; `rename_op` already keeps the pair apart from each
/// other.
fn check_conflicts(assignments: &[Assignment]) -> Result<()> {
    let mut paths: Vec<&[String]> = assignments.iter().map(|a| a.path.as_slice()).collect();
    // Sorted by segments, a path's extensions follow it directly (`a`, `a.b`,
    // `a.c`, `ab`), so any prefix pair has an adjacent prefix pair.
    paths.sort_unstable();
    for pair in paths.windows(2) {
        if let [shorter, longer] = pair
            && is_prefix(shorter, longer)
        {
            return Err(TranslateError::Malformed(
                Input::Update,
                format!(
                    "updating the path '{}' would create a conflict at '{}'",
                    longer.join("."),
                    shorter.join(".")
                ),
            ));
        }
    }
    Ok(())
}

fn path(field: &str) -> Expression {
    let mut expr = Expression::Identifier(ALIAS.into());
    for part in field.split('.') {
        expr = Expression::Member {
            base: Box::new(expr),
            field: part.into(),
        };
    }
    expr
}

/// A filter value → a materialized AST value, preserving its exact BSON type
/// (so `Int32` stays `Int32`, which an index bound depends on, and `DateTime`/
/// `ObjectId` are expressible). Documents/arrays as comparison operands are
/// rejected — they aren't a scalar a predicate can compare against.
fn literal(value: RawBsonRef) -> Result<Expression> {
    if matches!(value, RawBsonRef::Document(_) | RawBsonRef::Array(_)) {
        return Err(TranslateError::Unsupported(
            Input::Filter,
            format!("non-scalar literal of type {:?}", value.element_type()),
        ));
    }
    let b = bson::Bson::try_from(value).map_err(|e| {
        TranslateError::Malformed(Input::Filter, format!("could not read filter value: {e}"))
    })?;
    Ok(Expression::Value(b))
}

fn binary(op: BinOp, lhs: Expression, rhs: Expression) -> Expression {
    Expression::Binary {
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
    }
}

/// Combine predicates with `op`, or `None` if there are none.
fn fold(parts: Vec<Expression>, op: BinOp) -> Option<Expression> {
    let mut it = parts.into_iter();
    let first = it.next()?;
    Some(it.fold(first, |acc, e| binary(op, acc, e)))
}

fn extend(conjuncts: &mut Vec<Expression>, group: Option<Expression>) {
    if let Some(p) = group {
        conjuncts.push(p);
    }
}

fn malformed(e: bson::error::Error) -> TranslateError {
    TranslateError::Malformed(Input::Filter, format!("could not read filter: {e}"))
}

fn malformed_update(e: bson::error::Error) -> TranslateError {
    TranslateError::Malformed(Input::Update, format!("could not read update: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Sort;
    use bson::{Bson, Document, RawDocumentBuf, doc};

    fn tf(d: Document) -> Result<Option<Expression>> {
        let raw = RawDocumentBuf::try_from(&d).unwrap();
        translate_filter(&raw)
    }

    /// `doc!` stores small integers as `Int32`, and the translator preserves
    /// that exact type via `Expression::Value`.
    fn lit_i(n: i32) -> Expression {
        Expression::Value(Bson::Int32(n))
    }

    #[test]
    fn update_assignments_carry_their_operator() {
        let update = RawDocumentBuf::try_from(&doc! {
            "bare": 1,
            "$set": { "a": 1 },
            "$unset": { "b": "" },
            "$inc": { "c": 1 },
            "$push": { "d": 1 },
            "$lpush": { "e": 1 },
            "$pop": { "f": 1 },
            "$rename": { "g": "h" },
        })
        .unwrap();
        let got: Vec<(String, UpdateOp)> = update_to_assignments(&update)
            .unwrap()
            .into_iter()
            .map(|a| (a.path.join("."), a.op))
            .collect();
        let want: Vec<(String, UpdateOp)> = [
            ("bare", UpdateOp::Set),
            ("a", UpdateOp::Set),
            ("b", UpdateOp::Unset),
            ("c", UpdateOp::Inc),
            ("d", UpdateOp::Push),
            ("e", UpdateOp::LPush),
            ("f", UpdateOp::Pop),
            ("h", UpdateOp::RenameTarget),
            ("g", UpdateOp::RenameSource),
        ]
        .into_iter()
        .map(|(p, op)| (p.to_string(), op))
        .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn empty_filter_is_match_all() {
        assert_eq!(tf(doc! {}).unwrap(), None);
    }

    #[test]
    fn implicit_equality_is_eq_or_array_contains() {
        // {age: 30}  →  c.age = 30 OR ARRAY_CONTAINS(c.age, 30)
        let expr = tf(doc! { "age": 30 }).unwrap().unwrap();
        let expected = binary(
            BinOp::Or,
            binary(BinOp::Eq, path("age"), lit_i(30)),
            Expression::Function {
                name: "ARRAY_CONTAINS".into(),
                args: vec![path("age"), lit_i(30)],
            },
        );
        assert_eq!(expr, expected);
    }

    #[test]
    fn comparison_operators() {
        assert_eq!(
            tf(doc! { "age": { "$gt": 30 } }).unwrap().unwrap(),
            binary(BinOp::Gt, path("age"), lit_i(30))
        );
        assert_eq!(
            tf(doc! { "age": { "$lte": 5 } }).unwrap().unwrap(),
            binary(BinOp::Lte, path("age"), lit_i(5))
        );
    }

    #[test]
    fn dotted_path() {
        let expr = tf(doc! { "address.city": { "$gt": 1 } }).unwrap().unwrap();
        // path("address.city") == c.address.city
        assert_eq!(expr, binary(BinOp::Gt, path("address.city"), lit_i(1)));
    }

    #[test]
    fn and_of_two_fields() {
        let expr = tf(doc! { "a": { "$gt": 1 }, "b": { "$lt": 2 } })
            .unwrap()
            .unwrap();
        let expected = binary(
            BinOp::And,
            binary(BinOp::Gt, path("a"), lit_i(1)),
            binary(BinOp::Lt, path("b"), lit_i(2)),
        );
        assert_eq!(expr, expected);
    }

    #[test]
    fn or_operator() {
        let expr = tf(doc! { "$or": [ { "a": { "$gt": 1 } }, { "b": { "$lt": 2 } } ] })
            .unwrap()
            .unwrap();
        let expected = binary(
            BinOp::Or,
            binary(BinOp::Gt, path("a"), lit_i(1)),
            binary(BinOp::Lt, path("b"), lit_i(2)),
        );
        assert_eq!(expr, expected);
    }

    #[test]
    fn exists_true_and_false() {
        let is_def = Expression::Function {
            name: "IS_DEFINED".into(),
            args: vec![path("f")],
        };
        assert_eq!(
            tf(doc! { "f": { "$exists": true } }).unwrap().unwrap(),
            is_def.clone()
        );
        assert_eq!(
            tf(doc! { "f": { "$exists": false } }).unwrap().unwrap(),
            Expression::Unary {
                op: UnaryOp::Not,
                expr: Box::new(is_def)
            }
        );
    }

    #[test]
    fn regex_with_options() {
        let expr = tf(doc! { "name": { "$regex": "^ad", "$options": "i" } })
            .unwrap()
            .unwrap();
        assert_eq!(
            expr,
            Expression::Function {
                name: "REGEXMATCH".into(),
                args: vec![
                    path("name"),
                    Expression::Literal(Literal::Str("(?i)^ad".into()))
                ],
            }
        );
    }

    #[test]
    fn unsupported_operator_errors() {
        let err = tf(doc! { "age": { "$size": 2 } }).unwrap_err();
        assert!(
            matches!(err, TranslateError::Unsupported(Input::Filter, _)),
            "{err:?}"
        );
    }

    fn mongo_eq(field: &str, v: Expression) -> Expression {
        binary(
            BinOp::Or,
            binary(BinOp::Eq, path(field), v.clone()),
            Expression::Function {
                name: "ARRAY_CONTAINS".into(),
                args: vec![path(field), v],
            },
        )
    }

    fn iif_not(e: Expression) -> Expression {
        Expression::Function {
            name: "IIF".into(),
            args: vec![
                e,
                Expression::Literal(Literal::Bool(false)),
                Expression::Literal(Literal::Bool(true)),
            ],
        }
    }

    #[test]
    fn in_is_a_disjunction_of_mongo_equalities() {
        // {age: {$in: [1, 2]}} → (age = 1 OR AC(age, 1)) OR (age = 2 OR AC(age, 2))
        assert_eq!(
            tf(doc! { "age": { "$in": [1, 2] } }).unwrap().unwrap(),
            binary(
                BinOp::Or,
                mongo_eq("age", lit_i(1)),
                mongo_eq("age", lit_i(2))
            )
        );
        // A single value is just `$eq`.
        assert_eq!(
            tf(doc! { "age": { "$in": [1] } }).unwrap().unwrap(),
            tf(doc! { "age": { "$eq": 1 } }).unwrap().unwrap()
        );
    }

    #[test]
    fn empty_in_matches_nothing_and_empty_nin_everything() {
        assert_eq!(
            tf(doc! { "age": { "$in": [] } }).unwrap().unwrap(),
            Expression::Literal(Literal::Bool(false))
        );
        assert_eq!(
            tf(doc! { "age": { "$nin": [] } }).unwrap().unwrap(),
            Expression::Literal(Literal::Bool(true))
        );
    }

    #[test]
    fn in_with_null_keeps_the_missing_field_branch() {
        // `null` inside `$in` behaves like `{f: null}`: it also matches a missing
        // field.
        assert_eq!(
            tf(doc! { "f": { "$in": [Bson::Null] } }).unwrap().unwrap(),
            tf(doc! { "f": Bson::Null }).unwrap().unwrap()
        );
    }

    #[test]
    fn ne_and_nin_negate_the_match_with_iif() {
        assert_eq!(
            tf(doc! { "age": { "$ne": 1 } }).unwrap().unwrap(),
            iif_not(mongo_eq("age", lit_i(1)))
        );
        assert_eq!(
            tf(doc! { "age": { "$nin": [1, 2] } }).unwrap().unwrap(),
            iif_not(binary(
                BinOp::Or,
                mongo_eq("age", lit_i(1)),
                mongo_eq("age", lit_i(2))
            ))
        );
    }

    #[test]
    fn in_on_multikey_path_is_multikey_eq_per_value() {
        let mk = |n| Expression::MultikeyEq {
            base: Box::new(Expression::Identifier(ALIAS.into())),
            index_path: "tags.[]".into(),
            value: Box::new(lit_i(n)),
        };
        assert_eq!(
            tf(doc! { "tags.[]": { "$in": [1, 2] } }).unwrap().unwrap(),
            binary(BinOp::Or, mk(1), mk(2))
        );
        for op in ["$ne", "$nin"] {
            let value = if op == "$ne" {
                Bson::Int32(1)
            } else {
                Bson::Array(vec![])
            };
            let err = tf(doc! { "tags.[]": { op: value } }).unwrap_err();
            assert!(
                matches!(err, TranslateError::Unsupported(Input::Filter, _)),
                "{op}: {err:?}"
            );
        }
    }

    #[test]
    fn malformed_in_operands() {
        for op in ["$in", "$nin"] {
            let err = tf(doc! { "f": { op: 1 } }).unwrap_err();
            assert!(
                matches!(err, TranslateError::Malformed(Input::Filter, _)),
                "{op}: {err:?}"
            );
        }
        let err = tf(doc! { "f": { "$in": [{ "a": 1 }] } }).unwrap_err();
        assert!(
            matches!(err, TranslateError::Unsupported(Input::Filter, _)),
            "{err:?}"
        );
        let re = bson::Regex {
            pattern: "^a".to_string().try_into().unwrap(),
            options: "".to_string().try_into().unwrap(),
        };
        let err = tf(doc! { "f": { "$in": [re] } }).unwrap_err();
        assert!(
            matches!(err, TranslateError::Unsupported(Input::Filter, _)),
            "{err:?}"
        );
    }

    #[test]
    fn datetime_literal_is_preserved() {
        // Non-textual scalars (DateTime, ObjectId) round-trip via `Value`.
        let dt = bson::DateTime::from_millis(1_000);
        let expr = tf(doc! { "when": { "$gt": dt } }).unwrap().unwrap();
        assert_eq!(
            expr,
            binary(
                BinOp::Gt,
                path("when"),
                Expression::Value(Bson::DateTime(dt))
            )
        );
    }

    #[test]
    fn document_operand_is_unsupported() {
        // A document as a comparison operand isn't a scalar to compare against.
        let err = tf(doc! { "f": { "$gt": { "nested": 1 } } }).unwrap_err();
        assert!(
            matches!(err, TranslateError::Unsupported(Input::Filter, _)),
            "{err:?}"
        );
    }

    #[test]
    fn malformed_logical_errors() {
        let err = tf(doc! { "$or": "not-an-array" }).unwrap_err();
        assert!(
            matches!(err, TranslateError::Malformed(Input::Filter, _)),
            "{err:?}"
        );
    }

    #[test]
    fn find_to_query_maps_options() {
        let raw = RawDocumentBuf::try_from(&doc! { "age": { "$gt": 18 } }).unwrap();
        let options = FindOptions {
            sort: vec![Sort {
                field: "age".into(),
                direction: FindSort::Desc,
            }],
            skip: Some(2),
            take: Some(5),
            columns: Some(vec!["name".into()]),
        };
        let q = find_to_query(&raw, &options).unwrap();

        assert!(q.filter.is_some());
        assert_eq!(q.offset, Some(2));
        assert_eq!(q.limit, Some(5));
        assert_eq!(q.order_by.len(), 1);
        assert_eq!(q.order_by[0].direction, SortDirection::Desc);
        // projection includes the pk plus selected columns as an object
        let SelectClause::Value(Expression::Object(fields)) = &q.select else {
            panic!("expected object projection, got {:?}", q.select);
        };
        let keys: Vec<&str> = fields.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(keys, vec!["_id", "name"]);
    }

    /// A find is the Mongo API, so the query it becomes carries the Mongo
    /// dialect.
    #[test]
    fn find_queries_are_mongo() {
        let raw = RawDocumentBuf::try_from(&doc! { "a": 1 }).unwrap();
        let q = find_to_query(&raw, &FindOptions::default()).unwrap();
        assert_eq!(q.dialect, slate_ast::Dialect::Mongo);
    }

    #[test]
    fn no_columns_is_identity_projection() {
        let raw = RawDocumentBuf::try_from(&doc! {}).unwrap();
        let q = find_to_query(&raw, &FindOptions::default()).unwrap();
        assert_eq!(
            q.select,
            SelectClause::Value(Expression::Identifier("c".into()))
        );
        assert_eq!(q.filter, None);
    }

    fn ua(d: Document) -> Result<Vec<Assignment>> {
        let raw = RawDocumentBuf::try_from(&d).unwrap();
        update_to_assignments(&raw)
    }

    #[test]
    fn update_errors_name_the_update() {
        // Issue #31: update errors used to read "… find filter: …".
        let cases = [
            (
                doc! { "$frob": { "a": 1 } },
                "unsupported update: unknown update operator: $frob",
            ),
            (doc! {}, "malformed update: empty update document"),
            (
                doc! { "$set": 1 },
                "malformed update: $set value must be a document",
            ),
            (
                doc! { "$rename": { "a": 1 } },
                "malformed update: $rename target must be a string",
            ),
            (
                doc! { "$inc": { "n": "x" } },
                "malformed update: $inc on field 'n' expects a number",
            ),
            (
                doc! { "$pop": { "xs": -1 } },
                "unsupported update: $pop -1 (remove the first element) on field 'xs'",
            ),
            (
                doc! { "$pop": { "xs": 2 } },
                "malformed update: $pop on field 'xs' expects 1",
            ),
        ];
        for (update, want) in cases {
            let err = ua(update.clone()).unwrap_err();
            assert_eq!(err.to_string(), want, "{update:?}");
        }
    }

    #[test]
    fn rename_onto_its_own_path_is_rejected() {
        // Issue #63: `d` → `d.f` used to delete `d`.
        let cases = [
            (
                doc! { "$rename": { "d": "d.f" } },
                "malformed update: the source and target field for $rename must not be on the same path: 'd' → 'd.f'",
            ),
            (
                doc! { "$rename": { "d.f": "d" } },
                "malformed update: the source and target field for $rename must not be on the same path: 'd.f' → 'd'",
            ),
            (
                doc! { "$rename": { "a.b": "a.b.c.d" } },
                "malformed update: the source and target field for $rename must not be on the same path: 'a.b' → 'a.b.c.d'",
            ),
            (
                doc! { "$rename": { "d": "d" } },
                "malformed update: the source and target field for $rename must differ: 'd' → 'd'",
            ),
            (
                doc! { "$rename": { "d.e": "d.e" } },
                "malformed update: the source and target field for $rename must differ: 'd.e' → 'd.e'",
            ),
        ];
        for (update, want) in cases {
            let err = ua(update.clone()).unwrap_err();
            assert!(
                matches!(err, TranslateError::Malformed(Input::Update, _)),
                "{update:?}: {err:?}"
            );
            assert_eq!(err.to_string(), want, "{update:?}");
        }
    }

    #[test]
    fn rename_compares_whole_segments() {
        // `a` is a string prefix of `ab` but not a path prefix.
        for (from, to) in [("a", "ab"), ("ab", "a"), ("a.b", "a.bc"), ("a.b", "a.c")] {
            let got = ua(doc! { "$rename": { from: to } }).unwrap();
            assert_eq!(got.len(), 2, "{from} → {to}");
            assert_eq!(got[0].path, split_path(to));
            assert_eq!(got[0].op, UpdateOp::RenameTarget);
            assert_eq!(got[1].path, split_path(from));
            assert_eq!(got[1].op, UpdateOp::RenameSource);
        }
    }

    #[test]
    fn conflicting_update_paths_are_rejected() {
        // Issue #64: one of the overlapping writes used to win silently.
        let conflict = |path: &str, at: &str| {
            format!(
                "malformed update: updating the path '{path}' would create a conflict at '{at}'"
            )
        };
        let cases = [
            // The three rows of the issue.
            (
                doc! { "$unset": { "s": "" }, "$set": { "s.x": 1 } },
                conflict("s.x", "s"),
            ),
            (
                doc! { "$pop": { "tags": 1 }, "$push": { "tags": 9 } },
                conflict("tags", "tags"),
            ),
            (
                doc! { "$set": { "d": 5 }, "$inc": { "d.e": 1 } },
                conflict("d.e", "d"),
            ),
            // Same field, two operators; and the deeper path first.
            (
                doc! { "$set": { "v": 10 }, "$inc": { "v": 1 } },
                conflict("v", "v"),
            ),
            (
                doc! { "$inc": { "a.b.c": 1 }, "$set": { "a": 1 } },
                conflict("a.b.c", "a"),
            ),
            // Within one operator, including through a bare field.
            (doc! { "$set": { "a": 1, "a.b": 2 } }, conflict("a.b", "a")),
            (doc! { "a": 1, "$inc": { "a": 1 } }, conflict("a", "a")),
            // A rename's source and its target each conflict with other writes.
            (
                doc! { "$rename": { "a": "b" }, "$set": { "a.x": 1 } },
                conflict("a.x", "a"),
            ),
            (
                doc! { "$rename": { "a": "b" }, "$set": { "b": 1 } },
                conflict("b", "b"),
            ),
            (
                doc! { "$rename": { "a": "c", "b": "c" } },
                conflict("c", "c"),
            ),
            (
                doc! { "$rename": { "a": "x", "x.y": "z" } },
                conflict("x.y", "x"),
            ),
        ];
        for (update, want) in cases {
            let err = ua(update.clone()).unwrap_err();
            assert!(
                matches!(err, TranslateError::Malformed(Input::Update, _)),
                "{update:?}: {err:?}"
            );
            assert_eq!(err.to_string(), want, "{update:?}");
        }
    }

    #[test]
    fn non_overlapping_update_paths_are_accepted() {
        for update in [
            // Siblings under one parent.
            doc! { "$set": { "a.b": 1 }, "$inc": { "a.c": 1 } },
            doc! { "$set": { "a.b": 1, "a.c": 2 } },
            // A string prefix that isn't a path prefix.
            doc! { "$set": { "a": 1 }, "$inc": { "ab": 1, "a_b": 1 } },
            doc! { "$set": { "a.b": 1 }, "$inc": { "a.bc": 1 } },
            // A valid rename alongside writes to other fields.
            doc! { "$rename": { "a.b": "a.c" }, "$set": { "a.d": 1 } },
            doc! { "$rename": { "a": "b", "c": "d" }, "$unset": { "e": "" } },
        ] {
            assert!(ua(update.clone()).is_ok(), "{update:?}");
        }
    }

    #[test]
    fn push_errors_name_the_mongo_operator() {
        // Not the internal `rpush`/`lpush` function names.
        let err = ua(doc! { "$push": 1 }).unwrap_err();
        assert_eq!(
            err.to_string(),
            "malformed update: $push value must be a document"
        );
        let err = ua(doc! { "$lpush": 1 }).unwrap_err();
        assert_eq!(
            err.to_string(),
            "malformed update: $lpush value must be a document"
        );
    }

    #[test]
    fn filter_errors_name_the_find_filter() {
        let err = tf(doc! { "age": { "$size": 2 } }).unwrap_err();
        assert!(
            matches!(err, TranslateError::Unsupported(Input::Filter, _)),
            "{err:?}"
        );
        assert!(
            err.to_string().starts_with("unsupported find filter: "),
            "{err}"
        );
        let err = tf(doc! { "$or": 1 }).unwrap_err();
        assert!(
            err.to_string().starts_with("malformed find filter: "),
            "{err}"
        );
    }
}
