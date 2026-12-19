//! The `Update` write node — apply an `UPDATE`'s assignments to each document.
//!
//! Each assignment's right-hand expression is evaluated against the document and
//! the result written to its target path (an undefined result removes the field)
//! via `slate-eval`, then the rebuilt document is written back. Yields the
//! mutated documents; documents left unchanged are dropped.
//!
//! A type mismatch (`$inc` on a string, a dotted path through a scalar) comes
//! back from `apply_assignments` before `txn.put`, so a failing document is
//! never half-updated. The error ends the stream: `update_many` stops at the
//! first failing document, and documents written before it stay written in the
//! open transaction (as in MongoDB), for the caller to commit or roll back.

use std::rc::Rc;

use bson::{Document, RawBson};
use slate_ast::{Assignment, Dialect};
use slate_engine::{Catalog, CollectionHandle, EngineTransaction};

use super::hooks::WriteGate;
use crate::watch::WatchSink;
use crate::{ExecError, ValueIter};

/// The alias the find front-end binds the matched document to (matches
/// `slate_query::ALIAS`); the assignments' right-hand sides reference document
/// fields through it. Hard-coded while `UPDATE` only originates from the Mongo
/// write path — a future SQL `UPDATE` would thread its own alias.
const UPDATE_ALIAS: &str = "c";

pub(crate) fn execute<'a, T: EngineTransaction + Catalog>(
    txn: &'a T,
    handle: CollectionHandle<T::Cf>,
    gate: WriteGate<'a>,
    assignments: Vec<Assignment>,
    dialect: Dialect,
    source: ValueIter<'a>,
    watch: Option<Rc<WatchSink>>,
) -> Result<ValueIter<'a>, ExecError> {
    // Update assignments never reference `@parameters`, so an empty set suffices.
    let params = Document::new();
    Ok(Box::new(source.map(move |result| {
        let old = match result? {
            Some(RawBson::Document(d)) => d,
            _ => return Ok(None),
        };

        match slate_eval::apply_assignments(&old, UPDATE_ALIAS, &assignments, &params, dialect)? {
            Some(mutated) => {
                gate.before_write(txn, "updating", &old, &mutated)?;
                txn.put(&handle, &mutated)?;
                // Update has both states — the watch recasts (enter/leave/stay)
                // from the filter evaluated on each.
                if let Some(sink) = &watch {
                    sink.capture(
                        handle.cf_name(),
                        handle.name(),
                        handle.pk_path(),
                        Some(&old),
                        Some(&mutated),
                    )?;
                }
                Ok(Some(RawBson::Document(mutated)))
            }
            // Unchanged: nothing is stored, so there is nothing to validate.
            None => {
                gate.fire(txn, "updating", &old)?;
                Ok(None)
            }
        }
    })))
}
