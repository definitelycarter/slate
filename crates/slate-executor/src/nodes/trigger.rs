//! The `Trigger` node — fire native triggers on each document as a side effect.
//!
//! Used before a delete (a tap that passes documents through) and after any
//! mutation but upsert (wrapping the plan's output). The other before-triggers
//! fire inside the write nodes, through [`WriteGate`](super::hooks::WriteGate),
//! which reuses [`resolve`] and [`fire`]. Each trigger receives the firing action,
//! the candidate document, and a [`TriggerCtx`] exposing `get`/`put`/`delete`/
//! `merge` over the transaction — confined to the firing column family by [`CfScopedTxn`]
//! (the trigger names a collection, never a cf). With no trigger bag or no
//! bindings, this is a passthrough.
//!
//! Bindings resolve **once per query** (not per row): a dangling binding (bound
//! but never registered) aborts up front, before any document is processed —
//! fail-safe, mirroring the validator path. A trigger body that errors or panics
//! likewise aborts the write (the panic is caught at this seam).
//!
//! ## Trigger writes
//!
//! Every operation finds its document as an upsert does: one stored under an
//! equal number of another type counts, and keeps its stored `_id`, so a trigger
//! can't store two documents whose `_id`s are equal.
//!
//! A trigger's `put` and `merge` run the **target** collection's validators on
//! the document as it will be stored (for a merge, the merged result), looked up
//! per write through [`TargetValidators`]. A rejection, or a dangling validator
//! binding on the target, stores nothing and returns
//! [`TriggerError::Invalid`]; it is also recorded, so the user write fails even
//! if the trigger ignores the error. `delete` stores nothing and is not
//! validated, as for a user delete.
//!
//! A trigger's writes do **not** fire the target collection's triggers. Triggers
//! are side effects of the user's write, not of each other's, so a trigger that
//! writes into its own collection cannot recurse.

use std::cell::RefCell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use bson::raw::{RawBsonRef, RawDocumentBuf};
use bson::{RawBson, RawDocument};
use slate_engine::{Catalog, EngineTransaction};
use slate_rawbson::other_equal_ids;
use slate_trigger::{Trigger, TriggerBag, TriggerCtx, TriggerError, TriggerTxn};
use slate_validator::ValidatorBag;

use super::validate;
use crate::{ExecEnv, ExecError, ValidatorBindings, ValueIter};

/// A resolved trigger binding: the trigger's name (kept for error messages)
/// paired with its live implementation, looked up from the bag once per query.
pub(crate) type ResolvedTrigger = (String, Arc<dyn Trigger>);

/// What a trigger's `put` and `merge` must pass: the validators of the
/// collection written to, resolved per write against the live bag.
#[derive(Clone, Default)]
pub(crate) struct TargetValidators<'a> {
    bag: Option<&'a ValidatorBag>,
    bindings: Option<Arc<dyn ValidatorBindings>>,
}

impl<'a> TargetValidators<'a> {
    /// Take the validator bag and every collection's bindings from `env`.
    pub(crate) fn from_env(env: &ExecEnv<'a>) -> Self {
        Self {
            bag: env.validator,
            // A refcount bump, once per write statement: the trigger stream
            // outlives the executor's env, so it holds its own handle.
            bindings: env.validator_bindings.clone(),
        }
    }

    /// Resolve the validators of `collection` in `cf` against the live bag.
    /// A dangling binding is an error, as for a user write.
    fn resolve(
        &self,
        cf: &str,
        collection: &str,
    ) -> Result<Vec<validate::ResolvedValidator<&str>>, ExecError> {
        let Some(bindings) = &self.bindings else {
            return Ok(Vec::new());
        };
        validate::resolve(
            self.bag,
            bindings
                .validators_for(cf, collection)
                .iter()
                .map(|(name, func)| (name.as_str(), func.as_str())),
        )
    }
}

pub(crate) fn execute<'a, T: EngineTransaction + Catalog>(
    txn: &'a T,
    bag: Option<&'a TriggerBag>,
    targets: TargetValidators<'a>,
    cf: String,
    action: String,
    triggers: Vec<(String, String)>,
    source: ValueIter<'a>,
) -> Result<ValueIter<'a>, ExecError> {
    let resolved = resolve(bag, triggers)?;
    if resolved.is_empty() {
        return Ok(source);
    }

    Ok(Box::new(source.map(move |result| {
        let opt = result?;
        if let Some(RawBson::Document(ref d)) = opt {
            fire(txn, &targets, &cf, &resolved, &action, d)?;
        }
        Ok(opt)
    })))
}

/// Resolve `(trigger_name, native_func)` bindings against the live bag, once per
/// query. A dangling binding (bound but unregistered) is an error — caught here,
/// before any document is processed, so it aborts the whole write (fail-safe).
/// With no bag, nothing resolves (triggers are skipped), exactly as a database
/// that never registers a trigger fires none.
///
/// Exposed so the write nodes share the same resolve-once + fail-fast behavior.
pub(crate) fn resolve(
    bag: Option<&TriggerBag>,
    triggers: Vec<(String, String)>,
) -> Result<Vec<ResolvedTrigger>, ExecError> {
    let Some(bag) = bag else {
        return Ok(Vec::new());
    };
    triggers
        .into_iter()
        .map(|(name, func)| match bag.get(&func) {
            Some(trigger) => Ok((name, trigger)),
            None => Err(ExecError::Trigger(format!(
                "trigger '{name}' is bound to native function '{func}', which is not registered"
            ))),
        })
        .collect()
}

/// Fire each resolved trigger for `action` on `doc`, under `catch_unwind`. A
/// returned error or a panic aborts the write, and so does a write the trigger
/// made that the target's validators refused, even if the trigger ignored it.
/// Exposed so the write nodes reuse it for the triggers they fire themselves.
pub(crate) fn fire<T: EngineTransaction + Catalog>(
    txn: &T,
    targets: &TargetValidators<'_>,
    cf: &str,
    triggers: &[ResolvedTrigger],
    action: &str,
    doc: &RawDocument,
) -> Result<(), ExecError> {
    let scoped = CfScopedTxn {
        txn,
        cf,
        targets,
        refused: RefCell::new(None),
    };
    let ctx = TriggerCtx::new(action, doc, &scoped);
    for (name, trigger) in triggers {
        let outcome = catch_unwind(AssertUnwindSafe(|| trigger.fire(&ctx)));
        // A refused write wins over whatever the body returned: it is the cause
        // of a propagated error, and it must not be lost if the body swallowed it.
        if let Some(refusal) = scoped.refused.borrow_mut().take() {
            return Err(ExecError::Validation(format!("trigger '{name}' {refusal}")));
        }
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                return Err(ExecError::Trigger(format!(
                    "trigger '{name}' failed: {err}"
                )));
            }
            Err(_) => {
                return Err(ExecError::Trigger(format!("trigger '{name}' panicked")));
            }
        }
    }
    Ok(())
}

/// The executor-side [`TriggerTxn`]: the column-family-confined read-write
/// surface a trigger acts through. `cf` is fixed at construction (the firing
/// collection's column family); the trait exposes only a *collection* argument,
/// so a trigger structurally cannot reach across column families. A failing
/// capability operation surfaces as [`TriggerError::Txn`], which aborts the write.
///
/// `put` and `merge` validate against the target collection first; the first
/// refusal is kept in `refused` for [`fire`] to report.
struct CfScopedTxn<'a, T> {
    txn: &'a T,
    cf: &'a str,
    targets: &'a TargetValidators<'a>,
    refused: RefCell<Option<String>>,
}

impl<'a, T> CfScopedTxn<'a, T> {
    /// Resolve `collection`'s validators before anything is read or written, so
    /// a dangling binding refuses even a write that turns out to change nothing.
    fn validators(
        &self,
        collection: &str,
    ) -> Result<Vec<validate::ResolvedValidator<&'a str>>, TriggerError> {
        self.targets
            .resolve(self.cf, collection)
            .map_err(|err| self.refuse(collection, err))
    }

    /// Check `doc`, about to be stored in `collection`, against `validators`.
    fn check(
        &self,
        collection: &str,
        validators: &[validate::ResolvedValidator<&str>],
        doc: &RawDocument,
    ) -> Result<(), TriggerError> {
        validate::check(validators, doc).map_err(|err| self.refuse(collection, err))
    }

    /// Record a refusal for [`fire`] (the first one only) and return it to the
    /// trigger as [`TriggerError::Invalid`].
    fn refuse(&self, collection: &str, err: ExecError) -> TriggerError {
        // The reason alone: `fire` wraps the refusal in a validation error again.
        let reason = match err {
            ExecError::Validation(reason) => reason,
            other => other.to_string(),
        };
        let mut refused = self.refused.borrow_mut();
        if refused.is_none() {
            *refused = Some(format!(
                "wrote a document to '{collection}' that was refused: {reason}"
            ));
        }
        TriggerError::Invalid(format!("'{collection}' refused the document: {reason}"))
    }
}

impl<T: EngineTransaction + Catalog> TriggerTxn for CfScopedTxn<'_, T> {
    fn get(
        &self,
        collection: &str,
        id: RawBsonRef<'_>,
    ) -> Result<Option<RawDocumentBuf>, TriggerError> {
        let handle = self.txn.collection(self.cf, collection).map_err(txn_err)?;
        self.txn.get_equal(&handle, &id).map_err(txn_err)
    }

    fn put(&self, collection: &str, doc: &RawDocument) -> Result<(), TriggerError> {
        let handle = self.txn.collection(self.cf, collection).map_err(txn_err)?;
        let validators = self.validators(collection)?;
        let pk_path = handle.pk_path();
        let numeric_id = doc.get(pk_path).map_err(txn_err)?.filter(has_equal_ids);
        let Some(id) = numeric_id else {
            // Only one key can hold this id. (A missing one fails in `put`.)
            self.check(collection, &validators, doc)?;
            return self.txn.put(&handle, doc).map_err(txn_err);
        };
        match self.txn.get_equal(&handle, &id).map_err(txn_err)? {
            Some(old) => {
                let doc = with_id_of(doc, &old, pk_path).map_err(txn_err)?;
                self.check(collection, &validators, &doc)?;
                self.txn.put(&handle, &doc).map_err(txn_err)
            }
            None => {
                self.check(collection, &validators, doc)?;
                self.txn.put_nx(&handle, doc).map_err(txn_err)
            }
        }
    }

    fn merge(&self, collection: &str, doc: &RawDocument) -> Result<(), TriggerError> {
        let handle = self.txn.collection(self.cf, collection).map_err(txn_err)?;
        let validators = self.validators(collection)?;
        let pk_path = handle.pk_path();
        // Locate the existing row by `doc`'s own pk value. Note the row is read
        // twice on the existing-row leg: once here to feed `raw_merge`, then
        // again inside `put`, which re-reads it to diff index entries. Collapsing
        // that would need a merge-aware engine primitive — not worth it here.
        let id = doc
            .get(pk_path)
            .map_err(txn_err)?
            .ok_or_else(|| TriggerError::Txn(format!("merge doc missing pk field '{pk_path}'")))?;
        match self.txn.get_equal(&handle, &id).map_err(txn_err)? {
            // Existing row → overlay `doc`'s fields onto it (pk preserved).
            // `raw_merge` returns `None` when nothing changed — a no-op write.
            // Only the merged result is validated, as for a user merge.
            Some(old) => match slate_rawbson::raw_merge(&old, doc, pk_path).map_err(txn_err)? {
                Some(merged) => {
                    self.check(collection, &validators, &merged)?;
                    self.txn.put(&handle, &merged).map_err(txn_err)
                }
                None => Ok(()),
            },
            // No row → insert `doc` as-is (the upsert leg).
            None => {
                self.check(collection, &validators, doc)?;
                self.txn.put_nx(&handle, doc).map_err(txn_err)
            }
        }
    }

    fn delete(&self, collection: &str, id: RawBsonRef<'_>) -> Result<(), TriggerError> {
        let handle = self.txn.collection(self.cf, collection).map_err(txn_err)?;
        if has_equal_ids(&id)
            && let Some(old) = self.txn.get_equal(&handle, &id).map_err(txn_err)?
            && let Some(stored_id) = old.get(handle.pk_path()).map_err(txn_err)?
        {
            return self.txn.delete(&handle, &stored_id).map_err(txn_err);
        }
        self.txn.delete(&handle, &id).map_err(txn_err)
    }
}

/// Whether a document could be stored under another id equal to `id`.
fn has_equal_ids(id: &RawBsonRef<'_>) -> bool {
    other_equal_ids(*id).next().is_some()
}

/// `doc` with the primary key of `old`, in the place `doc` has its own.
fn with_id_of(
    doc: &RawDocument,
    old: &RawDocument,
    pk_path: &str,
) -> Result<RawDocumentBuf, bson::error::Error> {
    let stored_id = old.get(pk_path)?;
    let mut out = RawDocumentBuf::new();
    for entry in doc.iter() {
        let (key, value) = entry?;
        let value = match stored_id {
            Some(id) if key == pk_path => id,
            _ => value,
        };
        out.append(key, value);
    }
    Ok(out)
}

fn txn_err(e: impl std::fmt::Display) -> TriggerError {
    TriggerError::Txn(e.to_string())
}
