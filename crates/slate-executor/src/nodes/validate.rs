//! Native validators: resolve a collection's bindings, then check a document.
//!
//! Each entry is a binding `(validator_name, native_function_name)`. The native
//! names are resolved against the database-scoped [`ValidatorBag`] **once, up
//! front** — not per row: the executor is single-threaded per query and the bag
//! is read live, so one lookup per validator per query suffices (this mirrors how
//! UDFs bake their resolved handle once at compile). A [`Verdict::Reject`] aborts
//! the write with an error. With no bag attached, validation is skipped.
//!
//! The write nodes call this through [`WriteGate`](super::hooks::WriteGate), with
//! the final document, because only they know it.
//!
//! The body is user code, so it runs behind a `catch_unwind`: a panic aborts the
//! write (fail-safe), as does a validator returning a
//! [`ValidatorError`](slate_validator::ValidatorError). A dangling binding (the
//! bound function is not registered) aborts the write up front, before any
//! document is processed — fail-safe *and* fail-fast.

use std::fmt::Display;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use slate_engine::EngineError;
use slate_validator::{Validator, ValidatorBag, ValidatorCtx, Verdict};

use crate::ExecError;

/// A resolved validator binding: its name (kept for error messages) paired with
/// its live implementation. A plan owns its names (`String`); a trigger's write
/// borrows them from the snapshot (`&str`).
pub(crate) type ResolvedValidator<N = String> = (N, Arc<dyn Validator>);

/// Resolve every `(validator_name, native_function_name)` binding against the
/// live bag, once per statement (or per trigger write).
pub(crate) fn resolve<N, F>(
    bag: Option<&ValidatorBag>,
    validators: impl IntoIterator<Item = (N, F)>,
) -> Result<Vec<ResolvedValidator<N>>, ExecError>
where
    N: Display,
    F: AsRef<str>,
{
    let Some(bag) = bag else {
        return Ok(Vec::new());
    };
    validators
        .into_iter()
        .map(|(name, func)| match bag.get(func.as_ref()) {
            Some(validator) => Ok((name, validator)),
            None => Err(ExecError::Validation(format!(
                "validator '{name}' is bound to native function '{}', which is not registered",
                func.as_ref()
            ))),
        })
        .collect()
}

/// Refuse a document that is too deep to store, with the error storing it gives.
pub(crate) fn check_depth(doc: &bson::RawDocument) -> Result<(), ExecError> {
    slate_rawbson::check_depth(doc)
        .map_err(|e| ExecError::Engine(EngineError::InvalidDocument(e.to_string())))
}

/// Run each validator on `doc`, stopping at the first that does not accept it.
/// A document that is too deep never reaches one.
pub(crate) fn check<N: Display>(
    validators: &[ResolvedValidator<N>],
    doc: &bson::RawDocument,
) -> Result<(), ExecError> {
    if !validators.is_empty() {
        check_depth(doc)?;
    }
    let ctx = ValidatorCtx::new(doc);

    for (name, validator) in validators {
        // The body is the application's code; a panic must abort the write, not
        // unwind through the engine. `AssertUnwindSafe` is sound here — `ctx` and
        // the borrowed `validator` are dropped on a panic.
        match std::panic::catch_unwind(AssertUnwindSafe(|| validator.check(&ctx))) {
            Ok(Ok(Verdict::Accept)) => {}
            Ok(Ok(Verdict::Reject(reason))) => {
                return Err(ExecError::Validation(format!("{name}: {reason}")));
            }
            Ok(Err(err)) => {
                return Err(ExecError::Validation(format!(
                    "validator '{name}' failed: {err}"
                )));
            }
            Err(_) => {
                return Err(ExecError::Validation(format!(
                    "validator '{name}' panicked"
                )));
            }
        }
    }
    Ok(())
}
