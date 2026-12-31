//! The hooks a write node runs itself, between building a document and storing it.
//!
//! Only the write node knows the document it is about to store: it generates the
//! primary key, applies the assignments, rebuilds the replacement, or merges. So
//! validation cannot be a separate plan node below it. Each write node calls
//! [`before_write`](WriteGate::before_write) with the finished document, which
//! validates it and only then fires the before-triggers. A rejected document
//! therefore fires no trigger, and a trigger's own writes cannot change what was
//! validated: the node stores that same document. Those writes are validated
//! against their own target collection (see [`trigger`]).

use bson::RawDocument;
use slate_engine::{Catalog, EngineTransaction};
use slate_planner::WriteHooks;

use super::{trigger, validate};
use crate::{ExecEnv, ExecError};

/// A write's hooks, resolved against the live bags once per statement.
pub(crate) struct WriteGate<'a> {
    cf: String,
    validators: Vec<validate::ResolvedValidator>,
    triggers: Vec<trigger::ResolvedTrigger>,
    /// The validators a trigger's own writes must pass, by target collection.
    targets: trigger::TargetValidators<'a>,
}

impl<'a> WriteGate<'a> {
    /// Resolve `hooks` up front, so a dangling binding aborts the statement
    /// before any document is touched.
    pub(crate) fn resolve(
        env: &ExecEnv<'a>,
        cf: String,
        hooks: WriteHooks,
    ) -> Result<Self, ExecError> {
        Ok(Self {
            cf,
            validators: validate::resolve(env.validator, hooks.validators)?,
            triggers: trigger::resolve(env.trigger, hooks.triggers)?,
            targets: trigger::TargetValidators::from_env(env),
        })
    }

    /// Validate `to_store`, the document exactly as it will be written, then fire
    /// the triggers for `action` with `trigger_doc` (the old document for an
    /// update, the new one for an insert).
    pub(crate) fn before_write<T: EngineTransaction + Catalog>(
        &self,
        txn: &T,
        action: &str,
        trigger_doc: &RawDocument,
        to_store: &RawDocument,
    ) -> Result<(), ExecError> {
        // The engine refuses a document that is too deep when it writes it, but
        // validators and triggers run first and may decode it.
        if !self.triggers.is_empty() {
            validate::check_depth(to_store)?;
        }
        validate::check(&self.validators, to_store)?;
        self.fire(txn, action, trigger_doc)
    }

    /// Fire the triggers for `action` without validating: after a write, or when
    /// the document turned out unchanged and nothing will be stored.
    pub(crate) fn fire<T: EngineTransaction + Catalog>(
        &self,
        txn: &T,
        action: &str,
        doc: &RawDocument,
    ) -> Result<(), ExecError> {
        trigger::fire(txn, &self.targets, &self.cf, &self.triggers, action, doc)
    }
}
