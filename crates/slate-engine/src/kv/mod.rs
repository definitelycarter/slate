mod catalog;
mod formats;
mod migrate;
mod transaction;
mod verify;

pub use transaction::KvTransaction;
pub use verify::{IntegrityIssue, IntegrityReport};

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use std::path::Path;

use slate_store::{BackupStore, Durability, Store};

use crate::error::EngineError;

pub const SYS_CF: &str = "_sys_";
pub const DEFAULT_CF: &str = "default_cf";

/// Serializable collection metadata stored in the `_sys_` CF.
///
/// The column family is encoded in the key, not in this struct.
#[derive(Serialize, Deserialize)]
pub(crate) struct CollectionMeta {
    pub pk: String,
    pub ttl: String,
    /// Catalog format version that wrote this metadata. `#[serde(default)]` so a
    /// pre-versioning blob (no field) reads as `0`; new collections stamp the
    /// current [`formats::CATALOG_VERSION`]. Informational in v1 — the
    /// authoritative open-time gate is the store-level `catalog` format marker
    /// (see [`formats`]) — but it lets a future catalog change branch
    /// per-collection without a store-wide migration.
    #[serde(default)]
    pub version: u8,
}

fn default_clock() -> i64 {
    millis_since_epoch(SystemTime::now())
}

/// Millis since the Unix epoch, negative for times before 1970 (e.g. a board
/// without an RTC that booted before syncing its clock) instead of panicking.
fn millis_since_epoch(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(since) => since.as_millis() as i64,
        Err(before) => -(before.duration().as_millis() as i64),
    }
}

// ── KvEngine ───────────────────────────────────────────────────

pub struct KvEngine<S> {
    store: S,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
}

impl<S: Store> KvEngine<S> {
    pub fn new(store: S) -> Self {
        let _ = store.create_cf(SYS_CF);
        Self {
            store,
            clock: Arc::new(default_clock),
        }
    }

    pub fn with_clock(store: S, clock: impl Fn() -> i64 + Send + Sync + 'static) -> Self {
        let _ = store.create_cf(SYS_CF);
        Self {
            store,
            clock: Arc::new(clock),
        }
    }
}

impl<S: Store + BackupStore> KvEngine<S> {
    pub fn backup(&self, dest: &Path) -> Result<(), EngineError> {
        self.store.backup(dest)?;
        Ok(())
    }
}

impl<S: Store> KvEngine<S> {
    /// Begin a write transaction at an explicit durability level, overriding the
    /// store's default for this one transaction. Threads to the backend's native
    /// flush control via [`Store::begin_with_durability`].
    pub fn begin_with_durability(
        &self,
        durability: Durability,
    ) -> Result<KvTransaction<'_, S>, EngineError> {
        let now_millis = (self.clock)();
        let txn = self.store.begin_with_durability(durability)?;
        Ok(KvTransaction {
            txn,
            now_millis,
            catalog_cache: std::cell::RefCell::new(std::collections::HashMap::new()),
        })
    }

    /// The store's default durability level.
    pub fn default_durability(&self) -> Durability {
        self.store.default_durability()
    }
}

impl<S: Store> crate::traits::Engine for KvEngine<S> {
    type Txn<'a>
        = KvTransaction<'a, S>
    where
        S: 'a;

    fn begin(&self, read_only: bool) -> Result<Self::Txn<'_>, EngineError> {
        let now_millis = (self.clock)();
        let txn = self.store.begin(read_only)?;
        Ok(KvTransaction {
            txn,
            now_millis,
            catalog_cache: std::cell::RefCell::new(std::collections::HashMap::new()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn millis_since_epoch_after_epoch_is_positive() {
        let t = UNIX_EPOCH + Duration::from_millis(1_234);
        assert_eq!(millis_since_epoch(t), 1_234);
    }

    #[test]
    fn millis_since_epoch_before_epoch_is_negative_not_a_panic() {
        let t = UNIX_EPOCH - Duration::from_millis(5_000);
        assert_eq!(millis_since_epoch(t), -5_000);
    }
}
