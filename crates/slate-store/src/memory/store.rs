use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use arc_swap::ArcSwap;
use imbl::OrdMap;

use crate::error::StoreError;
use crate::store::{BackupStore, Store};

use super::transaction::MemoryTransaction;

pub(crate) type ColumnFamily = OrdMap<Vec<u8>, Vec<u8>>;

/// Every column family at one commit. Cloning is O(1) (structural sharing), and
/// so is the clone-on-write of a family inside it.
pub(crate) type ColumnFamilies = OrdMap<String, Arc<ColumnFamily>>;

/// The whole committed state sits behind one pointer. A reader takes its snapshot
/// with a single lock-free load, and a commit publishes with a single swap, so no
/// reader can see part of a commit.
///
/// Every change to `committed` is made while holding `write_lock`: load, modify,
/// swap. Skipping the lock would let one writer's swap erase another's.
pub struct MemoryStore {
    committed: ArcSwap<ColumnFamilies>,
    write_lock: Mutex<()>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self {
            committed: ArcSwap::from_pointee(OrdMap::new()),
            write_lock: Mutex::new(()),
        }
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquire the write lock. Only one write transaction can exist at a time.
    pub(crate) fn acquire_write_lock(&self) -> Result<MutexGuard<'_, ()>, StoreError> {
        self.write_lock
            .lock()
            .map_err(|e| StoreError::Storage(format!("write lock poisoned: {e}")))
    }

    /// The committed state as of now.
    pub(crate) fn snapshot(&self) -> ColumnFamilies {
        // Clone justified: O(1), and the transaction needs its own working copy.
        ColumnFamilies::clone(&self.committed.load())
    }

    /// Replace the committed state. `_guard` proves the caller holds the write
    /// lock, and must have held it since taking the snapshot `state` derives from.
    pub(crate) fn publish(&self, state: ColumnFamilies, _guard: &MutexGuard<'_, ()>) {
        self.committed.store(Arc::new(state));
    }
}

pub(crate) fn cf_not_found(name: &str) -> StoreError {
    StoreError::Storage(format!("column family not found: {name}"))
}

/// The column family `name`, for writing. Copies it on first write if a snapshot
/// still shares it, which is O(1).
pub(crate) fn cf_mut<'a>(
    state: &'a mut ColumnFamilies,
    name: &str,
) -> Result<&'a mut ColumnFamily, StoreError> {
    state
        .get_mut(name)
        .map(Arc::make_mut)
        .ok_or_else(|| cf_not_found(name))
}

/// Add an empty column family unless it already exists.
pub(crate) fn ensure_cf(state: &mut ColumnFamilies, name: &str) {
    if !state.contains_key(name) {
        state.insert(name.to_string(), Arc::new(OrdMap::new()));
    }
}

impl Store for MemoryStore {
    type Txn<'a> = MemoryTransaction<'a>;

    fn begin(&self, read_only: bool) -> Result<Self::Txn<'_>, StoreError> {
        if read_only {
            Ok(MemoryTransaction::new_read_only(self))
        } else {
            let guard = self.acquire_write_lock()?;
            Ok(MemoryTransaction::new_writable(self, guard))
        }
    }

    fn create_cf(&self, name: &str) -> Result<(), StoreError> {
        let guard = self.acquire_write_lock()?;
        let mut state = self.snapshot();
        ensure_cf(&mut state, name);
        self.publish(state, &guard);
        Ok(())
    }

    fn drop_cf(&self, name: &str) -> Result<(), StoreError> {
        let guard = self.acquire_write_lock()?;
        let mut state = self.snapshot();
        state.remove(name);
        self.publish(state, &guard);
        Ok(())
    }

    /// Waits for any open write transaction, as redb does: pruning around one
    /// would lose whichever of the two published first.
    fn delete_range(&self, cf: &str, range: impl RangeBounds<Vec<u8>>) -> Result<(), StoreError> {
        let guard = self.acquire_write_lock()?;
        let mut state = self.snapshot();
        let data = cf_mut(&mut state, cf)?;

        let keys_to_delete: Vec<Vec<u8>> = data
            .range(range_to_ord_bounds(&range))
            .map(|(k, _)| k.clone())
            .collect();

        for key in keys_to_delete {
            data.remove(&key);
        }

        self.publish(state, &guard);
        Ok(())
    }
}

impl BackupStore for MemoryStore {
    fn backup(&self, _dest: &Path) -> Result<(), StoreError> {
        Err(StoreError::Storage(
            "backup is not supported for in-memory stores".into(),
        ))
    }
}

/// Convert RangeBounds<Vec<u8>> to concrete bounds for OrdMap::range.
pub(crate) fn range_to_ord_bounds(
    range: &impl RangeBounds<Vec<u8>>,
) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    let start = match range.start_bound() {
        Bound::Included(b) => Bound::Included(b.clone()),
        Bound::Excluded(b) => Bound::Excluded(b.clone()),
        Bound::Unbounded => Bound::Unbounded,
    };
    let end = match range.end_bound() {
        Bound::Included(b) => Bound::Included(b.clone()),
        Bound::Excluded(b) => Bound::Excluded(b.clone()),
        Bound::Unbounded => Bound::Unbounded,
    };
    (start, end)
}
