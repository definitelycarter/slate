use std::cell::RefCell;
use std::ops::{Bound, RangeBounds};
use std::sync::{Arc, MutexGuard};

use imbl::ordmap::RangedIter;

use crate::error::StoreError;
use crate::store::{Transaction, increment_prefix};

use super::store::{
    ColumnFamilies, ColumnFamily, MemoryStore, cf_mut, cf_not_found, ensure_cf, range_to_ord_bounds,
};

// ── Lazy prefix iterator ─────────────────────────────────────

/// Lazily iterates over an `OrdMap` prefix range without collecting into a Vec.
///
/// Owns the `Arc<ColumnFamily>` to keep the map alive while iterating.
/// Uses `unsafe` to extend the `RangedIter` lifetime — safe because the OrdMap
/// is heap-allocated behind the Arc and won't be dropped while this struct exists.
struct PrefixIter {
    _data: Arc<ColumnFamily>,
    iter: RangedIter<'static, Vec<u8>, Vec<u8>>,
    prefix: Vec<u8>,
    reverse: bool,
}

impl PrefixIter {
    fn forward(data: Arc<ColumnFamily>, prefix: Vec<u8>) -> Self {
        // SAFETY: `data` is heap-allocated via Arc and won't be dropped or moved
        // while this struct exists. The RangedIter borrows from the OrdMap inside
        // the Arc. We transmute the lifetime to 'static.
        let iter: RangedIter<'static, Vec<u8>, Vec<u8>> =
            unsafe { std::mem::transmute(data.range(prefix.clone()..)) };
        Self {
            _data: data,
            iter,
            prefix,
            reverse: false,
        }
    }

    fn reverse(data: Arc<ColumnFamily>, prefix: Vec<u8>) -> Self {
        // SAFETY: same as forward — Arc keeps OrdMap alive for the struct's lifetime.
        let iter: RangedIter<'static, Vec<u8>, Vec<u8>> =
            if let Some(upper) = increment_prefix(&prefix) {
                unsafe {
                    std::mem::transmute::<
                        RangedIter<'_, Vec<u8>, Vec<u8>>,
                        RangedIter<'static, Vec<u8>, Vec<u8>>,
                    >(data.range(prefix.clone()..upper))
                }
            } else {
                // All 0xFF — no upper bound; use open-ended range (starts_with filter applies).
                unsafe {
                    std::mem::transmute::<
                        RangedIter<'_, Vec<u8>, Vec<u8>>,
                        RangedIter<'static, Vec<u8>, Vec<u8>>,
                    >(data.range(prefix.clone()..))
                }
            };
        Self {
            _data: data,
            iter,
            prefix,
            reverse: true,
        }
    }
}

impl Iterator for PrefixIter {
    type Item = Result<(Vec<u8>, Vec<u8>), StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        let (k, v) = if self.reverse {
            self.iter.next_back()?
        } else {
            self.iter.next()?
        };
        if !k.starts_with(&self.prefix) {
            return None;
        }
        Some(Ok((k.clone(), v.clone())))
    }
}

/// Lazily iterates over an `OrdMap` key range without collecting into a Vec.
///
/// Owns the `Arc<ColumnFamily>` to keep the map alive while iterating.
/// Uses `unsafe` to extend the `RangedIter` lifetime — safe because the OrdMap
/// is heap-allocated behind the Arc and won't be dropped while this struct exists.
/// The `(Bound, Bound)` range does the filtering, so no prefix check is needed.
struct RangeIter {
    _data: Arc<ColumnFamily>,
    iter: RangedIter<'static, Vec<u8>, Vec<u8>>,
    reverse: bool,
}

impl RangeIter {
    fn new(
        data: Arc<ColumnFamily>,
        bounds: (Bound<Vec<u8>>, Bound<Vec<u8>>),
        reverse: bool,
    ) -> Self {
        // SAFETY: `data` is heap-allocated via Arc and won't be dropped or moved
        // while this struct exists. The RangedIter borrows from the OrdMap inside
        // the Arc. We transmute the lifetime to 'static.
        let iter: RangedIter<'static, Vec<u8>, Vec<u8>> = unsafe {
            std::mem::transmute::<
                RangedIter<'_, Vec<u8>, Vec<u8>>,
                RangedIter<'static, Vec<u8>, Vec<u8>>,
            >(data.range(bounds))
        };
        Self {
            _data: data,
            iter,
            reverse,
        }
    }
}

impl Iterator for RangeIter {
    type Item = Result<(Vec<u8>, Vec<u8>), StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        let (k, v) = if self.reverse {
            self.iter.next_back()?
        } else {
            self.iter.next()?
        };
        Some(Ok((k.clone(), v.clone())))
    }
}

/// Column family handle for the memory backend.
///
/// This is a lightweight name token. All reads go through the transaction's
/// snapshot so that writes within the same transaction are visible.
#[derive(Clone)]
pub struct MemoryCf {
    pub(crate) name: String,
}

pub struct MemoryTransaction<'a> {
    /// Every column family as of `begin`, plus this transaction's own writes.
    state: RefCell<ColumnFamilies>,
    store: &'a MemoryStore,
    /// The write lock, held from before the snapshot until after the commit;
    /// `None` for a read-only transaction. Holding it throughout is what lets
    /// `commit` publish `state` whole, with nothing to merge or check.
    write_guard: Option<MutexGuard<'a, ()>>,
}

impl<'a> MemoryTransaction<'a> {
    pub(crate) fn new_read_only(store: &'a MemoryStore) -> Self {
        Self {
            state: RefCell::new(store.snapshot()),
            store,
            write_guard: None,
        }
    }

    pub(crate) fn new_writable(store: &'a MemoryStore, guard: MutexGuard<'a, ()>) -> Self {
        Self {
            state: RefCell::new(store.snapshot()),
            store,
            write_guard: Some(guard),
        }
    }

    fn check_writable(&self) -> Result<(), StoreError> {
        if self.write_guard.is_none() {
            return Err(StoreError::ReadOnly);
        }
        Ok(())
    }

    /// Run `read` on a column family, as this transaction sees it.
    fn with_cf<T>(
        &self,
        name: &str,
        read: impl FnOnce(&Arc<ColumnFamily>) -> T,
    ) -> Result<T, StoreError> {
        let state = self.state.borrow();
        state.get(name).map(read).ok_or_else(|| cf_not_found(name))
    }
}

impl<'a> Transaction for MemoryTransaction<'a> {
    type Cf = MemoryCf;

    fn cf(&self, name: &str) -> Result<Self::Cf, StoreError> {
        self.with_cf(name, |_| MemoryCf {
            name: name.to_string(),
        })
    }

    fn get(&self, cf: &Self::Cf, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        self.with_cf(&cf.name, |data| data.get(key).cloned())
    }

    fn multi_get(&self, cf: &Self::Cf, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, StoreError> {
        self.with_cf(&cf.name, |data| {
            keys.iter().map(|k| data.get(*k).cloned()).collect()
        })
    }

    fn scan_prefix<'b>(
        &'b self,
        cf: &Self::Cf,
        prefix: &[u8],
    ) -> Result<Box<dyn Iterator<Item = Result<(Vec<u8>, Vec<u8>), StoreError>> + 'b>, StoreError>
    {
        let data = self.with_cf(&cf.name, Arc::clone)?;
        Ok(Box::new(PrefixIter::forward(data, prefix.to_vec())))
    }

    fn has_prefix(&self, cf: &Self::Cf, prefix: &[u8]) -> Result<bool, StoreError> {
        // Borrow the map in place: the first key at or after `prefix` decides.
        // No `Arc` clone, no boxed iterator, no key or value copy.
        self.with_cf(&cf.name, |data| {
            data.range::<_, [u8]>((Bound::Included(prefix), Bound::Unbounded))
                .next()
                .is_some_and(|(key, _)| key.starts_with(prefix))
        })
    }

    fn scan_prefix_rev<'b>(
        &'b self,
        cf: &Self::Cf,
        prefix: &[u8],
    ) -> Result<Box<dyn Iterator<Item = Result<(Vec<u8>, Vec<u8>), StoreError>> + 'b>, StoreError>
    {
        let data = self.with_cf(&cf.name, Arc::clone)?;
        Ok(Box::new(PrefixIter::reverse(data, prefix.to_vec())))
    }

    fn scan_range<'b, R: RangeBounds<Vec<u8>>>(
        &'b self,
        cf: &Self::Cf,
        range: R,
        reverse: bool,
    ) -> Result<Box<dyn Iterator<Item = Result<(Vec<u8>, Vec<u8>), StoreError>> + 'b>, StoreError>
    {
        let data = self.with_cf(&cf.name, Arc::clone)?;
        let bounds = range_to_ord_bounds(&range);
        Ok(Box::new(RangeIter::new(data, bounds, reverse)))
    }

    fn put(&self, cf: &Self::Cf, key: &[u8], value: &[u8]) -> Result<(), StoreError> {
        self.check_writable()?;
        let mut state = self.state.borrow_mut();
        let data = cf_mut(&mut state, &cf.name)?;
        data.insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    fn put_batch(&self, cf: &Self::Cf, entries: &[(&[u8], &[u8])]) -> Result<(), StoreError> {
        self.check_writable()?;
        let mut state = self.state.borrow_mut();
        let data = cf_mut(&mut state, &cf.name)?;
        for (key, value) in entries {
            data.insert(key.to_vec(), value.to_vec());
        }
        Ok(())
    }

    fn delete(&self, cf: &Self::Cf, key: &[u8]) -> Result<(), StoreError> {
        self.check_writable()?;
        let mut state = self.state.borrow_mut();
        let data = cf_mut(&mut state, &cf.name)?;
        data.remove(key);
        Ok(())
    }

    fn delete_batch(&self, cf: &Self::Cf, keys: &[&[u8]]) -> Result<(), StoreError> {
        self.check_writable()?;
        let mut state = self.state.borrow_mut();
        let data = cf_mut(&mut state, &cf.name)?;
        for key in keys {
            data.remove(*key);
        }
        Ok(())
    }

    fn create_cf(&self, name: &str) -> Result<(), StoreError> {
        self.check_writable()?;
        // Idempotent: collections share column families, so an existing one keeps
        // its data.
        ensure_cf(&mut self.state.borrow_mut(), name);
        Ok(())
    }

    fn drop_cf(&self, name: &str) -> Result<(), StoreError> {
        self.check_writable()?;
        self.state.borrow_mut().remove(name);
        Ok(())
    }

    fn commit(self) -> Result<(), StoreError> {
        let guard = self.write_guard.ok_or(StoreError::ReadOnly)?;
        self.store.publish(self.state.into_inner(), &guard);
        Ok(())
    }

    fn rollback(self) -> Result<(), StoreError> {
        Ok(())
    }
}
