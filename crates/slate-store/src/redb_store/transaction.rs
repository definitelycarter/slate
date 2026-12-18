use std::cell::Cell;
use std::ops::{Bound, RangeBounds};

use redb::{Database, ReadableTable, TableDefinition};

use crate::error::StoreError;
use crate::store::{Durability, Transaction, increment_prefix};

/// Map a slate [`Durability`] level onto redb's native durability.
fn redb_durability(durability: Durability) -> redb::Durability {
    match durability {
        Durability::Strict => redb::Durability::Immediate,
        Durability::Buffered => redb::Durability::Eventual,
        Durability::Relaxed => redb::Durability::None,
    }
}

/// Eagerly-collected `(key, value)` entries returned by the write-path helpers.
type Entries = Vec<(Vec<u8>, Vec<u8>)>;

/// Borrow a `RangeBounds<Vec<u8>>` as the `&[u8]`-keyed bounds redb wants for a
/// `range` over a `&[u8]` table. The returned bounds borrow from `range`.
fn range_as_byte_bounds<R: RangeBounds<Vec<u8>>>(range: &R) -> (Bound<&[u8]>, Bound<&[u8]>) {
    let start = match range.start_bound() {
        Bound::Included(b) => Bound::Included(b.as_slice()),
        Bound::Excluded(b) => Bound::Excluded(b.as_slice()),
        Bound::Unbounded => Bound::Unbounded,
    };
    let end = match range.end_bound() {
        Bound::Included(b) => Bound::Included(b.as_slice()),
        Bound::Excluded(b) => Bound::Excluded(b.as_slice()),
        Bound::Unbounded => Bound::Unbounded,
    };
    (start, end)
}

// redb's `WriteTransaction` is much larger than the other variants, but a redb
// transaction is heap-lived and not created in hot loops, so the size gap is
// not worth an extra box + indirection on every access.
#[allow(clippy::large_enum_variant)]
enum Inner {
    Read(redb::ReadTransaction),
    Write(redb::WriteTransaction),
    Consumed,
}

pub struct RedbTransaction<'db> {
    inner: Inner,
    #[allow(dead_code)]
    db: &'db Database,
    read_only: bool,
    /// The level this transaction will commit with.
    durability: Durability,
    /// Set by the first read or write. After that `set_durability` refuses a
    /// different level, as RocksDB must, so the backends agree (#96).
    used: Cell<bool>,
}

impl<'db> RedbTransaction<'db> {
    pub fn new(
        db: &'db Database,
        read_only: bool,
        durability: Durability,
    ) -> Result<Self, StoreError> {
        let inner = if read_only {
            Inner::Read(
                db.begin_read()
                    .map_err(|e| StoreError::Storage(e.to_string()))?,
            )
        } else {
            let mut txn = db
                .begin_write()
                .map_err(|e| StoreError::Storage(e.to_string()))?;
            // redb resolves durability at commit, so the level can be set now and
            // re-set later via `set_durability` before the commit lands.
            txn.set_durability(redb_durability(durability));
            Inner::Write(txn)
        };
        Ok(Self {
            inner,
            db,
            read_only,
            durability,
            used: Cell::new(false),
        })
    }

    fn check_writable(&self) -> Result<(), StoreError> {
        if self.read_only {
            return Err(StoreError::ReadOnly);
        }
        Ok(())
    }

    /// Eagerly collect prefix entries for write transactions (where lazy iteration
    /// isn't possible due to table handle lifetime constraints).
    fn collect_prefix_write(
        txn: &redb::WriteTransaction,
        cf: &str,
        prefix: &[u8],
        reverse: bool,
    ) -> Result<Entries, StoreError> {
        let cf = cf.to_string();
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&cf);
        let upper = increment_prefix(prefix);

        let table = txn
            .open_table(def)
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        collect_from_readable(&table, prefix, upper.as_deref(), reverse)
    }

    /// Eagerly collect entries in `range` for write transactions (where lazy
    /// iteration isn't possible due to table handle lifetime constraints). A
    /// plain range — no prefix filter, so it's correct for ranges whose keys
    /// don't share a common prefix.
    fn collect_range_write<R: RangeBounds<Vec<u8>>>(
        txn: &redb::WriteTransaction,
        cf: &str,
        range: R,
        reverse: bool,
    ) -> Result<Entries, StoreError> {
        let cf = cf.to_string();
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&cf);

        let table = txn
            .open_table(def)
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        let range = table
            .range::<&[u8]>(range_as_byte_bounds(&range))
            .map_err(|e| StoreError::Storage(e.to_string()))?;

        let entries: Vec<(Vec<u8>, Vec<u8>)> = if reverse {
            range
                .rev()
                .map(|entry| {
                    let (k, v) = entry.map_err(|e| StoreError::Storage(e.to_string()))?;
                    Ok((k.value().to_vec(), v.value().to_vec()))
                })
                .collect::<Result<_, StoreError>>()?
        } else {
            range
                .map(|entry| {
                    let (k, v) = entry.map_err(|e| StoreError::Storage(e.to_string()))?;
                    Ok((k.value().to_vec(), v.value().to_vec()))
                })
                .collect::<Result<_, StoreError>>()?
        };

        Ok(entries)
    }
}

impl<'db> Transaction for RedbTransaction<'db> {
    type Cf = String;

    fn cf(&self, name: &str) -> Result<Self::Cf, StoreError> {
        // Validate the table exists by attempting to open it.
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(name);
        match &self.inner {
            Inner::Read(txn) => {
                txn.open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
            }
            Inner::Write(txn) => {
                txn.open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
            }
            Inner::Consumed => return Err(StoreError::TransactionConsumed),
        }
        Ok(name.to_string())
    }

    fn get(&self, cf: &Self::Cf, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        self.used.set(true);
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(cf);
        match &self.inner {
            Inner::Read(txn) => {
                let table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                let value = table
                    .get(key)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                Ok(value.map(|v| v.value().to_vec()))
            }
            Inner::Write(txn) => {
                let table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                let value = table
                    .get(key)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                Ok(value.map(|v| v.value().to_vec()))
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
        }
    }

    fn multi_get(&self, cf: &Self::Cf, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, StoreError> {
        self.used.set(true);
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(cf);
        match &self.inner {
            Inner::Read(txn) => {
                let table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                keys.iter()
                    .map(|key| {
                        let value = table
                            .get(*key)
                            .map_err(|e| StoreError::Storage(e.to_string()))?;
                        Ok(value.map(|v| v.value().to_vec()))
                    })
                    .collect()
            }
            Inner::Write(txn) => {
                let table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                keys.iter()
                    .map(|key| {
                        let value = table
                            .get(*key)
                            .map_err(|e| StoreError::Storage(e.to_string()))?;
                        Ok(value.map(|v| v.value().to_vec()))
                    })
                    .collect()
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
        }
    }

    fn scan_prefix<'a>(
        &'a self,
        cf: &Self::Cf,
        prefix: &[u8],
    ) -> Result<Box<dyn Iterator<Item = Result<(Vec<u8>, Vec<u8>), StoreError>> + 'a>, StoreError>
    {
        self.used.set(true);
        match &self.inner {
            Inner::Read(txn) => {
                // ReadOnlyTable::range() returns Range<'static> — owned, ref-counted.
                let cf_str = cf.to_string();
                let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&cf_str);
                let table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                let range = table
                    .range::<&[u8]>(prefix..)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                let prefix_owned = prefix.to_vec();
                Ok(Box::new(
                    range
                        .take_while(move |entry| match entry {
                            Ok((k, _)) => k.value().starts_with(&prefix_owned),
                            Err(_) => true,
                        })
                        .map(|entry| {
                            let (k, v) = entry.map_err(|e| StoreError::Storage(e.to_string()))?;
                            Ok((k.value().to_vec(), v.value().to_vec()))
                        }),
                ))
            }
            Inner::Write(txn) => {
                let entries = Self::collect_prefix_write(txn, cf, prefix, false)?;
                Ok(Box::new(entries.into_iter().map(Ok)))
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
        }
    }

    fn has_prefix(&self, cf: &Self::Cf, prefix: &[u8]) -> Result<bool, StoreError> {
        self.used.set(true);
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(cf);
        match &self.inner {
            Inner::Read(txn) => {
                let table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                readable_has_prefix(&table, prefix)
            }
            Inner::Write(txn) => {
                let table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                readable_has_prefix(&table, prefix)
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
        }
    }

    fn scan_prefix_rev<'a>(
        &'a self,
        cf: &Self::Cf,
        prefix: &[u8],
    ) -> Result<Box<dyn Iterator<Item = Result<(Vec<u8>, Vec<u8>), StoreError>> + 'a>, StoreError>
    {
        self.used.set(true);
        match &self.inner {
            Inner::Read(txn) => {
                let cf_str = cf.to_string();
                let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&cf_str);
                let table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                let upper = increment_prefix(prefix);
                let range = if let Some(ref upper) = upper {
                    table.range::<&[u8]>(prefix..upper.as_slice())
                } else {
                    table.range::<&[u8]>(prefix..)
                }
                .map_err(|e| StoreError::Storage(e.to_string()))?;
                Ok(Box::new(range.rev().map(|entry| {
                    let (k, v) = entry.map_err(|e| StoreError::Storage(e.to_string()))?;
                    Ok((k.value().to_vec(), v.value().to_vec()))
                })))
            }
            Inner::Write(txn) => {
                let entries = Self::collect_prefix_write(txn, cf, prefix, true)?;
                Ok(Box::new(entries.into_iter().map(Ok)))
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
        }
    }

    fn scan_range<'a, R: RangeBounds<Vec<u8>>>(
        &'a self,
        cf: &Self::Cf,
        range: R,
        reverse: bool,
    ) -> Result<Box<dyn Iterator<Item = Result<(Vec<u8>, Vec<u8>), StoreError>> + 'a>, StoreError>
    {
        self.used.set(true);
        match &self.inner {
            Inner::Read(txn) => {
                let cf_str = cf.to_string();
                let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&cf_str);
                let table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                // The table is keyed `&[u8]`, so borrow the `Vec<u8>` bounds as
                // byte-slice bounds for the range query.
                let range = table
                    .range::<&[u8]>(range_as_byte_bounds(&range))
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                // `.rev()` changes the iterator type, so each arm is boxed separately.
                if reverse {
                    Ok(Box::new(range.rev().map(|entry| {
                        let (k, v) = entry.map_err(|e| StoreError::Storage(e.to_string()))?;
                        Ok((k.value().to_vec(), v.value().to_vec()))
                    })))
                } else {
                    Ok(Box::new(range.map(|entry| {
                        let (k, v) = entry.map_err(|e| StoreError::Storage(e.to_string()))?;
                        Ok((k.value().to_vec(), v.value().to_vec()))
                    })))
                }
            }
            Inner::Write(txn) => {
                let entries = Self::collect_range_write(txn, cf, range, reverse)?;
                Ok(Box::new(entries.into_iter().map(Ok)))
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
        }
    }

    fn put(&self, cf: &Self::Cf, key: &[u8], value: &[u8]) -> Result<(), StoreError> {
        self.used.set(true);
        self.check_writable()?;
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(cf);
        match &self.inner {
            Inner::Write(txn) => {
                let mut table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                table
                    .insert(key, value)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                Ok(())
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
            // `read_only` and `Inner::Read` are set together in `new`, so
            // `check_writable` already rejects this; answer the same way.
            Inner::Read(_) => Err(StoreError::ReadOnly),
        }
    }

    fn put_batch(&self, cf: &Self::Cf, entries: &[(&[u8], &[u8])]) -> Result<(), StoreError> {
        self.used.set(true);
        self.check_writable()?;
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(cf);
        match &self.inner {
            Inner::Write(txn) => {
                let mut table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                for (key, value) in entries {
                    table
                        .insert(*key, *value)
                        .map_err(|e| StoreError::Storage(e.to_string()))?;
                }
                Ok(())
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
            // `read_only` and `Inner::Read` are set together in `new`, so
            // `check_writable` already rejects this; answer the same way.
            Inner::Read(_) => Err(StoreError::ReadOnly),
        }
    }

    fn delete(&self, cf: &Self::Cf, key: &[u8]) -> Result<(), StoreError> {
        self.used.set(true);
        self.check_writable()?;
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(cf);
        match &self.inner {
            Inner::Write(txn) => {
                let mut table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                table
                    .remove(key)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                Ok(())
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
            // `read_only` and `Inner::Read` are set together in `new`, so
            // `check_writable` already rejects this; answer the same way.
            Inner::Read(_) => Err(StoreError::ReadOnly),
        }
    }

    fn delete_batch(&self, cf: &Self::Cf, keys: &[&[u8]]) -> Result<(), StoreError> {
        self.used.set(true);
        self.check_writable()?;
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(cf);
        match &self.inner {
            Inner::Write(txn) => {
                let mut table = txn
                    .open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                for key in keys {
                    table
                        .remove(*key)
                        .map_err(|e| StoreError::Storage(e.to_string()))?;
                }
                Ok(())
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
            // `read_only` and `Inner::Read` are set together in `new`, so
            // `check_writable` already rejects this; answer the same way.
            Inner::Read(_) => Err(StoreError::ReadOnly),
        }
    }

    fn create_cf(&self, name: &str) -> Result<(), StoreError> {
        self.check_writable()?;
        let name = name.to_string();
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&name);
        match &self.inner {
            Inner::Write(txn) => {
                txn.open_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                Ok(())
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
            // `read_only` and `Inner::Read` are set together in `new`, so
            // `check_writable` already rejects this; answer the same way.
            Inner::Read(_) => Err(StoreError::ReadOnly),
        }
    }

    fn drop_cf(&self, name: &str) -> Result<(), StoreError> {
        self.check_writable()?;
        let name = name.to_string();
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&name);
        match &self.inner {
            Inner::Write(txn) => {
                txn.delete_table(def)
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                Ok(())
            }
            Inner::Consumed => Err(StoreError::TransactionConsumed),
            // `read_only` and `Inner::Read` are set together in `new`, so
            // `check_writable` already rejects this; answer the same way.
            Inner::Read(_) => Err(StoreError::ReadOnly),
        }
    }

    fn set_durability(&mut self, durability: Durability) -> Result<(), StoreError> {
        // redb applies the durability at commit, so it could re-set the level
        // on the live write transaction at any time. It refuses a change after
        // the first read or write anyway, so code written against redb behaves
        // the same on RocksDB, which can't (#96). Read transactions make no
        // durability promise (no-op). redb's own `set_durability` asserts only
        // when persistent savepoints were created or deleted, which this store
        // never does.
        match &mut self.inner {
            Inner::Write(txn) => {
                if durability == self.durability {
                    return Ok(());
                }
                if self.used.get() {
                    return Err(StoreError::DurabilityAfterUse);
                }
                txn.set_durability(redb_durability(durability));
                self.durability = durability;
                Ok(())
            }
            Inner::Read(_) => Ok(()),
            Inner::Consumed => Err(StoreError::TransactionConsumed),
        }
    }

    fn commit(mut self) -> Result<(), StoreError> {
        let inner = std::mem::replace(&mut self.inner, Inner::Consumed);
        match inner {
            Inner::Write(txn) => txn.commit().map_err(|e| StoreError::Storage(e.to_string())),
            Inner::Read(_) => Ok(()),
            Inner::Consumed => Err(StoreError::TransactionConsumed),
        }
    }

    fn rollback(mut self) -> Result<(), StoreError> {
        let inner = std::mem::replace(&mut self.inner, Inner::Consumed);
        match inner {
            Inner::Write(txn) => {
                txn.abort()
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
                Ok(())
            }
            Inner::Read(_) => Ok(()),
            Inner::Consumed => Err(StoreError::TransactionConsumed),
        }
    }
}

/// Whether `table` holds a key starting with `prefix`: one range seek, then a
/// look at the first key. The value is never read and nothing is copied.
fn readable_has_prefix<T: ReadableTable<&'static [u8], &'static [u8]>>(
    table: &T,
    prefix: &[u8],
) -> Result<bool, StoreError> {
    let mut range = table
        .range::<&[u8]>(prefix..)
        .map_err(|e| StoreError::Storage(e.to_string()))?;
    match range.next() {
        Some(entry) => {
            let (key, _) = entry.map_err(|e| StoreError::Storage(e.to_string()))?;
            Ok(key.value().starts_with(prefix))
        }
        None => Ok(false),
    }
}

fn collect_from_readable<T: ReadableTable<&'static [u8], &'static [u8]>>(
    table: &T,
    prefix: &[u8],
    upper: Option<&[u8]>,
    reverse: bool,
) -> Result<Entries, StoreError> {
    let range = if let Some(upper) = upper {
        table.range::<&[u8]>(prefix..upper)
    } else {
        table.range::<&[u8]>(prefix..)
    }
    .map_err(|e| StoreError::Storage(e.to_string()))?;

    let entries: Vec<(Vec<u8>, Vec<u8>)> = if reverse {
        range
            .rev()
            .map(|entry| {
                entry
                    .map(|(k, v)| (k.value().to_vec(), v.value().to_vec()))
                    .map_err(|e| StoreError::Storage(e.to_string()))
            })
            .collect::<Result<_, _>>()?
    } else {
        range
            .map(|entry| {
                entry
                    .map(|(k, v)| (k.value().to_vec(), v.value().to_vec()))
                    .map_err(|e| StoreError::Storage(e.to_string()))
            })
            .collect::<Result<_, _>>()?
    };

    Ok(entries)
}
