use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::ops::{Bound, RangeBounds};
use std::rc::{Rc, Weak};

use redb::{Database, ReadableTable, TableDefinition};

use crate::error::StoreError;
use crate::store::{Durability, Transaction, increment_prefix};

/// One `(key, value)` pair, as a scan yields it.
type Entry = (Vec<u8>, Vec<u8>);

/// The boxed iterator the `Transaction` scan methods return.
type ScanIter<'a> = Box<dyn Iterator<Item = Result<Entry, StoreError>> + 'a>;

/// Map a slate [`Durability`] level onto redb's native durability.
fn redb_durability(durability: Durability) -> redb::Durability {
    match durability {
        Durability::Strict => redb::Durability::Immediate,
        Durability::Buffered => redb::Durability::Eventual,
        Durability::Relaxed => redb::Durability::None,
    }
}

/// Borrow a `RangeBounds<Vec<u8>>` as the `&[u8]`-keyed bounds redb wants for a
/// `range` over a `&[u8]` table. The returned bounds borrow from `range`.
fn range_as_byte_bounds<R: RangeBounds<Vec<u8>>>(range: &R) -> (Bound<&[u8]>, Bound<&[u8]>) {
    (
        as_byte_bound(range.start_bound()),
        as_byte_bound(range.end_bound()),
    )
}

/// Borrow one `Vec<u8>` bound as a byte-slice bound.
fn as_byte_bound(bound: Bound<&Vec<u8>>) -> Bound<&[u8]> {
    bound.map(Vec::as_slice)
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
    /// The write-transaction scans opened through this transaction, so a write
    /// can detach any scan it would otherwise show up in (see
    /// [`WriteScanState`]). Dropped iterators leave dead entries, pruned
    /// whenever a scan is opened.
    scans: RefCell<Vec<Weak<RefCell<WriteScanState>>>>,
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
            scans: RefCell::new(Vec::new()),
        })
    }

    fn check_writable(&self) -> Result<(), StoreError> {
        if self.read_only {
            return Err(StoreError::ReadOnly);
        }
        Ok(())
    }

    /// A lazy scan over `cf` within `(start, end)` in a write transaction,
    /// registered so later writes through this transaction can detach it.
    fn write_scan<'a>(
        &'a self,
        txn: &'a redb::WriteTransaction,
        cf: &str,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
        reverse: bool,
    ) -> Result<ScanIter<'a>, StoreError> {
        let state = Rc::new(RefCell::new(WriteScanState::new(
            cf.to_string(),
            start,
            end,
            reverse,
        )));
        let mut scans = self
            .scans
            .try_borrow_mut()
            .map_err(|_| busy_error("scan registry"))?;
        // Forget scans whose iterators were dropped, so the registry stays as
        // small as the set of live scans.
        scans.retain(|weak| weak.strong_count() > 0);
        scans.push(Rc::downgrade(&state));
        Ok(Box::new(WriteScan { txn, state }))
    }

    /// Before a write to `cf`: every live scan of `cf` that the write would
    /// show up in (`affects` says which) reads the rest of its range now, so it
    /// still yields the range as it stood when the scan was opened.
    fn detach_scans(
        &self,
        txn: &redb::WriteTransaction,
        cf: &str,
        affects: impl Fn(&WriteScanState) -> bool,
    ) -> Result<(), StoreError> {
        let scans = self
            .scans
            .try_borrow()
            .map_err(|_| busy_error("scan registry"))?;
        for weak in scans.iter() {
            let Some(state) = weak.upgrade() else {
                continue;
            };
            let mut state = state.try_borrow_mut().map_err(|_| busy_error("scan"))?;
            if !state.exhausted && state.cf == cf && affects(&state) {
                state.fill(txn, None)?;
            }
        }
        Ok(())
    }
}

/// The first chunk a write-transaction scan reads; small, so a `LIMIT 1` reads
/// little. Each later chunk doubles, up to [`MAX_SCAN_CHUNK`].
const FIRST_SCAN_CHUNK: usize = 32;
/// The largest chunk a write-transaction scan reads at once, so the executor's
/// deadline and materialization cap see a long scan within a bounded number of
/// entries read.
const MAX_SCAN_CHUNK: usize = 1024;

fn busy_error(what: &str) -> StoreError {
    StoreError::Storage(format!("redb {what} is already borrowed"))
}

/// The progress of one scan in a write transaction.
///
/// A redb `Table` opened from a `WriteTransaction` borrows it, and redb refuses
/// to open the same table twice, so a scan can't hold the table open while the
/// caller reads or writes it between rows. Instead the scan reads its range in
/// chunks: each chunk opens the table, copies the next few entries after
/// `cursor` into `buffer`, and closes it again.
///
/// Reading in chunks would let a write made between chunks show up in later
/// ones, but a scan yields its range as it stood when opened (the eager copy
/// this replaces did, and so does the memory backend). So the transaction
/// calls [`fill`](Self::fill) with no limit before it writes a key this scan
/// has yet to read: the scan copies the rest of its range then, still
/// unchanged, and never goes back to the table. Writes the scan has already
/// passed (an update rewriting the row just yielded) or that fall outside its
/// range (another collection's keys, index entries under another prefix) leave
/// it lazy.
struct WriteScanState {
    cf: String,
    start: Bound<Vec<u8>>,
    end: Bound<Vec<u8>>,
    reverse: bool,
    /// Entries read from the table but not yet yielded, in yield order.
    buffer: VecDeque<Entry>,
    /// The last key read from the table; the next chunk resumes past it.
    cursor: Option<Vec<u8>>,
    /// Every entry in the range has been read from the table.
    exhausted: bool,
    /// How many entries the next chunk reads.
    chunk: usize,
}

impl WriteScanState {
    fn new(cf: String, start: Bound<Vec<u8>>, end: Bound<Vec<u8>>, reverse: bool) -> Self {
        Self {
            cf,
            start,
            end,
            reverse,
            buffer: VecDeque::new(),
            cursor: None,
            exhausted: false,
            chunk: FIRST_SCAN_CHUNK,
        }
    }

    /// The part of the range not yet read from the table: past `cursor` in
    /// scan order.
    fn unread_bounds(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        let start = as_byte_bound(self.start.as_ref());
        let end = as_byte_bound(self.end.as_ref());
        match (&self.cursor, self.reverse) {
            (None, _) => (start, end),
            (Some(cursor), false) => (Bound::Excluded(cursor.as_slice()), end),
            (Some(cursor), true) => (start, Bound::Excluded(cursor.as_slice())),
        }
    }

    /// Whether `key` lies in the part of the range this scan has yet to read.
    fn unread_contains(&self, key: &[u8]) -> bool {
        !self.exhausted && self.unread_bounds().contains(&key)
    }

    /// Copy up to `limit` more entries (all of them for `None`) from the table
    /// into the buffer, advancing the cursor.
    fn fill(
        &mut self,
        txn: &redb::WriteTransaction,
        limit: Option<usize>,
    ) -> Result<(), StoreError> {
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&self.cf);
        let table = txn
            .open_table(def)
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        let range = table
            .range::<&[u8]>(self.unread_bounds())
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        let limit = limit.unwrap_or(usize::MAX);
        let read = if self.reverse {
            copy_entries(range.rev(), limit, &mut self.buffer)?
        } else {
            copy_entries(range, limit, &mut self.buffer)?
        };
        if read < limit {
            self.exhausted = true;
        }
        if let Some((key, _)) = self.buffer.back() {
            // The cursor needs its own copy: the key itself is yielded later.
            self.cursor = Some(key.to_vec());
        }
        Ok(())
    }
}

/// Copy up to `limit` entries from `range` onto the back of `buffer`; returns
/// how many were copied.
fn copy_entries<'r>(
    range: impl Iterator<
        Item = Result<
            (
                redb::AccessGuard<'r, &'static [u8]>,
                redb::AccessGuard<'r, &'static [u8]>,
            ),
            redb::StorageError,
        >,
    >,
    limit: usize,
    buffer: &mut VecDeque<Entry>,
) -> Result<usize, StoreError> {
    // Collect the chunk before touching `buffer`: if redb fails part-way, the
    // scan's buffer and cursor stay as they were, so a caller that keeps
    // iterating after the error re-reads from the same place instead of
    // yielding the partial chunk and then reading it again.
    let chunk = range
        .take(limit)
        .map(|entry| {
            entry
                .map(|(k, v)| (k.value().to_vec(), v.value().to_vec()))
                .map_err(|e| StoreError::Storage(e.to_string()))
        })
        .collect::<Result<Vec<Entry>, StoreError>>()?;
    let read = chunk.len();
    buffer.extend(chunk);
    Ok(read)
}

/// A lazy scan in a write transaction; see [`WriteScanState`].
struct WriteScan<'a> {
    txn: &'a redb::WriteTransaction,
    state: Rc<RefCell<WriteScanState>>,
}

impl WriteScan<'_> {
    fn next_entry(&mut self) -> Result<Option<Entry>, StoreError> {
        let mut state = self
            .state
            .try_borrow_mut()
            .map_err(|_| busy_error("scan"))?;
        if state.buffer.is_empty() && !state.exhausted {
            let chunk = state.chunk;
            state.fill(self.txn, Some(chunk))?;
            state.chunk = (chunk * 2).min(MAX_SCAN_CHUNK);
        }
        Ok(state.buffer.pop_front())
    }
}

impl Iterator for WriteScan<'_> {
    type Item = Result<Entry, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_entry().transpose()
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
                let (start, end) = prefix_bounds(prefix);
                self.write_scan(txn, cf, start, end, false)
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
                let (start, end) = prefix_bounds(prefix);
                self.write_scan(txn, cf, start, end, true)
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
                // The scan outlives this call, so it owns copies of the bounds;
                // `RangeBounds` only lends them.
                let start = range.start_bound().cloned();
                let end = range.end_bound().cloned();
                self.write_scan(txn, cf, start, end, reverse)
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
                self.detach_scans(txn, cf, |scan| scan.unread_contains(key))?;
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
                self.detach_scans(txn, cf, |scan| {
                    entries.iter().any(|(key, _)| scan.unread_contains(key))
                })?;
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
                self.detach_scans(txn, cf, |scan| scan.unread_contains(key))?;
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
                self.detach_scans(txn, cf, |scan| {
                    keys.iter().any(|key| scan.unread_contains(key))
                })?;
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
                // Dropping the table changes every key a scan of it has yet to read.
                self.detach_scans(txn, &name, |_| true)?;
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

/// The key range a prefix scan covers: every key starting with `prefix`.
fn prefix_bounds(prefix: &[u8]) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    let end = match increment_prefix(prefix) {
        Some(upper) => Bound::Excluded(upper),
        // An all-0xFF prefix has no successor: every key from it on matches.
        None => Bound::Unbounded,
    };
    (Bound::Included(prefix.to_vec()), end)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CF: &str = "t";
    const N: usize = 10_000;

    fn key(i: usize) -> Vec<u8> {
        format!("k{i:05}").into_bytes()
    }

    fn seeded() -> (Database, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::create(dir.path().join("t.redb")).unwrap();
        let txn = RedbTransaction::new(&db, false, Durability::Relaxed).unwrap();
        txn.create_cf(CF).unwrap();
        let cf = txn.cf(CF).unwrap();
        for i in 0..N {
            txn.put(&cf, &key(i), b"v").unwrap();
        }
        txn.commit().unwrap();
        (db, dir)
    }

    /// The one live scan registered on `txn`.
    fn only_scan(txn: &RedbTransaction<'_>) -> Rc<RefCell<WriteScanState>> {
        let scans = txn.scans.borrow();
        let live: Vec<_> = scans.iter().filter_map(Weak::upgrade).collect();
        assert_eq!(live.len(), 1);
        live.into_iter().next().unwrap()
    }

    /// How many entries the scan has read from the table so far.
    fn entries_read(state: &WriteScanState, yielded: usize) -> usize {
        state.buffer.len() + yielded
    }

    #[test]
    fn first_row_reads_one_small_chunk() {
        let (db, _dir) = seeded();
        let txn = RedbTransaction::new(&db, false, Durability::Relaxed).unwrap();
        let cf = txn.cf(CF).unwrap();
        for name in ["prefix", "prefix rev", "range", "range rev"] {
            let mut scan = match name {
                "prefix" => txn.scan_prefix(&cf, b"k").unwrap(),
                "prefix rev" => txn.scan_prefix_rev(&cf, b"k").unwrap(),
                "range" => txn.scan_range(&cf, .., false).unwrap(),
                _ => txn.scan_range(&cf, .., true).unwrap(),
            };
            let first = scan.next().unwrap().unwrap();
            let state = only_scan(&txn);
            let state = state.borrow();
            assert_eq!(entries_read(&state, 1), FIRST_SCAN_CHUNK, "{name}");
            assert!(!state.exhausted, "{name}");
            let expected = if state.reverse { key(N - 1) } else { key(0) };
            assert_eq!(first.0, expected, "{name}");
        }
    }

    #[test]
    fn chunks_double_up_to_the_max() {
        let (db, _dir) = seeded();
        let txn = RedbTransaction::new(&db, false, Durability::Relaxed).unwrap();
        let cf = txn.cf(CF).unwrap();
        let mut scan = txn.scan_prefix(&cf, b"k").unwrap();
        let mut yielded = 0;
        let mut chunk = FIRST_SCAN_CHUNK;
        let mut total = 0;
        // Pull exactly one chunk's worth at a time; each refill reads the next
        // (doubled, capped) chunk and no more.
        while total + chunk <= N {
            total += chunk;
            for _ in 0..chunk {
                scan.next().unwrap().unwrap();
                yielded += 1;
            }
            let state = only_scan(&txn);
            assert_eq!(entries_read(&state.borrow(), yielded), total);
            chunk = (chunk * 2).min(MAX_SCAN_CHUNK);
        }
        assert_eq!(chunk, MAX_SCAN_CHUNK);
        assert_eq!(scan.count(), N - yielded);
    }

    #[test]
    fn write_behind_the_scan_keeps_it_lazy() {
        let (db, _dir) = seeded();
        let txn = RedbTransaction::new(&db, false, Durability::Relaxed).unwrap();
        let cf = txn.cf(CF).unwrap();
        let mut scan = txn.scan_prefix(&cf, b"k").unwrap();
        let (k, _) = scan.next().unwrap().unwrap();
        // The row just yielded, a buffered row, and a key outside the range.
        txn.put(&cf, &k, b"updated").unwrap();
        txn.put(&cf, &key(5), b"updated").unwrap();
        txn.put(&cf, b"other", b"x").unwrap();
        let state = only_scan(&txn);
        assert!(!state.borrow().exhausted);
        assert_eq!(entries_read(&state.borrow(), 1), FIRST_SCAN_CHUNK);
        // The buffered row was copied before the write.
        let rest: Vec<_> = scan.map(Result::unwrap).collect();
        assert_eq!(rest[4], (key(5), b"v".to_vec()));
    }

    #[test]
    fn write_ahead_of_the_scan_reads_the_rest_first() {
        let (db, _dir) = seeded();
        let txn = RedbTransaction::new(&db, false, Durability::Relaxed).unwrap();
        let cf = txn.cf(CF).unwrap();
        let mut scan = txn.scan_prefix(&cf, b"k").unwrap();
        scan.next().unwrap().unwrap();
        txn.put(&cf, &key(N / 2), b"changed").unwrap();
        let state = only_scan(&txn);
        assert!(state.borrow().exhausted);
        assert_eq!(entries_read(&state.borrow(), 1), N);
    }

    #[test]
    fn dropped_scans_leave_the_registry() {
        let (db, _dir) = seeded();
        let txn = RedbTransaction::new(&db, false, Durability::Relaxed).unwrap();
        let cf = txn.cf(CF).unwrap();
        for _ in 0..10 {
            txn.scan_prefix(&cf, b"k").unwrap().next();
        }
        let _live = txn.scan_prefix(&cf, b"k").unwrap();
        assert_eq!(txn.scans.borrow().len(), 1);
    }
}
