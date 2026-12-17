use std::fmt::Display;
use std::fs::{File, OpenOptions};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use redb::{Database, MultimapTableHandle, ReadableTable, TableDefinition, TableHandle};

use crate::error::StoreError;
use crate::store::{BackupStore, Durability, Store};

use super::transaction::RedbTransaction;

pub struct RedbStore {
    db: Database,
    path: PathBuf,
    default_durability: Durability,
}

impl RedbStore {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Self::open_with_durability(path, Durability::default())
    }

    /// Open a store with an explicit default durability applied to every write
    /// transaction (overridable per-transaction via
    /// [`Store::begin_with_durability`]).
    pub fn open_with_durability(
        path: &Path,
        default_durability: Durability,
    ) -> Result<Self, StoreError> {
        let db = Database::create(path).map_err(|e| StoreError::Storage(e.to_string()))?;
        Ok(Self {
            db,
            path: path.to_path_buf(),
            default_durability,
        })
    }
}

impl Store for RedbStore {
    type Txn<'a> = RedbTransaction<'a>;

    fn begin(&self, read_only: bool) -> Result<Self::Txn<'_>, StoreError> {
        RedbTransaction::new(&self.db, read_only, self.default_durability)
    }

    fn default_durability(&self) -> Durability {
        self.default_durability
    }

    fn create_cf(&self, name: &str) -> Result<(), StoreError> {
        let name = name.to_string();
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&name);
        let txn = self
            .db
            .begin_write()
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        txn.open_table(def)
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        txn.commit()
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        Ok(())
    }

    fn drop_cf(&self, name: &str) -> Result<(), StoreError> {
        let name = name.to_string();
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&name);
        let txn = self
            .db
            .begin_write()
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        txn.delete_table(def)
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        txn.commit()
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        Ok(())
    }

    fn delete_range(&self, cf: &str, range: impl RangeBounds<Vec<u8>>) -> Result<(), StoreError> {
        let cf = cf.to_string();
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(&cf);
        let txn = self
            .db
            .begin_write()
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        {
            let mut table = txn
                .open_table(def)
                .map_err(|e| StoreError::Storage(e.to_string()))?;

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

            // Collect keys first to avoid borrow conflict with remove()
            let keys: Vec<Vec<u8>> = table
                .range::<&[u8]>((
                    start.as_ref().map(|v| v.as_slice()),
                    end.as_ref().map(|v| v.as_slice()),
                ))
                .map_err(|e| StoreError::Storage(e.to_string()))?
                .map(|entry| {
                    entry
                        .map(|(k, _)| k.value().to_vec())
                        .map_err(|e| StoreError::Storage(e.to_string()))
                })
                .collect::<Result<_, _>>()?;

            for key in &keys {
                table
                    .remove(key.as_slice())
                    .map_err(|e| StoreError::Storage(e.to_string()))?;
            }
        }
        txn.commit()
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        Ok(())
    }
}

impl BackupStore for RedbStore {
    /// Copy the store, as of one read snapshot, into a new redb file at `dest`.
    ///
    /// Safe while other threads commit: redb's MVCC holds the snapshot steady
    /// without blocking writers. Copying the live file's bytes instead would tear,
    /// because a commit rewrites pages and the header underneath the copy.
    ///
    /// The copy is built in a `.partial` file next to `dest` and renamed over it
    /// only once complete and synced. A failed backup therefore leaves `dest` as
    /// it was: absent, or still holding the previous backup.
    fn backup(&self, dest: &Path) -> Result<(), StoreError> {
        let source = std::fs::canonicalize(&self.path).map_err(backup_error)?;
        // Renaming over the live file would detach this store from its path.
        if std::fs::canonicalize(dest).is_ok_and(|dest| dest == source) {
            return Err(backup_error("destination is the live database file"));
        }
        // A new file gets default permissions; a backup must be no more readable
        // than the database it copies.
        let permissions = std::fs::metadata(&source)
            .map_err(backup_error)?
            .permissions();

        let partial = PartialFile::for_dest(dest)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&partial.path)
            .map_err(backup_error)?;
        file.set_permissions(permissions).map_err(backup_error)?;
        let synced = file.try_clone().map_err(backup_error)?;

        copy_snapshot(&self.db, file)?;
        synced.sync_all().map_err(backup_error)?;
        drop(synced);
        partial.persist(dest)
    }
}

/// Page cache for the backup's destination database. redb's 1 GiB default suits
/// a long-lived store; a write-once copy doesn't need it, and the host app may be
/// short on memory.
const BACKUP_CACHE_BYTES: usize = 32 * 1024 * 1024;

/// Copy every table visible to one read transaction on `source` into a fresh
/// database in `file`, as a single commit, and close it.
fn copy_snapshot(source: &Database, file: File) -> Result<(), StoreError> {
    let snapshot = source.begin_read().map_err(backup_error)?;
    // Slate only creates plain byte tables. Refuse anything else rather than
    // return a backup that silently lacks it.
    if let Some(table) = snapshot
        .list_multimap_tables()
        .map_err(backup_error)?
        .next()
    {
        return Err(backup_error(format!(
            "unsupported multimap table '{}'",
            table.name()
        )));
    }

    let dest = Database::builder()
        .set_cache_size(BACKUP_CACHE_BYTES)
        .create_file(file)
        .map_err(backup_error)?;
    let txn = dest.begin_write().map_err(backup_error)?;
    for handle in snapshot.list_tables().map_err(backup_error)? {
        let def: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new(handle.name());
        let from = snapshot.open_table(def).map_err(backup_error)?;
        let mut to = txn.open_table(def).map_err(backup_error)?;
        for entry in from.iter().map_err(backup_error)? {
            let (key, value) = entry.map_err(backup_error)?;
            to.insert(key.value(), value.value())
                .map_err(backup_error)?;
        }
    }
    txn.commit().map_err(backup_error)
}

fn backup_error(e: impl Display) -> StoreError {
    StoreError::Storage(format!("backup failed: {e}"))
}

/// Distinguishes concurrent backups to one destination within this process.
static NEXT_PARTIAL: AtomicU64 = AtomicU64::new(0);

/// The path an unfinished backup is written to, deleted on drop unless
/// [`persist`](Self::persist) moves it into place.
struct PartialFile {
    path: PathBuf,
}

impl PartialFile {
    /// A unique sibling of `dest`: the same directory, so the final rename stays
    /// within one filesystem and is atomic.
    fn for_dest(dest: &Path) -> Result<Self, StoreError> {
        let mut name = dest
            .file_name()
            .ok_or_else(|| backup_error("destination has no file name"))?
            .to_os_string();
        name.push(format!(
            ".{}-{}.partial",
            std::process::id(),
            NEXT_PARTIAL.fetch_add(1, Ordering::Relaxed)
        ));
        Ok(Self {
            path: dest.with_file_name(name),
        })
    }

    fn persist(self, dest: &Path) -> Result<(), StoreError> {
        std::fs::rename(&self.path, dest).map_err(backup_error)?;
        // The rename itself is only durable once the directory is synced.
        // Directories can't be opened as files on Windows.
        #[cfg(unix)]
        {
            let dir = match dest.parent() {
                Some(dir) if !dir.as_os_str().is_empty() => dir,
                _ => Path::new("."),
            };
            File::open(dir)
                .and_then(|dir| dir.sync_all())
                .map_err(backup_error)?;
        }
        Ok(())
    }
}

impl Drop for PartialFile {
    fn drop(&mut self) {
        // Best effort, as drop can't report. After a successful rename there is
        // nothing left to remove; otherwise the `.partial` name still marks the
        // file as unfinished.
        let _ = std::fs::remove_file(&self.path);
    }
}
