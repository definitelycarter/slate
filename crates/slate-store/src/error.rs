use std::fmt;

#[derive(Debug)]
pub enum StoreError {
    TransactionConsumed,
    ReadOnly,
    /// A write transaction failed to commit because a concurrent transaction
    /// modified one of the same keys (an optimistic write-write conflict). The
    /// transaction staged no changes and may be retried from `begin`.
    ///
    /// Only the optimistic backend (RocksDB) raises this today; the
    /// serialize-writers backends (memory, redb) can't conflict by
    /// construction. The variant is the shared seam onto which any future busy
    /// condition those backends might surface should also map, so callers can
    /// detect "retryable conflict" the same way on every backend.
    Conflict,
    /// [`Transaction::set_durability`](crate::Transaction::set_durability)
    /// asked for a different level after the transaction had already read or
    /// written. A backend that fixes the level when the transaction begins
    /// (RocksDB) can only apply a new one by starting over, which would drop
    /// the staged writes and move the read snapshot, so it refuses instead;
    /// redb refuses too, so the backends agree. The transaction is unchanged
    /// and still usable at its original level.
    DurabilityAfterUse,
    Storage(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::TransactionConsumed => write!(f, "transaction already consumed"),
            StoreError::ReadOnly => write!(f, "cannot write in a read-only transaction"),
            StoreError::Conflict => write!(
                f,
                "write conflict: a concurrent transaction modified the same data"
            ),
            StoreError::DurabilityAfterUse => write!(
                f,
                "cannot change durability after the transaction has read or written; \
                 set it before the first read or write"
            ),
            StoreError::Storage(msg) => write!(f, "storage error: {msg}"),
        }
    }
}

impl std::error::Error for StoreError {}
