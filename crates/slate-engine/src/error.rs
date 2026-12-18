use std::fmt;

use slate_store::StoreError;

// ── EncodingError ─────────────────────────────────────────────

#[derive(Debug)]
pub enum EncodingError {
    Bson(bson::error::Error),
    MalformedRecord(String),
    MalformedIndexMeta(String),
    /// A document id whose encoded bytes are longer than the 16-bit length
    /// prefix used for ids in keys can hold
    /// ([`MAX_LENGTH_PREFIXED_LEN`](crate::encoding::bson_value::MAX_LENGTH_PREFIXED_LEN)).
    DocIdTooLong {
        len: usize,
    },
}

impl fmt::Display for EncodingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bson(e) => write!(f, "bson: {e}"),
            Self::MalformedRecord(msg) => write!(f, "malformed record: {msg}"),
            Self::MalformedIndexMeta(msg) => write!(f, "malformed index metadata: {msg}"),
            Self::DocIdTooLong { len } => write!(
                f,
                "document id is {len} bytes when encoded, over the limit of {} bytes",
                crate::encoding::bson_value::MAX_LENGTH_PREFIXED_LEN
            ),
        }
    }
}

impl std::error::Error for EncodingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Bson(e) => Some(e),
            _ => None,
        }
    }
}

impl From<bson::error::Error> for EncodingError {
    fn from(e: bson::error::Error) -> Self {
        Self::Bson(e)
    }
}

// ── EngineError ───────────────────────────────────────────────

#[derive(Debug)]
pub enum EngineError {
    Store(StoreError),
    InvalidKey(String),
    Encoding(EncodingError),
    CollectionNotFound(String),
    DuplicateKey(String),
    InvalidDocument(String),
    IndexExists(String),
    FunctionExists(String),
    /// A unique index already holds `value` for a different document.
    UniqueViolation {
        index: String,
        value: String,
        existing_id: String,
    },
    /// An index scan was given a bound the index cannot represent as a key —
    /// null, undefined, or a non-scalar value. Sparse indexes store only scalar
    /// values, so such a bound is meaningless; this is surfaced loudly rather
    /// than silently returning no rows (or, for a range, the wrong rows).
    UnscannableBound {
        field: String,
        value_type: &'static str,
    },
    /// A persisted on-disk format is newer than this binary understands. The
    /// store was written by a newer Slate; opening it could only mis-read, so
    /// the engine refuses cleanly. Upgrade Slate to a build that supports the
    /// format version on disk.
    UnsupportedFormatVersion {
        format: &'static str,
        found: u8,
        supported: u8,
    },
    /// A document's vector field has a dimensionality that disagrees with its
    /// vector index's declared `dims`. Matching Cosmos, a vector whose length
    /// differs from the policy is rejected rather than stored (the query math
    /// only compares equal-length vectors), surfacing the mismatch loudly.
    VectorDimsMismatch {
        field: String,
        expected: u32,
        found: u32,
    },
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(e) => write!(f, "store error: {e}"),
            Self::InvalidKey(msg) => write!(f, "invalid key: {msg}"),
            Self::Encoding(e) => write!(f, "encoding error: {e}"),
            Self::CollectionNotFound(name) => write!(f, "collection not found: {name}"),
            Self::DuplicateKey(id) => write!(f, "duplicate key: {id}"),
            Self::InvalidDocument(msg) => write!(f, "invalid document: {msg}"),
            Self::IndexExists(desc) => write!(f, "index already exists: {desc}"),
            Self::FunctionExists(desc) => write!(f, "function already exists: {desc}"),
            Self::UniqueViolation {
                index,
                value,
                existing_id,
            } => write!(
                f,
                "unique constraint violation on {index}: value {value} already exists for document {existing_id}"
            ),
            Self::UnscannableBound { field, value_type } => write!(
                f,
                "cannot scan index `{field}` for a {value_type} bound: the index stores only scalar values"
            ),
            Self::UnsupportedFormatVersion {
                format,
                found,
                supported,
            } => write!(
                f,
                "store's {format} format is version {found}, but this binary supports up to version {supported} — upgrade Slate to open this store"
            ),
            Self::VectorDimsMismatch {
                field,
                expected,
                found,
            } => write!(
                f,
                "vector field `{field}` has {found} dimension(s), but its index declares {expected}"
            ),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<StoreError> for EngineError {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}

impl From<EncodingError> for EngineError {
    fn from(e: EncodingError) -> Self {
        Self::Encoding(e)
    }
}
