use std::fmt;

use slate_db::DbError;

#[derive(Debug, uniffi::Error)]
pub enum SlateError {
    NotFound {
        message: String,
    },
    DuplicateKey {
        message: String,
    },
    InvalidQuery {
        message: String,
    },
    Store {
        message: String,
    },
    Serialization {
        message: String,
    },
    /// A write transaction hit an optimistic write-write conflict at commit and
    /// can be retried. Kept distinct from `Store` so callers across the FFI
    /// boundary can detect "retryable conflict" too.
    Conflict {
        message: String,
    },
    /// A query exceeded its cooperative time deadline (Resource Limits RFC, A).
    /// Kept distinct so callers across the FFI boundary can tell "too slow" from
    /// "too big" (`LimitExceeded`) and from a generic `Store` error.
    Timeout {
        message: String,
    },
    /// A query buffered more than its materialization cap (Resource Limits RFC,
    /// B — the OOM guard). Distinct from `Timeout` and `Store` for the same
    /// reason.
    LimitExceeded {
        message: String,
    },
    /// An update operator met a stored value of the wrong type (`$inc` on a
    /// string, `$push` onto a non-array, a dotted path through a non-document).
    /// The failing document was left unchanged. The message names the
    /// operator, the path, and the type found.
    TypeMismatch {
        message: String,
    },
    /// An update operator's integer result overflowed a 64-bit integer (`$inc`
    /// on an Int64 near its limit). The failing document was left unchanged.
    /// The message names the operator and the path.
    NumericOverflow {
        message: String,
    },
    /// The store was written by a newer Slate: an on-disk format is at a version
    /// this binary doesn't support, so opening it was refused and nothing was
    /// changed. Upgrade to a Slate build that supports it. The message names the
    /// format and both versions.
    UnsupportedFormatVersion {
        message: String,
    },
}

impl fmt::Display for SlateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SlateError::NotFound { message } => write!(f, "not found: {message}"),
            SlateError::DuplicateKey { message } => write!(f, "duplicate key: {message}"),
            SlateError::InvalidQuery { message } => write!(f, "invalid query: {message}"),
            SlateError::Store { message } => write!(f, "store error: {message}"),
            SlateError::Serialization { message } => write!(f, "serialization error: {message}"),
            SlateError::Conflict { message } => write!(f, "transaction conflict: {message}"),
            SlateError::Timeout { message } => write!(f, "query timed out: {message}"),
            SlateError::LimitExceeded { message } => {
                write!(f, "resource limit exceeded: {message}")
            }
            SlateError::TypeMismatch { message } => write!(f, "{message}"),
            SlateError::NumericOverflow { message } => write!(f, "{message}"),
            SlateError::UnsupportedFormatVersion { message } => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for SlateError {}

impl From<DbError> for SlateError {
    fn from(e: DbError) -> Self {
        match e {
            DbError::NotFound(msg) => SlateError::NotFound { message: msg },
            DbError::CollectionNotFound(msg) => SlateError::NotFound { message: msg },
            DbError::DuplicateKey(msg) => SlateError::DuplicateKey { message: msg },
            DbError::InvalidQuery(msg) => SlateError::InvalidQuery { message: msg },
            DbError::InvalidKey(msg) => SlateError::InvalidQuery { message: msg },
            DbError::Store(e) => SlateError::Store {
                message: e.to_string(),
            },
            DbError::InvalidDocument(msg) => SlateError::Serialization { message: msg },
            DbError::Serialization(msg) => SlateError::Serialization { message: msg },
            DbError::IndexExists(msg) => SlateError::DuplicateKey { message: msg },
            DbError::FunctionExists(msg) => SlateError::DuplicateKey { message: msg },
            DbError::UniqueViolation {
                index,
                value,
                existing_id,
            } => SlateError::DuplicateKey {
                message: format!(
                    "unique constraint violation on {index}: value {value} already exists for document {existing_id}"
                ),
            },
            DbError::Conflict => SlateError::Conflict {
                message: "a concurrent write touched the same data; retry the transaction"
                    .to_string(),
            },
            DbError::Timeout => SlateError::Timeout {
                message: "the query exceeded its time deadline".to_string(),
            },
            DbError::LimitExceeded(msg) => SlateError::LimitExceeded { message: msg },
            err @ DbError::TypeMismatch { .. } => SlateError::TypeMismatch {
                message: err.to_string(),
            },
            err @ DbError::NumericOverflow { .. } => SlateError::NumericOverflow {
                message: err.to_string(),
            },
            err @ DbError::UnsupportedFormatVersion { .. } => {
                SlateError::UnsupportedFormatVersion {
                    message: err.to_string(),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn type_mismatch_keeps_its_own_variant_and_message() {
        let err = DbError::TypeMismatch {
            operator: "$inc".to_string(),
            path: "n".to_string(),
            field: "n".to_string(),
            found: "string".to_string(),
        };
        let want = err.to_string();
        match SlateError::from(err) {
            SlateError::TypeMismatch { message } => assert_eq!(message, want),
            other => panic!("expected TypeMismatch, got {other:?}"),
        }
    }

    #[test]
    fn numeric_overflow_keeps_its_own_variant_and_message() {
        let err = DbError::NumericOverflow {
            operator: "$inc".to_string(),
            path: "n".to_string(),
            found: "long".to_string(),
        };
        let want = err.to_string();
        match SlateError::from(err) {
            SlateError::NumericOverflow { message } => assert_eq!(message, want),
            other => panic!("expected NumericOverflow, got {other:?}"),
        }
    }

    #[test]
    fn unsupported_format_version_keeps_its_own_variant_and_message() {
        let err = DbError::UnsupportedFormatVersion {
            format: "catalog",
            found: 3,
            supported: 2,
        };
        let want = err.to_string();
        match SlateError::from(err) {
            SlateError::UnsupportedFormatVersion { message } => assert_eq!(message, want),
            other => panic!("expected UnsupportedFormatVersion, got {other:?}"),
        }
    }
}
