use std::fmt;

use slate_store::StoreError;

#[derive(Debug)]
pub enum DbError {
    Store(StoreError),
    NotFound(String),
    CollectionNotFound(String),
    DuplicateKey(String),
    InvalidQuery(String),
    InvalidKey(String),
    InvalidDocument(String),
    Serialization(String),
    IndexExists(String),
    FunctionExists(String),
    UniqueViolation {
        index: String,
        value: String,
        existing_id: String,
    },
    /// A write transaction could not commit because a concurrent transaction
    /// modified the same data (an optimistic write-write conflict). The
    /// transaction made no changes and the operation can be retried from the
    /// top — [`Database::transact`](crate::Database::transact) does this
    /// automatically. Part of the concurrency contract on every backend (see
    /// `book/src/architecture-database.md`), even those that serialize writers
    /// and so cannot raise it today.
    Conflict,
    /// The query's cooperative deadline elapsed before it finished (Resource
    /// Limits RFC, A — a per-query `Duration` checked between rows). Not
    /// retryable; raise the deadline or narrow the query. Distinct from
    /// [`LimitExceeded`](Self::LimitExceeded) so a caller can tell "too slow"
    /// from "too big".
    Timeout,
    /// A query buffered more than its materialization cap (Resource Limits RFC,
    /// B — the OOM guard on `Sort`/`IndexMerge`/`Distinct`/`GroupBy`). The
    /// message names the node and the cap. Not retryable; raise the cap or add a
    /// `LIMIT`/index so the query streams instead of materializing.
    LimitExceeded(String),
    /// An update operator met a stored value of the wrong type: `$inc` on a
    /// non-number, `$push`/`$lpush`/`$pop` on a non-array, or a dotted path
    /// through something other than a document (a scalar, null, or — until
    /// array-element paths are supported — an array). MongoDB raises
    /// `TypeMismatch`, `BadValue` or `PathNotViable` for these; Slate has one
    /// variant. The failing document is left unchanged; in an `update_many`,
    /// documents updated before it keep their changes in the open transaction.
    TypeMismatch {
        /// The update operator, by its Mongo name (`"$inc"`).
        operator: String,
        /// The update's target path, dotted (`"a.b"`).
        path: String,
        /// The field holding the value of the wrong type: `path` itself, or a
        /// prefix of it when the path runs through a non-document.
        field: String,
        /// The BSON type found at `field`, by its Mongo `$type` name
        /// (`"string"`, `"null"`, `"array"`, …).
        found: String,
    },
    /// An update operator's integer result doesn't fit a 64-bit integer: `$inc`
    /// on an Int64 near its limit (an Int32 sum that overflows becomes an Int64
    /// instead). MongoDB fails the update here too, rather than wrapping. The
    /// failing document is left unchanged; in an `update_many`, documents
    /// updated before it keep their changes in the open transaction, as for
    /// [`TypeMismatch`](Self::TypeMismatch).
    NumericOverflow {
        /// The update operator, by its Mongo name (`"$inc"`).
        operator: String,
        /// The update's target path, dotted (`"a.b"`).
        path: String,
        /// The BSON type of the stored value, by its Mongo `$type` name
        /// (`"long"` or `"int"`).
        found: String,
    },
    /// The store was written by a newer Slate: a persisted on-disk format is at
    /// a version this binary doesn't understand, so
    /// [`DatabaseBuilder::open`](crate::DatabaseBuilder::open) refuses it rather
    /// than risk mis-reading it. Not retryable; open the store with a Slate
    /// build that supports `found`. Nothing on disk was changed.
    UnsupportedFormatVersion {
        /// The format that is too new, by its registry name (`"catalog"`,
        /// `"index_encoding"`).
        format: &'static str,
        /// The version recorded on disk.
        found: u8,
        /// The newest version of `format` this binary supports.
        supported: u8,
    },
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::Store(e) => write!(f, "store error: {e}"),
            DbError::NotFound(id) => write!(f, "not found: {id}"),
            DbError::CollectionNotFound(name) => write!(f, "collection not found: {name}"),
            DbError::DuplicateKey(id) => write!(f, "duplicate key: {id}"),
            DbError::InvalidQuery(msg) => write!(f, "invalid query: {msg}"),
            DbError::InvalidKey(msg) => write!(f, "invalid key: {msg}"),
            DbError::InvalidDocument(msg) => write!(f, "invalid document: {msg}"),
            DbError::Serialization(msg) => write!(f, "serialization error: {msg}"),
            DbError::IndexExists(desc) => write!(f, "index already exists: {desc}"),
            DbError::FunctionExists(desc) => write!(f, "function already exists: {desc}"),
            DbError::UniqueViolation {
                index,
                value,
                existing_id,
            } => write!(
                f,
                "unique constraint violation on {index}: value {value} already exists for document {existing_id}"
            ),
            DbError::Conflict => write!(
                f,
                "transaction conflict: a concurrent write touched the same data; retry the transaction"
            ),
            DbError::Timeout => write!(f, "query timed out: exceeded its time deadline"),
            DbError::LimitExceeded(msg) => write!(f, "resource limit exceeded: {msg}"),
            DbError::TypeMismatch {
                operator,
                path,
                field,
                found,
            } => {
                if field == path {
                    let expected = if operator == "$inc" {
                        "a number"
                    } else {
                        "an array"
                    };
                    write!(
                        f,
                        "type mismatch: {operator} on '{path}' expects {expected}, found {found}"
                    )
                } else {
                    write!(
                        f,
                        "type mismatch: {operator} on '{path}' cannot go through '{field}', which holds {found}"
                    )?;
                    if found == "array" {
                        write!(f, " (paths into arrays are not supported yet)")?;
                    }
                    Ok(())
                }
            }
            DbError::NumericOverflow {
                operator,
                path,
                found,
            } => write!(
                f,
                "numeric overflow: {operator} on '{path}' would overflow a 64-bit integer (stored {found}); the document was not changed"
            ),
            DbError::UnsupportedFormatVersion {
                format,
                found,
                supported,
            } => write!(
                f,
                "unsupported format version: the store's {format} format is version {found}, but this binary supports up to version {supported}; upgrade Slate to open this store"
            ),
        }
    }
}

impl std::error::Error for DbError {}

impl DbError {
    /// Whether this is a retryable optimistic write-write conflict
    /// ([`DbError::Conflict`]). The retry predicate
    /// [`Database::transact`](crate::Database::transact) loops on.
    pub fn is_conflict(&self) -> bool {
        matches!(self, DbError::Conflict)
    }
}

impl From<StoreError> for DbError {
    fn from(e: StoreError) -> Self {
        match e {
            // A commit-time conflict is its own first-class, retryable shape —
            // not a generic store/I-O error a caller can't act on.
            StoreError::Conflict => DbError::Conflict,
            other => DbError::Store(other),
        }
    }
}

impl From<bson::error::Error> for DbError {
    fn from(e: bson::error::Error) -> Self {
        DbError::Serialization(e.to_string())
    }
}

impl From<slate_rawbson::DecodeError> for DbError {
    fn from(e: slate_rawbson::DecodeError) -> Self {
        match e {
            slate_rawbson::DecodeError::TooDeep(e) => crate::serialize::stored_too_deep(e),
            slate_rawbson::DecodeError::Malformed(e) => e.into(),
        }
    }
}

impl From<slate_query::TranslateError> for DbError {
    fn from(e: slate_query::TranslateError) -> Self {
        DbError::InvalidQuery(e.to_string())
    }
}

impl From<slate_sql::SqlError> for DbError {
    fn from(e: slate_sql::SqlError) -> Self {
        DbError::InvalidQuery(e.to_string())
    }
}

impl From<slate_planner::PlanError> for DbError {
    fn from(e: slate_planner::PlanError) -> Self {
        DbError::InvalidQuery(e.message)
    }
}

impl From<slate_engine::EngineError> for DbError {
    fn from(e: slate_engine::EngineError) -> Self {
        match e {
            // Route through `From<StoreError>` so a commit-time `Conflict`
            // surfaces as `DbError::Conflict` rather than an opaque `Store`.
            slate_engine::EngineError::Store(se) => se.into(),
            slate_engine::EngineError::CollectionNotFound(name) => {
                DbError::CollectionNotFound(name)
            }
            slate_engine::EngineError::DuplicateKey(id) => DbError::DuplicateKey(id),
            slate_engine::EngineError::InvalidDocument(msg) => DbError::InvalidDocument(msg),
            // An `_id` too long to encode in a key is a property of the
            // document being written, not of a query.
            slate_engine::EngineError::Encoding(
                err @ slate_engine::EncodingError::DocIdTooLong { .. },
            ) => DbError::InvalidDocument(err.to_string()),
            // A vector whose dimensionality disagrees with its index is a data
            // error (a malformed document), not a malformed query.
            err @ slate_engine::EngineError::VectorDimsMismatch { .. } => {
                DbError::InvalidDocument(err.to_string())
            }
            slate_engine::EngineError::IndexExists(desc) => DbError::IndexExists(desc),
            slate_engine::EngineError::FunctionExists(desc) => DbError::FunctionExists(desc),
            slate_engine::EngineError::UniqueViolation {
                index,
                value,
                existing_id,
            } => DbError::UniqueViolation {
                index,
                value,
                existing_id,
            },
            // A store written by a newer Slate is refused on open; callers
            // need to tell "upgrade the binary" apart from a bad query.
            slate_engine::EngineError::UnsupportedFormatVersion {
                format,
                found,
                supported,
            } => DbError::UnsupportedFormatVersion {
                format,
                found,
                supported,
            },
            other => DbError::InvalidQuery(other.to_string()),
        }
    }
}

impl From<slate_executor::ExecError> for DbError {
    fn from(e: slate_executor::ExecError) -> Self {
        use slate_executor::ExecError as E;
        match e {
            E::Eval(ev) => DbError::InvalidQuery(ev.to_string()),
            E::TypeMismatch(tm) => DbError::TypeMismatch {
                operator: tm.operator.name().to_string(),
                path: tm.path,
                field: tm.field,
                found: tm.found.to_string(),
            },
            E::NumericOverflow(o) => DbError::NumericOverflow {
                operator: o.operator.name().to_string(),
                path: o.path,
                found: o.found.to_string(),
            },
            E::Engine(en) => en.into(),
            // `ExecError::Mutation` wraps a `slate_rawbson::RawMergeError` from the
            // upsert-merge path; surface its message without naming the type.
            E::Mutation(m) => DbError::Serialization(m.to_string()),
            // A rejected validation or a failed trigger is a write-path abort —
            // surface it as a document error (the write was refused).
            E::Validation(msg) => DbError::InvalidDocument(msg),
            E::Trigger(msg) => DbError::InvalidDocument(msg),
            // A malformed plan node is a query-construction fault.
            E::InvalidPlan(msg) => DbError::InvalidQuery(msg),
            // The resource-limit aborts pass through as their own first-class
            // shapes (not buried in InvalidQuery) so callers can act on them.
            E::Timeout => DbError::Timeout,
            E::LimitExceeded(msg) => DbError::LimitExceeded(msg),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_dims_mismatch_maps_to_invalid_document() {
        // A dims mismatch is a data error, not a query error — it must surface as
        // `InvalidDocument`, not fall through the wildcard to `InvalidQuery`.
        let err = slate_engine::EngineError::VectorDimsMismatch {
            field: "embedding".to_string(),
            expected: 3,
            found: 2,
        };
        let mapped: DbError = err.into();
        match mapped {
            DbError::InvalidDocument(msg) => {
                assert!(msg.contains("embedding"), "message lost detail: {msg}");
            }
            other => panic!("expected InvalidDocument, got {other:?}"),
        }
    }

    #[test]
    fn doc_id_too_long_maps_to_invalid_document() {
        let err = slate_engine::EngineError::Encoding(slate_engine::EncodingError::DocIdTooLong {
            len: 70_000,
        });
        let mapped: DbError = err.into();
        match mapped {
            DbError::InvalidDocument(msg) => {
                assert!(msg.contains("70000"), "message lost detail: {msg}");
            }
            other => panic!("expected InvalidDocument, got {other:?}"),
        }
    }

    #[test]
    fn unsupported_format_version_maps_to_its_own_variant() {
        // A too-new on-disk format must surface as its own typed variant, not
        // fall through the wildcard to `InvalidQuery`.
        let err = slate_engine::EngineError::UnsupportedFormatVersion {
            format: "catalog",
            found: 3,
            supported: 2,
        };
        let mapped: DbError = err.into();
        match &mapped {
            DbError::UnsupportedFormatVersion {
                format,
                found,
                supported,
            } => assert_eq!((*format, *found, *supported), ("catalog", 3, 2)),
            other => panic!("expected UnsupportedFormatVersion, got {other:?}"),
        }
        assert_eq!(
            mapped.to_string(),
            "unsupported format version: the store's catalog format is version 3, but this binary supports up to version 2; upgrade Slate to open this store"
        );
        assert!(!mapped.is_conflict());
    }

    #[test]
    fn store_conflict_maps_to_db_conflict() {
        // A commit-time `StoreError::Conflict` must become `DbError::Conflict`,
        // not get buried inside the opaque `DbError::Store`.
        let mapped: DbError = StoreError::Conflict.into();
        assert!(mapped.is_conflict(), "expected Conflict, got {mapped:?}");
    }

    #[test]
    fn engine_store_conflict_propagates_as_db_conflict() {
        // The same conflict reaching the db layer wrapped in `EngineError::Store`
        // (the actual commit path) must still surface as `DbError::Conflict`.
        let err = slate_engine::EngineError::Store(StoreError::Conflict);
        let mapped: DbError = err.into();
        assert!(mapped.is_conflict(), "expected Conflict, got {mapped:?}");
    }

    #[test]
    fn non_conflict_store_error_stays_store() {
        // A plain storage error must not be mistaken for a retryable conflict.
        let mapped: DbError = StoreError::Storage("disk gone".to_string()).into();
        assert!(!mapped.is_conflict(), "must not be a conflict: {mapped:?}");
        assert!(matches!(mapped, DbError::Store(_)));
    }

    #[test]
    fn exec_type_mismatch_maps_to_db_type_mismatch() {
        let err = slate_executor::ExecError::TypeMismatch(slate_eval::TypeMismatch {
            operator: slate_ast::UpdateOp::Inc,
            path: "n".to_string(),
            field: "n".to_string(),
            found: "string",
        });
        let mapped: DbError = err.into();
        match &mapped {
            DbError::TypeMismatch {
                operator,
                path,
                field,
                found,
            } => {
                assert_eq!(
                    (
                        operator.as_str(),
                        path.as_str(),
                        field.as_str(),
                        found.as_str()
                    ),
                    ("$inc", "n", "n", "string")
                );
            }
            other => panic!("expected TypeMismatch, got {other:?}"),
        }
        assert_eq!(
            mapped.to_string(),
            "type mismatch: $inc on 'n' expects a number, found string"
        );
    }

    #[test]
    fn exec_numeric_overflow_maps_to_db_numeric_overflow() {
        let err = slate_executor::ExecError::NumericOverflow(slate_eval::NumericOverflow {
            operator: slate_ast::UpdateOp::Inc,
            path: "a.n".to_string(),
            found: "long",
        });
        let mapped: DbError = err.into();
        match &mapped {
            DbError::NumericOverflow {
                operator,
                path,
                found,
            } => assert_eq!(
                (operator.as_str(), path.as_str(), found.as_str()),
                ("$inc", "a.n", "long")
            ),
            other => panic!("expected NumericOverflow, got {other:?}"),
        }
        assert_eq!(
            mapped.to_string(),
            "numeric overflow: $inc on 'a.n' would overflow a 64-bit integer (stored long); the document was not changed"
        );
    }

    #[test]
    fn type_mismatch_through_a_non_document_names_the_blocking_field() {
        let err = DbError::TypeMismatch {
            operator: "$set".to_string(),
            path: "tags.0".to_string(),
            field: "tags".to_string(),
            found: "array".to_string(),
        };
        assert_eq!(
            err.to_string(),
            "type mismatch: $set on 'tags.0' cannot go through 'tags', which holds array (paths into arrays are not supported yet)"
        );
    }

    #[test]
    fn exec_timeout_maps_to_db_timeout() {
        // The cooperative-deadline abort must surface as its own first-class
        // `Timeout`, not get folded into the `InvalidQuery` wildcard.
        let mapped: DbError = slate_executor::ExecError::Timeout.into();
        assert!(matches!(mapped, DbError::Timeout), "got {mapped:?}");
        // …and it is not mistaken for a retryable conflict.
        assert!(!mapped.is_conflict());
    }

    #[test]
    fn exec_limit_exceeded_maps_to_db_limit_exceeded_keeping_message() {
        // The materialization-cap abort surfaces as `LimitExceeded`, preserving
        // the node/cap detail for the caller.
        let err = slate_executor::ExecError::LimitExceeded("Sort buffered > 10 rows".to_string());
        let mapped: DbError = err.into();
        match mapped {
            DbError::LimitExceeded(msg) => assert!(msg.contains("Sort"), "message lost: {msg}"),
            other => panic!("expected LimitExceeded, got {other:?}"),
        }
    }
}
