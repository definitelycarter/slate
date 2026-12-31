mod collection;
mod cursor;
pub(crate) mod database;
mod error;
mod export;
pub(crate) mod hooks;
mod limits;
#[cfg(feature = "runtime")]
pub(crate) mod runtime;
mod serialize;
pub(crate) mod stats;
pub(crate) mod trace;
pub mod v2;
pub(crate) mod watch;

pub use bson::{Bson, Document, RawBson, RawDocumentBuf};
pub use collection::{CollectionConfig, CollectionSchema};
pub use cursor::{Cursor, CursorIter, RawCursorIter, RawValuesIter, ValuesIter};
pub use database::{
    BindingKind, DanglingBinding, Database, DatabaseBuilder, RetryPolicy,
    Transaction as DatabaseTransaction,
};
pub use error::DbError;
pub use export::{
    BindingDef, CollectionDef, ExportOptions, ExportReport, ImportOptions, ImportReport, IndexDef,
    Manifest, OnCollision,
};
pub use hooks::{HookRegistry, HookSnapshot};
pub use limits::QueryLimits;
pub use slate_engine::{
    DEFAULT_CF, FunctionKind, IntegrityIssue, IntegrityReport, VectorDataType, VectorIndexSpec,
    VectorMetric, join_index_fields, split_index_fields,
};
pub use slate_executor::ChangeEvent;
pub use slate_query::{DistinctOptions, FindOptions, Sort, SortDirection};
pub use slate_rawbson::MAX_DATA_DEPTH;
pub use slate_store::Durability;
pub use slate_trigger::{Trigger, TriggerBag, TriggerCtx, TriggerError, TriggerTxn};
pub use slate_udf::{Udf, UdfBag, UdfError, Value};
pub use slate_validator::{Validator, ValidatorBag, ValidatorCtx, ValidatorError, Verdict};
pub use stats::{CollectionStats, DatabaseStats, IndexStats};
pub use watch::{WatchHandle, WatchRegistry, WatchStream};

#[cfg(feature = "bench-internals")]
pub mod bench {
    pub use crate::database::Database;
}
