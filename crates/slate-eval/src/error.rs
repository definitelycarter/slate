//! Error type for expression evaluation.

use std::fmt;

/// An error raised while evaluating an expression — an unknown function, wrong
/// arity, or a malformed raw value encountered mid-walk.
///
/// Note: *type* mismatches generally produce [`crate::value::Value::Undefined`]
/// (matching Cosmos semantics) rather than an error, so this is comparatively
/// rare.
#[derive(Debug, Clone, PartialEq)]
pub struct EvalError {
    pub message: String,
}

impl fmt::Display for EvalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "eval error: {}", self.message)
    }
}

impl std::error::Error for EvalError {}

/// Crate-wide result alias.
pub type Result<T> = std::result::Result<T, EvalError>;

/// An update operator found a stored value of a type it can't work on: `$inc` on
/// a non-number, `$push`/`$lpush`/`$pop` on a non-array, or a dotted path that
/// runs through something other than a document. The document is left as it
/// was (the error is raised before anything is written).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeMismatch {
    /// The update operator that failed.
    pub operator: slate_ast::UpdateOp,
    /// The update's target path, dotted (`"a.b"`).
    pub path: String,
    /// The field holding the value of the wrong type: `path` itself when the
    /// operator rejects the stored value, or a prefix of it when the path runs
    /// through a non-document.
    pub field: String,
    /// The BSON type found at `field`, by its Mongo `$type` name (`"string"`).
    pub found: &'static str,
}

impl fmt::Display for TypeMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} on '{}': '{}' holds type {}",
            self.operator.name(),
            self.path,
            self.field,
            self.found
        )
    }
}

impl std::error::Error for TypeMismatch {}

/// An update operator's integer result doesn't fit a 64-bit integer: `$inc` on
/// an Int64 near its limit (an Int32 sum that overflows is promoted to Int64
/// instead, as in MongoDB). MongoDB errors here rather than wrapping, and so
/// does Slate. The document is left as it was (the error is raised before
/// anything is written).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NumericOverflow {
    /// The update operator that failed.
    pub operator: slate_ast::UpdateOp,
    /// The update's target path, dotted (`"a.b"`).
    pub path: String,
    /// The BSON type of the stored value, by its Mongo `$type` name (`"long"`).
    pub found: &'static str,
}

impl fmt::Display for NumericOverflow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} on '{}': the result overflows a 64-bit integer (stored {})",
            self.operator.name(),
            self.path,
            self.found
        )
    }
}

impl std::error::Error for NumericOverflow {}

/// An error from applying an `UPDATE`'s assignments to a document.
#[derive(Debug, Clone, PartialEq)]
pub enum ApplyError {
    /// Evaluating an assignment's right-hand side failed.
    Eval(EvalError),
    /// An operator met a stored value of the wrong type.
    TypeMismatch(TypeMismatch),
    /// An operator's integer result overflowed.
    NumericOverflow(NumericOverflow),
}

impl fmt::Display for ApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ApplyError::Eval(e) => e.fmt(f),
            ApplyError::TypeMismatch(e) => write!(f, "type mismatch: {e}"),
            ApplyError::NumericOverflow(e) => write!(f, "numeric overflow: {e}"),
        }
    }
}

impl std::error::Error for ApplyError {}

impl From<EvalError> for ApplyError {
    fn from(e: EvalError) -> Self {
        ApplyError::Eval(e)
    }
}

/// The Mongo `$type` name of a BSON element type, for [`TypeMismatch::found`].
pub fn bson_type_name(t: bson::spec::ElementType) -> &'static str {
    use bson::spec::ElementType as T;
    match t {
        T::Double => "double",
        T::String => "string",
        T::EmbeddedDocument => "object",
        T::Array => "array",
        T::Binary => "binData",
        T::Undefined => "undefined",
        T::ObjectId => "objectId",
        T::Boolean => "bool",
        T::DateTime => "date",
        T::Null => "null",
        T::RegularExpression => "regex",
        T::DbPointer => "dbPointer",
        T::JavaScriptCode => "javascript",
        T::Symbol => "symbol",
        T::JavaScriptCodeWithScope => "javascriptWithScope",
        T::Int32 => "int",
        T::Timestamp => "timestamp",
        T::Int64 => "long",
        T::Decimal128 => "decimal",
        T::MaxKey => "maxKey",
        T::MinKey => "minKey",
    }
}
