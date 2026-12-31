//! Error type for translating a Mongo-style find request or update document
//! into the query AST.

use std::fmt;

/// Which Mongo-style input a [`TranslateError`] came from, so its message
/// points at the argument that needs fixing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Input {
    /// A find filter (also used by the write APIs to select documents).
    Filter,
    /// The options of a find: its sort and projection.
    Options,
    /// An update document (`$set`, `$inc`, …).
    Update,
}

impl fmt::Display for Input {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Input::Filter => f.write_str("find filter"),
            Input::Options => f.write_str("find options"),
            Input::Update => f.write_str("update"),
        }
    }
}

/// A find filter or update document that can't be turned into the query AST.
#[derive(Debug, Clone, PartialEq)]
pub enum TranslateError {
    /// An operator or literal shape the AST can't express yet (e.g. `$size`,
    /// a non-scalar literal, an unknown update operator). The string names
    /// what was hit.
    Unsupported(Input, String),
    /// A structurally invalid input — malformed BSON, or an operator with the
    /// wrong operand type (e.g. `$and` not given an array, `$set` not given a
    /// document).
    Malformed(Input, String),
}

impl fmt::Display for TranslateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TranslateError::Unsupported(input, what) => write!(f, "unsupported {input}: {what}"),
            TranslateError::Malformed(input, what) => write!(f, "malformed {input}: {what}"),
        }
    }
}

impl std::error::Error for TranslateError {}

pub type Result<T> = std::result::Result<T, TranslateError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_names_the_failing_input() {
        let cases = [
            (
                TranslateError::Unsupported(Input::Filter, "x".into()),
                "unsupported find filter: x",
            ),
            (
                TranslateError::Malformed(Input::Filter, "x".into()),
                "malformed find filter: x",
            ),
            (
                TranslateError::Unsupported(Input::Options, "x".into()),
                "unsupported find options: x",
            ),
            (
                TranslateError::Unsupported(Input::Update, "x".into()),
                "unsupported update: x",
            ),
            (
                TranslateError::Malformed(Input::Update, "x".into()),
                "malformed update: x",
            ),
        ];
        for (err, want) in cases {
            assert_eq!(err.to_string(), want);
        }
    }
}
