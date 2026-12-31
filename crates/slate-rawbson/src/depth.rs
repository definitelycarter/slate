//! How deep BSON data may nest, and decoding that can't overflow the stack.
//!
//! Decoding, hashing and comparing nested BSON recurse once per level, in this
//! workspace and inside the `bson` crate. Overflowing the stack aborts the whole
//! process, so data is checked against [`MAX_DATA_DEPTH`] before any such walk.
//! The checks here recurse too, but never past the limit they enforce.

use bson::raw::{RawBsonRef, RawDocument, RawIter};
use bson::spec::ElementType;
use bson::{Bson, Document};

/// How many levels a document or value may nest, the same as MongoDB. Each
/// document, array and JavaScript scope is one level, the outermost included:
/// `{}` is 1 level, `{a: [1]}` is 2, and a scalar is 0.
pub const MAX_DATA_DEPTH: usize = 100;

/// The size of the smallest document or array: a 4-byte length and a nul.
const MIN_CONTAINER_LEN: usize = 5;

/// The least a level adds around the one inside it: its own length and nul, and
/// the inner element's type byte and (empty) nul-terminated key.
const MIN_LEVEL_LEN: usize = 7;

/// A document or value that nests more than [`MAX_DATA_DEPTH`] levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooDeep;

impl std::fmt::Display for TooDeep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "nested more than {MAX_DATA_DEPTH} levels deep")
    }
}

impl std::error::Error for TooDeep {}

/// Why raw BSON could not be decoded into an owned value.
#[derive(Debug)]
pub enum DecodeError {
    TooDeep(TooDeep),
    Malformed(bson::error::Error),
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecodeError::TooDeep(e) => e.fmt(f),
            DecodeError::Malformed(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for DecodeError {}

impl From<TooDeep> for DecodeError {
    fn from(e: TooDeep) -> Self {
        DecodeError::TooDeep(e)
    }
}

impl From<bson::error::Error> for DecodeError {
    fn from(e: bson::error::Error) -> Self {
        DecodeError::Malformed(e)
    }
}

/// Check that `doc` nests at most [`MAX_DATA_DEPTH`] levels.
///
/// Only nested documents and arrays large enough to exceed the limit are opened,
/// so for a small document this is one comparison. It reports depth only:
/// malformed BSON is left for whatever reads it next.
pub fn check_depth(doc: &RawDocument) -> Result<(), TooDeep> {
    within(doc.iter_elements(), doc.as_bytes().len(), MAX_DATA_DEPTH)
        .then_some(())
        .ok_or(TooDeep)
}

/// [`check_depth`] for any raw value.
pub fn check_value_depth(value: RawBsonRef<'_>) -> Result<(), TooDeep> {
    value_within(value, MAX_DATA_DEPTH)
        .then_some(())
        .ok_or(TooDeep)
}

/// [`check_depth`] for an owned value.
pub fn check_bson_depth(value: &Bson) -> Result<(), TooDeep> {
    bson_within(value, MAX_DATA_DEPTH)
        .then_some(())
        .ok_or(TooDeep)
}

/// Decode a raw value into an owned [`Bson`], refusing one that is too deep.
/// Use this in place of `Bson::try_from`, which overflows the stack on it.
pub fn to_bson(value: RawBsonRef<'_>) -> Result<Bson, DecodeError> {
    check_value_depth(value)?;
    Ok(Bson::try_from(value)?)
}

/// [`to_bson`] for a document.
pub fn to_document(doc: &RawDocument) -> Result<Document, DecodeError> {
    check_depth(doc)?;
    Ok(Document::try_from(doc)?)
}

fn value_within(value: RawBsonRef<'_>, levels: usize) -> bool {
    match value {
        RawBsonRef::Document(doc) => within(doc.iter_elements(), doc.as_bytes().len(), levels),
        RawBsonRef::Array(arr) => within(arr.iter_elements(), arr.as_bytes().len(), levels),
        RawBsonRef::JavaScriptCodeWithScope(code) => within(
            code.scope.iter_elements(),
            code.scope.as_bytes().len(),
            levels,
        ),
        _ => true,
    }
}

/// Whether a document or array of `len` bytes nests at most `levels` levels.
fn within(elements: RawIter<'_>, len: usize, levels: usize) -> bool {
    // Too small to hold one level too many.
    if len < MIN_CONTAINER_LEN + MIN_LEVEL_LEN * levels {
        return true;
    }
    let Some(inner) = levels.checked_sub(1) else {
        return false;
    };
    for element in elements {
        // Whatever reads a malformed element stops at it too.
        let Ok(element) = element else { return true };
        if matches!(
            element.element_type(),
            ElementType::EmbeddedDocument
                | ElementType::Array
                | ElementType::JavaScriptCodeWithScope
        ) && let Ok(value) = element.value()
            && !value_within(value, inner)
        {
            return false;
        }
    }
    true
}

fn bson_within(value: &Bson, levels: usize) -> bool {
    let inner = levels.checked_sub(1);
    match value {
        Bson::Document(doc) => document_within(doc, inner),
        Bson::JavaScriptCodeWithScope(code) => document_within(&code.scope, inner),
        Bson::Array(items) => {
            inner.is_some_and(|inner| items.iter().all(|item| bson_within(item, inner)))
        }
        _ => true,
    }
}

fn document_within(doc: &Document, inner: Option<usize>) -> bool {
    inner.is_some_and(|inner| doc.values().all(|value| bson_within(value, inner)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::raw::{RawArrayBuf, RawDocumentBuf};
    use bson::{JavaScriptCodeWithScope, RawBson, cstr, doc};

    /// Wraps an owned value in one more level.
    type Wrap = fn(Bson) -> Bson;

    /// Every container that counts as a level; an empty key is the smallest.
    const WRAPS: [Wrap; 4] = [
        |v| Bson::Document(doc! { "": v }),
        |v| Bson::Document(doc! { "s": "text", "key": v, "t": 1 }),
        |v| Bson::Array(vec![v]),
        |v| {
            Bson::JavaScriptCodeWithScope(JavaScriptCodeWithScope {
                code: String::new(),
                scope: doc! { "": v },
            })
        },
    ];

    fn nested(wrap: Wrap, levels: usize, inner: Bson) -> Bson {
        (0..levels).fold(inner, |v, _| wrap(v))
    }

    #[test]
    fn counts_every_kind_of_level() {
        for wrap in WRAPS {
            // An innermost empty document is the least a last level can take.
            for (levels, inner) in [(100, Bson::Null), (99, Bson::Document(doc! {}))] {
                let at = nested(wrap, levels, inner);
                assert_eq!(check_bson_depth(&at), Ok(()));
                let raw = RawBson::try_from(at.clone()).unwrap();
                assert_eq!(check_value_depth(raw.as_raw_bson_ref()), Ok(()));
                assert_eq!(to_bson(raw.as_raw_bson_ref()).unwrap(), at);

                let over = wrap(at);
                assert_eq!(check_bson_depth(&over), Err(TooDeep));
                let raw = RawBson::try_from(over).unwrap();
                assert_eq!(check_value_depth(raw.as_raw_bson_ref()), Err(TooDeep));
                assert!(matches!(
                    to_bson(raw.as_raw_bson_ref()),
                    Err(DecodeError::TooDeep(_))
                ));
            }
        }
    }

    #[test]
    fn finds_the_deep_value_among_siblings() {
        let deep = nested(WRAPS[0], MAX_DATA_DEPTH, Bson::Null);
        let doc = doc! { "a": { "b": [1, 2] }, "c": "x".repeat(2_000), "d": deep, "e": {} };
        let raw = RawDocumentBuf::try_from(&doc).unwrap();
        assert_eq!(check_depth(&raw), Err(TooDeep));
        assert!(to_document(&raw).is_err());

        let wide = doc! { "a": vec![Bson::Document(doc! { "b": [1] }); 5_000] };
        let raw = RawDocumentBuf::try_from(&wide).unwrap();
        assert_eq!(to_document(&raw).unwrap(), wide);
    }

    #[test]
    fn malformed_is_not_reported_as_deep() {
        let mut array = RawArrayBuf::new();
        array.push(RawBson::String("x".repeat(1_000)));
        let mut doc = RawDocumentBuf::new();
        doc.append(cstr!("a"), array);
        let mut bytes = doc.into_bytes();
        // The array's length header, after the document's and `\x04a\0`.
        bytes[7..11].copy_from_slice(&i32::MAX.to_le_bytes());
        let doc = RawDocumentBuf::from_bytes(bytes).unwrap();
        assert_eq!(check_depth(&doc), Ok(()));
        assert!(matches!(to_document(&doc), Err(DecodeError::Malformed(_))));
    }
}
