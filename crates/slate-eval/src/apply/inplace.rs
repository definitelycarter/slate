//! In-place BSON byte edits for the simple UPDATE assignment shapes.
//!
//! The naive [`super::rebuild`] deserializes the whole document into a
//! `bson::Document`, mutates it, and re-serializes — paying O(doc) work on
//! every update regardless of how little it touches. For the common shapes this
//! module edits the raw bytes directly instead: evaluate each assignment's
//! right-hand [`Expression`] against the *original* document with the zero-copy
//! [`crate::raweval`] (so only the referenced fields are read), then splice the
//! result into the byte buffer.
//!
//! What it handles in place (everything else returns [`Outcome::Fallback`] and
//! the caller rebuilds):
//! - **single-segment paths only** — a dotted path edits a nested document;
//! - **scalar / undefined results** — `$set` to a scalar, `$inc`, `$rename`'s
//!   set-from-field, and `$unset` (an undefined result removes the field),
//!   including a value that grows/shrinks/retypes the slot, and creating a
//!   missing field. An undefined result from `$inc`/`$lpush` over a present
//!   field is a type mismatch error (or, for `$inc` on an integer, a numeric
//!   overflow error), and from `$rename`'s set over a missing
//!   source is a no-op;
//! - **`$push` / `$pop` over the field's own array** — appended/dropped at the
//!   array tail without re-encoding the array. `$pop: -1` drops the head and
//!   renumbers the keys of the elements after it, copying their values as they
//!   are. (A non-array field is a type mismatch error.)
//!
//! The byte technique mirrors the (now-removed) `slate-mutation` raw engine:
//! overwrite in place when the new value keeps the same BSON type and width,
//! otherwise splice/shift; removal shifts bytes left. Malformed bytes degrade to
//! a fallback or a no-op rather than panicking (stored documents are validated
//! on write, so this is defence-in-depth).

use std::io::Write;

use bson::raw::{RawBsonRef, RawDocument, RawDocumentBuf};
use bson::spec::ElementType;
use bson::{Bson, Document};
use slate_ast::{Assignment, Dialect, Expression, UpdateOp};
use slate_rawbson::{RawField, RawFieldLoc, skip_bson_value};

use super::{ApplyResult, checks_stored_type, mismatch, undefined_over};
use crate::error::{ApplyError, EvalError, bson_type_name};
use crate::raweval::{self, RawValue, RowEnv};

/// The outcome of attempting the in-place fast path.
pub(crate) enum Outcome {
    /// Handled entirely in place. `None` means the document was unchanged (the
    /// edits net to identical bytes), matching the rebuild's "unchanged" result.
    Done(Option<RawDocumentBuf>),
    /// A shape the byte path doesn't handle; the caller should rebuild.
    Fallback,
}

/// Try to apply `assignments` to `old` via in-place byte edits, evaluating each
/// right-hand side against the original `old` (so assignments don't observe each
/// other — same snapshot semantics as the rebuild).
pub(crate) fn try_apply(
    old: &RawDocument,
    alias: &str,
    assignments: &[Assignment],
    params: &Document,
    dialect: Dialect,
) -> ApplyResult<Outcome> {
    // The fast path evaluates the RHS through `raweval` with no params binding.
    // If the caller supplied query parameters, defer to the rebuild (which
    // threads them through the owned evaluator). UPDATE never passes params.
    if !params.is_empty() {
        return Ok(Outcome::Fallback);
    }

    // Eligibility pre-scan: every path must be a single segment, and no field
    // may be targeted twice. A duplicate target would let one assignment's edit
    // be observed by a later one through the working buffer, breaking the
    // "evaluate against the original" invariant the byte ops rely on (the
    // rebuild handles that correctly, so we hand it over).
    let mut seen: Vec<&str> = Vec::with_capacity(assignments.len());
    for a in assignments {
        let [field] = a.path.as_slice() else {
            return Ok(Outcome::Fallback);
        };
        if seen.contains(&field.as_str()) {
            return Ok(Outcome::Fallback);
        }
        seen.push(field);
    }

    let mut bytes = old.as_bytes().to_vec();
    let binds = [(alias, RawBsonRef::Document(old))];
    let env = RowEnv::new(&binds, None);

    for a in assignments {
        let field = &a.path[0];
        match recognize_array_op(&a.value, alias, field) {
            // Tier 2: append at the array tail, or drop at either end.
            Some(ArrayOp::Push(value_expr)) => {
                if !apply_push(&mut bytes, &env, a, value_expr, dialect)? {
                    return Ok(Outcome::Fallback);
                }
            }
            Some(ArrayOp::Pop) => {
                if !apply_pop(&mut bytes, a, drop_last)? {
                    return Ok(Outcome::Fallback);
                }
            }
            Some(ArrayOp::PopFirst) => {
                if !apply_pop(&mut bytes, a, drop_first)? {
                    return Ok(Outcome::Fallback);
                }
            }
            // Tier 1: a scalar (or undefined) result edits/removes the slot.
            None => {
                let val = raweval::eval(&a.value, &env, dialect)?;
                if val.is_undefined() {
                    // `$rename` from a missing field leaves the target alone.
                    if a.op == UpdateOp::RenameTarget {
                        continue;
                    }
                    // `$inc` (or `$lpush`) yields undefined over a present
                    // value only for one of the wrong type, or for an `$inc`
                    // that overflows. No duplicate targets, so the working
                    // bytes still hold the original value here.
                    if checks_stored_type(a.op)
                        && let Some(loc) = locate(&bytes, field)
                    {
                        return Err(undefined_over(a, loc.element_type()));
                    }
                    remove_field(&mut bytes, field);
                } else if let Some((etype, value)) = encode_scalar(&val) {
                    set_field(&mut bytes, field, etype, &value);
                } else {
                    // A non-scalar result (whole document/array). Rebuild.
                    return Ok(Outcome::Fallback);
                }
            }
        }
    }

    // Identical bytes ⇒ identical document, since every edit re-encodes its
    // value exactly as `bson` would — so this matches the rebuild's decision to
    // return `None` (drop the unchanged row).
    if bytes.as_slice() == old.as_bytes() {
        return Ok(Outcome::Done(None));
    }
    let buf = RawDocumentBuf::from_bytes(bytes)
        .map_err(|e| bson_err(format!("in-place apply produced invalid BSON: {e}")))?;
    Ok(Outcome::Done(Some(buf)))
}

fn bson_err(message: String) -> ApplyError {
    ApplyError::Eval(EvalError { message })
}

// ── Recognizing the array operators ─────────────────────────────────────────

/// A structural array operator over a field's *own* array.
enum ArrayOp<'a> {
    /// `rpush(c.field, <value_expr>)` — append `value_expr` to the tail.
    Push(&'a Expression),
    /// `pop(c.field)` — drop the last element.
    Pop,
    /// `lpop(c.field)` — drop the first element.
    PopFirst,
}

/// Recognize `rpush(c.field, v)` / `pop(c.field)` / `lpop(c.field)` where the
/// array argument is exactly the assignment's own target field (`alias.field`)
/// — the only case where editing that array is valid. `$lpush` has no
/// in-place form here, so it isn't matched and falls through to the rebuild.
fn recognize_array_op<'a>(expr: &'a Expression, alias: &str, field: &str) -> Option<ArrayOp<'a>> {
    let Expression::Function { name, args } = expr else {
        return None;
    };
    let is_own_field = |e: &Expression| match e {
        Expression::Member { base, field: f } => {
            f == field && matches!(base.as_ref(), Expression::Identifier(id) if id == alias)
        }
        _ => false,
    };
    if name.eq_ignore_ascii_case("rpush") && args.len() == 2 && is_own_field(&args[0]) {
        return Some(ArrayOp::Push(&args[1]));
    }
    if name.eq_ignore_ascii_case("pop") && args.len() == 1 && is_own_field(&args[0]) {
        return Some(ArrayOp::Pop);
    }
    if name.eq_ignore_ascii_case("lpop") && args.len() == 1 && is_own_field(&args[0]) {
        return Some(ArrayOp::PopFirst);
    }
    None
}

// ── Scalar encoding ─────────────────────────────────────────────────────────

/// Encode a [`RawValue`] as `(type, value_bytes)` if it is a scalar this path
/// can splice; `None` for documents/arrays/undefined (which fall back). Encodes
/// each type exactly as `bson` serializes it, so the result is byte-identical to
/// the rebuild.
fn encode_scalar(v: &RawValue) -> Option<(ElementType, Vec<u8>)> {
    match v {
        RawValue::Ref(r) => encode_raw_ref(*r),
        RawValue::OwnedRaw(rb) => encode_raw_ref(rb.as_raw_bson_ref()),
        RawValue::Owned(b) => encode_bson(b),
        RawValue::Undefined => None,
    }
}

fn encode_raw_ref(r: RawBsonRef) -> Option<(ElementType, Vec<u8>)> {
    Some(match r {
        RawBsonRef::Double(f) => (ElementType::Double, f.to_le_bytes().to_vec()),
        RawBsonRef::Int32(n) => (ElementType::Int32, n.to_le_bytes().to_vec()),
        RawBsonRef::Int64(n) => (ElementType::Int64, n.to_le_bytes().to_vec()),
        RawBsonRef::Boolean(b) => (ElementType::Boolean, vec![b as u8]),
        RawBsonRef::Null => (ElementType::Null, Vec::new()),
        RawBsonRef::String(s) => (ElementType::String, encode_string(s)),
        RawBsonRef::DateTime(dt) => (
            ElementType::DateTime,
            dt.timestamp_millis().to_le_bytes().to_vec(),
        ),
        RawBsonRef::ObjectId(oid) => (ElementType::ObjectId, oid.bytes().to_vec()),
        _ => return None,
    })
}

fn encode_bson(b: &Bson) -> Option<(ElementType, Vec<u8>)> {
    match b {
        Bson::Double(_)
        | Bson::Int32(_)
        | Bson::Int64(_)
        | Bson::Boolean(_)
        | Bson::Null
        | Bson::String(_)
        | Bson::DateTime(_)
        | Bson::ObjectId(_) => encode_raw_ref(raw_ref_of(b)?),
        _ => None,
    }
}

/// Borrow a scalar `Bson` as a `RawBsonRef` (so both encoders share one match).
fn raw_ref_of(b: &Bson) -> Option<RawBsonRef<'_>> {
    Some(match b {
        Bson::Double(f) => RawBsonRef::Double(*f),
        Bson::Int32(n) => RawBsonRef::Int32(*n),
        Bson::Int64(n) => RawBsonRef::Int64(*n),
        Bson::Boolean(b) => RawBsonRef::Boolean(*b),
        Bson::Null => RawBsonRef::Null,
        Bson::String(s) => RawBsonRef::String(s),
        Bson::DateTime(dt) => RawBsonRef::DateTime(*dt),
        Bson::ObjectId(oid) => RawBsonRef::ObjectId(*oid),
        _ => return None,
    })
}

/// BSON string value bytes: `i32(len incl. nul) + utf8 + nul`.
fn encode_string(s: &str) -> Vec<u8> {
    let len = (s.len() + 1) as i32;
    let mut buf = Vec::with_capacity(4 + s.len() + 1);
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
    buf.push(0x00);
    buf
}

// ── Byte-level field edits ──────────────────────────────────────────────────

/// Build a BSON element: `[type][name\0][value]`.
fn encode_element(field: &str, etype: ElementType, value: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + field.len() + 1 + value.len());
    buf.push(etype as u8);
    buf.extend_from_slice(field.as_bytes());
    buf.push(0x00);
    buf.extend_from_slice(value);
    buf
}

/// Overwrite the 4-byte document-length header with the current buffer length.
fn update_doc_length(bytes: &mut [u8]) {
    let len = bytes.len() as i32;
    bytes[0..4].copy_from_slice(&len.to_le_bytes());
}

fn locate(bytes: &[u8], field: &str) -> Option<RawFieldLoc> {
    RawField::get(bytes, field).map(|f| f.loc())
}

/// Read a little-endian `i32` at `at`, or `None` if out of bounds.
fn read_i32_le(bytes: &[u8], at: usize) -> Option<i32> {
    let slice = bytes.get(at..at.checked_add(4)?)?;
    Some(i32::from_le_bytes(<[u8; 4]>::try_from(slice).ok()?))
}

/// Read a BSON size header at `at` as a `usize`, or `None` if out of bounds or
/// negative (a corrupted header), mirroring `slate_rawbson`'s `read_len`.
fn read_size(bytes: &[u8], at: usize) -> Option<usize> {
    usize::try_from(read_i32_le(bytes, at)?).ok()
}

/// Overwrite the 4-byte size header at `at`. Callers have already read a header
/// there, so it is in bounds; out of range is a no-op rather than a panic.
fn write_size(bytes: &mut [u8], at: usize, size: i32) {
    if let Some(header) = at.checked_add(4).and_then(|end| bytes.get_mut(at..end)) {
        header.copy_from_slice(&size.to_le_bytes());
    }
}

/// Set `field` to `(etype, value)`: overwrite in place when the slot keeps the
/// same type and width, otherwise splice the element; append if absent.
fn set_field(bytes: &mut Vec<u8>, field: &str, etype: ElementType, value: &[u8]) {
    match locate(bytes, field) {
        Some(loc) => {
            if loc.element_type() == etype && loc.element_end() - loc.value_start() == value.len() {
                bytes[loc.value_start()..loc.element_end()].copy_from_slice(value);
                return;
            }
            let elem = encode_element(field, etype, value);
            bytes.splice(loc.element_start()..loc.element_end(), elem);
            update_doc_length(bytes);
        }
        None => append_element(bytes, encode_element(field, etype, value)),
    }
}

/// Remove `field`, shifting the trailing bytes left. A no-op if absent.
fn remove_field(bytes: &mut Vec<u8>, field: &str) {
    if let Some(loc) = locate(bytes, field) {
        bytes.drain(loc.element_start()..loc.element_end());
        update_doc_length(bytes);
    }
}

/// Splice a fully-encoded element in before the document's trailing `0x00`.
fn append_element(bytes: &mut Vec<u8>, elem: Vec<u8>) {
    let at = bytes.len().saturating_sub(1);
    bytes.splice(at..at, elem);
    update_doc_length(bytes);
}

// ── Array operators ─────────────────────────────────────────────────────────

/// Apply `rpush(c.field, value_expr)`. Returns `Ok(false)` (fall back) only when
/// the element isn't a splice-able scalar; every other case is handled in place:
/// missing field → singleton array, array → tail append, non-array → a type
/// mismatch error, undefined value → no-op (`rpush` leaves the array unchanged).
fn apply_push(
    bytes: &mut Vec<u8>,
    env: &RowEnv,
    a: &Assignment,
    value_expr: &Expression,
    dialect: Dialect,
) -> ApplyResult<bool> {
    let field = &a.path[0];
    let elem = raweval::eval(value_expr, env, dialect)?;
    if elem.is_undefined() {
        return Ok(true);
    }
    let Some((etype, value)) = encode_scalar(&elem) else {
        return Ok(false);
    };
    match locate(bytes, field) {
        None => append_element(
            bytes,
            encode_element(field, ElementType::Array, &singleton(etype, &value)),
        ),
        Some(loc) if loc.element_type() == ElementType::Array => {
            if !array_append(bytes, loc, etype, &value) {
                return Ok(false);
            }
        }
        Some(loc) => return Err(mismatch(a, 0, bson_type_name(loc.element_type()))),
    }
    Ok(true)
}

/// Array body for a single element keyed `"0"`: `[i32 size]["0"\0 value][0x00]`.
fn singleton(etype: ElementType, value: &[u8]) -> Vec<u8> {
    let inner = encode_element("0", etype, value);
    let size = (4 + inner.len() + 1) as i32;
    let mut arr = Vec::with_capacity(size as usize);
    arr.extend_from_slice(&size.to_le_bytes());
    arr.extend_from_slice(&inner);
    arr.push(0x00);
    arr
}

/// Append `(etype, value)` to the array located at `loc`, keyed by its next
/// index. Returns `false` (fall back), leaving `bytes` untouched, if the array
/// doesn't parse (see [`scan_array`]) or the grown size wouldn't fit the `i32`
/// header.
fn array_append(bytes: &mut Vec<u8>, loc: RawFieldLoc, etype: ElementType, value: &[u8]) -> bool {
    let arr_start = loc.value_start();
    let Some(scan) = scan_array(bytes, arr_start) else {
        return false;
    };
    let elem = encode_element(&scan.count.to_string(), etype, value);
    let Some(new_size) = scan
        .size
        .checked_add(elem.len())
        .and_then(|n| i32::try_from(n).ok())
    else {
        return false;
    };
    let insert = scan.terminator;
    bytes.splice(insert..insert, elem);
    write_size(bytes, arr_start, new_size);
    update_doc_length(bytes);
    true
}

/// Apply `pop(c.field)` / `lpop(c.field)`: array → `drop` one element
/// ([`drop_last`] or [`drop_first`]; empty array unchanged), non-array → a type
/// mismatch error, missing → no-op. Returns `Ok(false)` (fall back, so the
/// rebuild reports the corruption) only when the array doesn't parse, as
/// [`apply_push`] does.
fn apply_pop(
    bytes: &mut Vec<u8>,
    a: &Assignment,
    drop: fn(&mut Vec<u8>, RawFieldLoc) -> bool,
) -> ApplyResult<bool> {
    match locate(bytes, &a.path[0]) {
        Some(loc) if loc.element_type() == ElementType::Array => Ok(drop(bytes, loc)),
        Some(loc) => Err(mismatch(a, 0, bson_type_name(loc.element_type()))),
        None => Ok(true),
    }
}

/// Drop the last element of the array at `loc`, shifting the array terminator
/// left; an empty array is left unchanged. Returns `false` (fall back), leaving
/// `bytes` untouched, if the array doesn't parse (see [`scan_array`]: a negative
/// size header, or one that doesn't end exactly on the array's terminator).
fn drop_last(bytes: &mut Vec<u8>, loc: RawFieldLoc) -> bool {
    let arr_start = loc.value_start();
    let Some(scan) = scan_array(bytes, arr_start) else {
        return false;
    };
    let Some(last_start) = scan.last_start else {
        return true;
    };
    let removed = scan.terminator - last_start;
    let Some(new_size) = scan
        .size
        .checked_sub(removed)
        .and_then(|n| i32::try_from(n).ok())
    else {
        return false;
    };
    bytes.drain(last_start..scan.terminator);
    write_size(bytes, arr_start, new_size);
    update_doc_length(bytes);
    true
}

/// Drop the first element of the array at `loc` and renumber the rest from
/// `"0"`; an empty array is left unchanged. The remaining values are copied
/// byte for byte, but each key is written afresh, since it can lose a digit
/// (`"10"` → `"9"`). Returns `false` (fall back), leaving `bytes` untouched, if
/// the array doesn't parse (see [`scan_array`]).
fn drop_first(bytes: &mut Vec<u8>, loc: RawFieldLoc) -> bool {
    let arr_start = loc.value_start();
    let Some(scan) = scan_array(bytes, arr_start) else {
        return false;
    };
    if scan.count == 0 {
        return true;
    }
    let first = arr_start + 4;
    let Some(kept) = renumbered_tail(bytes, first, scan.terminator) else {
        return false;
    };
    // The size header, the elements and the terminator.
    let Ok(new_size) = i32::try_from(4 + kept.len() + 1) else {
        return false;
    };
    bytes.splice(first..scan.terminator, kept);
    write_size(bytes, arr_start, new_size);
    update_doc_length(bytes);
    true
}

/// The array elements in `bytes[first..terminator]` without the first one, keyed
/// `"0"`, `"1"`, …, or `None` if they don't parse.
fn renumbered_tail(bytes: &[u8], first: usize, terminator: usize) -> Option<Vec<u8>> {
    let mut kept = Vec::with_capacity(terminator.checked_sub(first)?);
    let mut pos = skip_element(bytes, first, terminator)?;
    let mut index = 0_usize;
    while pos < terminator {
        let next = skip_element(bytes, pos, terminator)?;
        let value = bytes.get(element_value_start(bytes, pos, terminator)?..next)?;
        kept.push(*bytes.get(pos)?);
        if write!(kept, "{index}\0").is_err() {
            return None;
        }
        kept.extend_from_slice(value);
        pos = next;
        index += 1;
    }
    Some(kept)
}

/// The shape of a well-formed array, from [`scan_array`].
struct ArrayScan {
    /// The size header: the array's total byte length, header included.
    size: usize,
    /// Offset of the array's trailing `0x00` (`arr_start + size - 1`).
    terminator: usize,
    /// Number of elements.
    count: usize,
    /// Offset where the last element starts, or `None` for an empty array.
    last_start: Option<usize>,
}

/// Scan the array whose header begins at `arr_start`, or `None` if it doesn't
/// parse. Its size header must be non-negative, cover at least the header and
/// terminator, and lie within `bytes`, and its elements must end exactly on a
/// `0x00` at `arr_start + size - 1`. Every valid BSON array satisfies this, so a
/// header that disagrees with the elements (which would make an edit splice
/// into, or drain, the bytes after the array) is rejected.
fn scan_array(bytes: &[u8], arr_start: usize) -> Option<ArrayScan> {
    let size = read_size(bytes, arr_start)?;
    if size < 5 {
        return None;
    }
    let arr_end = arr_start.checked_add(size)?;
    if arr_end > bytes.len() {
        return None;
    }
    let terminator = arr_end - 1;
    let mut count = 0;
    let mut last_start = None;
    let mut pos = arr_start + 4;
    while pos < terminator {
        last_start = Some(pos);
        pos = skip_element(bytes, pos, terminator)?;
        count += 1;
    }
    if pos != terminator || bytes.get(terminator) != Some(&0x00) {
        return None;
    }
    Some(ArrayScan {
        size,
        terminator,
        count,
        last_start,
    })
}

/// Advance past one `[type][name\0][value]` element starting at `pos` (bounded
/// by `end`), or `None` if it runs off the end.
fn skip_element(bytes: &[u8], pos: usize, end: usize) -> Option<usize> {
    let tb = *bytes.get(pos)?;
    skip_bson_value(tb, bytes, element_value_start(bytes, pos, end)?)
}

/// Where the value of the `[type][name\0][value]` element at `pos` starts, or
/// `None` if its name isn't terminated before `end`.
fn element_value_start(bytes: &[u8], pos: usize, end: usize) -> Option<usize> {
    let name = pos + 1;
    let len = bytes.get(name..end)?.iter().position(|&b| b == 0x00)?;
    Some(name + len + 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{Document, doc, rawdoc};

    fn to_doc(bytes: &[u8]) -> Document {
        bson::deserialize_from_slice(bytes).unwrap()
    }

    // ── set_field ───────────────────────────────────────────────────────────

    #[test]
    fn set_same_width_overwrites_in_place() {
        let raw = rawdoc! { "_id": "1", "score": 10_i32 };
        let mut bytes = raw.as_bytes().to_vec();
        let len = bytes.len();
        set_field(
            &mut bytes,
            "score",
            ElementType::Int32,
            &20_i32.to_le_bytes(),
        );
        assert_eq!(bytes.len(), len, "same width must not resize");
        assert_eq!(to_doc(&bytes).get_i32("score").unwrap(), 20);
    }

    #[test]
    fn set_growing_value_splices() {
        let raw = rawdoc! { "_id": "1", "a": 1_i32, "b": 2_i32 };
        let mut bytes = raw.as_bytes().to_vec();
        set_field(
            &mut bytes,
            "a",
            ElementType::String,
            &encode_string("hello"),
        );
        let got = to_doc(&bytes);
        assert_eq!(got.get_str("a").unwrap(), "hello");
        assert_eq!(got.get_i32("b").unwrap(), 2);
    }

    #[test]
    fn set_shrinking_value_splices() {
        let raw = rawdoc! { "_id": "1", "name": "Alexander", "b": 2_i32 };
        let mut bytes = raw.as_bytes().to_vec();
        set_field(
            &mut bytes,
            "name",
            ElementType::String,
            &encode_string("Al"),
        );
        let got = to_doc(&bytes);
        assert_eq!(got.get_str("name").unwrap(), "Al");
        assert_eq!(got.get_i32("b").unwrap(), 2);
    }

    #[test]
    fn set_missing_field_appends() {
        let raw = rawdoc! { "a": 1_i32 };
        let mut bytes = raw.as_bytes().to_vec();
        set_field(&mut bytes, "b", ElementType::Int32, &2_i32.to_le_bytes());
        let got = to_doc(&bytes);
        assert_eq!(got.get_i32("a").unwrap(), 1);
        assert_eq!(got.get_i32("b").unwrap(), 2);
    }

    // ── remove_field ──────────────────────────────────────────────────────────

    #[test]
    fn remove_existing_field() {
        let raw = rawdoc! { "a": 1_i32, "b": 2_i32 };
        let mut bytes = raw.as_bytes().to_vec();
        remove_field(&mut bytes, "a");
        let got = to_doc(&bytes);
        assert!(got.get("a").is_none());
        assert_eq!(got.get_i32("b").unwrap(), 2);
    }

    #[test]
    fn remove_missing_field_is_noop() {
        let raw = rawdoc! { "a": 1_i32 };
        let mut bytes = raw.as_bytes().to_vec();
        let before = bytes.clone();
        remove_field(&mut bytes, "z");
        assert_eq!(bytes, before);
    }

    // ── array append / pop ────────────────────────────────────────────────────

    #[test]
    fn append_to_existing_array() {
        let raw = rawdoc! { "tags": ["a", "b"] };
        let mut bytes = raw.as_bytes().to_vec();
        let loc = locate(&bytes, "tags").unwrap();
        assert!(array_append(
            &mut bytes,
            loc,
            ElementType::String,
            &encode_string("c")
        ));
        let got = to_doc(&bytes);
        let arr = got.get_array("tags").unwrap();
        assert_eq!(arr.len(), 3);
        assert_eq!(arr[2].as_str().unwrap(), "c");
    }

    #[test]
    fn drop_last_from_array() {
        let raw = rawdoc! { "tags": ["a", "b", "c"] };
        let mut bytes = raw.as_bytes().to_vec();
        let loc = locate(&bytes, "tags").unwrap();
        assert!(drop_last(&mut bytes, loc));
        let got = to_doc(&bytes);
        let arr = got.get_array("tags").unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[1].as_str().unwrap(), "b");
    }

    #[test]
    fn drop_last_empty_array_is_noop() {
        let raw = rawdoc! { "tags": [] };
        let mut bytes = raw.as_bytes().to_vec();
        let before = bytes.clone();
        let loc = locate(&bytes, "tags").unwrap();
        assert!(
            drop_last(&mut bytes, loc),
            "an empty array is not a fallback"
        );
        assert_eq!(bytes, before);
    }

    /// Dropping the first element gives the bytes `bson` writes for the shorter
    /// array, across every size where a key loses a digit. Siblings on both
    /// sides of the array stay put.
    #[test]
    fn drop_first_matches_bson_encoding_at_every_key_width() {
        let doc = |items: std::ops::Range<usize>| {
            // Element types of different widths, so a key and a value can't be
            // confused for each other.
            let tags: Vec<Bson> = items
                .map(|i| match i % 5 {
                    0 => Bson::Int32(i as i32),
                    1 => Bson::String(format!("s{i}")),
                    2 => Bson::Null,
                    3 => Bson::Array(vec![Bson::Int32(i as i32), Bson::Null]),
                    _ => Bson::Document(doc! { "0": i as i64 }),
                })
                .collect();
            RawDocumentBuf::try_from(&doc! { "_id": "1", "tags": tags, "x": 1_i32 }).unwrap()
        };
        for n in [
            1, 2, 3, 9, 10, 11, 12, 99, 100, 101, 102, 999, 1000, 1001, 1002,
        ] {
            let mut bytes = doc(0..n).as_bytes().to_vec();
            let loc = locate(&bytes, "tags").unwrap();
            assert!(drop_first(&mut bytes, loc), "{n} elements");
            assert_eq!(bytes, doc(1..n).as_bytes(), "{n} elements");
        }
    }

    #[test]
    fn drop_first_empty_array_is_noop() {
        let mut bytes = rawdoc! { "tags": [] }.as_bytes().to_vec();
        let before = bytes.clone();
        let loc = locate(&bytes, "tags").unwrap();
        assert!(
            drop_first(&mut bytes, loc),
            "an empty array is not a fallback"
        );
        assert_eq!(bytes, before);
    }

    /// An array stored with unusual keys still comes out keyed from `"0"`, as
    /// the rebuild writes it, even where that makes the array longer.
    #[test]
    fn drop_first_rewrites_unusual_keys() {
        let odd = rawdoc! { "tags": { "7": "a", "": "b", "long": "c" }, "x": 1_i32 };
        let mut bytes = odd.as_bytes().to_vec();
        // The first element's type byte: document → array.
        assert_eq!(bytes[4], ElementType::EmbeddedDocument as u8);
        bytes[4] = ElementType::Array as u8;
        let loc = locate(&bytes, "tags").unwrap();
        assert!(drop_first(&mut bytes, loc));
        let want = rawdoc! { "tags": ["b", "c"], "x": 1_i32 };
        assert_eq!(bytes, want.as_bytes());
    }

    /// Truncating a document anywhere, or overwriting any one byte with a few
    /// awkward values, either edits or falls back, for both ends; none panics.
    #[test]
    fn drops_never_panic_on_corrupt_bytes() {
        let good = rawdoc! { "tags": ["a", 1_i32, [2_i32], { "k": "v" }], "x": 1_i32 };
        let good = good.as_bytes();
        let loc = locate(good, "tags").unwrap();
        for at in 0..good.len() {
            let truncated = good[..at].to_vec();
            let flipped = [0x00, 0x01, 0x7F, 0x80, 0xFF].map(|b| {
                let mut bytes = good.to_vec();
                bytes[at] = b;
                bytes
            });
            for bytes in flipped.into_iter().chain([truncated]) {
                for drop in [drop_first, drop_last] {
                    let mut edited = bytes.clone();
                    // The header of a buffer this short can't be updated.
                    if edited.len() >= 4 && !drop(&mut edited, loc) {
                        assert_eq!(edited, bytes, "a fallback must not edit");
                    }
                }
            }
        }
    }

    // ── corrupted array headers ───────────────────────────────────────────────

    /// `{ tags: ["a", "b"], x: 1, y: "hello" }`: siblings after the array, so a
    /// header that overstates the array's size points into `x`.
    fn tags_doc() -> RawDocumentBuf {
        rawdoc! { "tags": ["a", "b"], "x": 1_i32, "y": "hello" }
    }

    /// The real size header of [`tags_doc`]'s `tags` array.
    fn real_tags_size() -> i32 {
        let bytes = tags_doc().as_bytes().to_vec();
        let loc = locate(&bytes, "tags").unwrap();
        read_i32_le(&bytes, loc.value_start()).unwrap()
    }

    /// [`tags_doc`]'s bytes and the location of `tags`, with the array's size
    /// header overwritten by `size`.
    fn corrupted_tags(size: i32) -> (Vec<u8>, RawFieldLoc) {
        let mut bytes = tags_doc().as_bytes().to_vec();
        let loc = locate(&bytes, "tags").unwrap();
        let at = loc.value_start();
        bytes[at..at + 4].copy_from_slice(&size.to_le_bytes());
        (bytes, loc)
    }

    /// Headers that disagree with the array's elements: negative, too small
    /// for the header and terminator, short or long by a little (still inside
    /// the buffer, ending inside `x`), and far past the buffer.
    fn bad_sizes() -> [i32; 9] {
        let real = real_tags_size();
        [
            -1,
            i32::MIN,
            0,
            4,
            5,
            real - 1,
            real + 1,
            real + 7,
            i32::MAX,
        ]
    }

    #[test]
    fn valid_array_scans() {
        let bytes = tags_doc().as_bytes().to_vec();
        let loc = locate(&bytes, "tags").unwrap();
        let scan = scan_array(&bytes, loc.value_start()).unwrap();
        assert_eq!(scan.count, 2);
        assert_eq!(scan.terminator, loc.element_end() - 1);
        assert!(scan.last_start.is_some());
    }

    #[test]
    fn negative_array_size_is_unparsable() {
        let (bytes, loc) = corrupted_tags(-1);
        assert_eq!(read_size(&bytes, loc.value_start()), None);
    }

    #[test]
    fn inconsistent_array_size_is_unparsable() {
        for size in bad_sizes() {
            let (bytes, loc) = corrupted_tags(size);
            assert!(
                scan_array(&bytes, loc.value_start()).is_none(),
                "size {size}"
            );
        }
    }

    #[test]
    fn append_with_inconsistent_array_size_falls_back_untouched() {
        for size in bad_sizes() {
            let (mut bytes, loc) = corrupted_tags(size);
            let before = bytes.clone();
            assert!(
                !array_append(&mut bytes, loc, ElementType::String, &encode_string("c")),
                "size {size}"
            );
            assert_eq!(bytes, before, "size {size}");
        }
    }

    #[test]
    fn drops_with_inconsistent_array_size_fall_back_untouched() {
        for size in bad_sizes() {
            for drop in [drop_last, drop_first] {
                let (mut bytes, loc) = corrupted_tags(size);
                let before = bytes.clone();
                assert!(!drop(&mut bytes, loc), "size {size}");
                assert_eq!(bytes, before, "size {size}");
            }
        }
    }

    /// A document whose `tags` header overstates its size by 7 bytes (still
    /// inside the buffer), for `pop(c.tags)` / `rpush(c.tags, "c")` through the
    /// public entry point. Neither may drop or overwrite the sibling `x`.
    fn oversized_tags_doc() -> Vec<u8> {
        corrupted_tags(real_tags_size() + 7).0
    }

    fn array_op(name: &str, extra: Vec<Expression>) -> Assignment {
        let mut args = vec![Expression::Member {
            base: Box::new(Expression::Identifier("c".into())),
            field: "tags".into(),
        }];
        args.extend(extra);
        Assignment {
            path: vec!["tags".into()],
            value: Expression::Function {
                name: name.into(),
                args,
            },
            op: UpdateOp::Set,
        }
    }

    #[test]
    fn pop_on_oversized_array_header_falls_back() {
        let bytes = oversized_tags_doc();
        let old = RawDocument::from_bytes(&bytes).unwrap();
        for name in ["pop", "lpop"] {
            let pop = array_op(name, vec![]);
            assert!(is_fallback(old, std::slice::from_ref(&pop)), "{name}");
            let got = crate::apply_assignments(
                old,
                "c",
                &[pop],
                &Document::new(),
                slate_ast::Dialect::Cosmos,
            );
            // The rebuild then rejects the malformed bytes instead of returning
            // a document with `x` dropped, or reporting it unchanged.
            assert!(matches!(got, Err(ApplyError::Eval(_))), "{name}: {got:?}");
        }
    }

    #[test]
    fn pop_on_empty_array_is_unchanged() {
        let raw = rawdoc! { "tags": [], "x": 1_i32 };
        for name in ["pop", "lpop"] {
            assert_eq!(done(&raw, &[array_op(name, vec![])]), None, "{name}");
            let got = crate::apply_assignments(
                &raw,
                "c",
                &[array_op(name, vec![])],
                &Document::new(),
                slate_ast::Dialect::Cosmos,
            );
            assert!(matches!(got, Ok(None)), "{name}: {got:?}");
        }
    }

    #[test]
    fn rpush_on_oversized_array_header_falls_back() {
        let bytes = oversized_tags_doc();
        let old = RawDocument::from_bytes(&bytes).unwrap();
        let push = array_op("rpush", vec![Expression::Value(Bson::String("c".into()))]);
        assert!(is_fallback(old, std::slice::from_ref(&push)));
        let got = crate::apply_assignments(
            old,
            "c",
            &[push],
            &Document::new(),
            slate_ast::Dialect::Cosmos,
        );
        // The rebuild then rejects the malformed bytes instead of returning a
        // document with `x` overwritten.
        assert!(matches!(got, Err(ApplyError::Eval(_))), "{got:?}");
    }

    #[test]
    fn singleton_array_round_trips() {
        let mut bytes = rawdoc! { "a": 1_i32 }.as_bytes().to_vec();
        append_element(
            &mut bytes,
            encode_element(
                "tags",
                ElementType::Array,
                &singleton(ElementType::Int32, &9_i32.to_le_bytes()),
            ),
        );
        let arr = to_doc(&bytes).get_array("tags").unwrap().clone();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0].as_i32().unwrap(), 9);
    }

    // ── try_apply dispatch ────────────────────────────────────────────────────

    fn set(field: &str, value: Bson) -> Assignment {
        Assignment {
            path: field.split('.').map(String::from).collect(),
            value: Expression::Value(value),
            op: UpdateOp::Set,
        }
    }

    fn done(old: &RawDocument, assignments: &[Assignment]) -> Option<Document> {
        match try_apply(
            old,
            "c",
            assignments,
            &Document::new(),
            slate_ast::Dialect::Cosmos,
        )
        .unwrap()
        {
            Outcome::Done(opt) => opt.map(|raw| to_doc(raw.as_bytes())),
            Outcome::Fallback => panic!("expected Done, got Fallback"),
        }
    }

    fn is_fallback(old: &RawDocument, assignments: &[Assignment]) -> bool {
        matches!(
            try_apply(
                old,
                "c",
                assignments,
                &Document::new(),
                slate_ast::Dialect::Cosmos
            )
            .unwrap(),
            Outcome::Fallback
        )
    }

    #[test]
    fn set_then_unchanged_returns_none() {
        let raw = rawdoc! { "_id": "1", "a": 1_i32 };
        assert_eq!(done(&raw, &[set("a", Bson::Int32(1))]), None);
    }

    #[test]
    fn set_changes_value() {
        let raw = rawdoc! { "_id": "1", "a": 1_i32 };
        assert_eq!(
            done(&raw, &[set("a", Bson::Int32(9))]),
            Some(doc! { "_id": "1", "a": 9_i32 })
        );
    }

    #[test]
    fn dotted_path_falls_back() {
        let raw = rawdoc! { "a": { "b": 1_i32 } };
        assert!(is_fallback(&raw, &[set("a.b", Bson::Int32(2))]));
    }

    #[test]
    fn whole_document_value_falls_back() {
        let raw = rawdoc! { "a": 1_i32 };
        assert!(is_fallback(
            &raw,
            &[set("a", Bson::Document(doc! { "x": 1_i32 }))]
        ));
    }

    /// `{_id: "1", <every rare element type>, <field>: 1}` as raw bytes. Before
    /// #116 the scanner stopped at regex, JavaScript, Symbol, MinKey, MaxKey,
    /// Undefined and DBPointer, so a `$set` of a field stored after one of them
    /// appended a second copy of the field. (The bson crate has no public
    /// DBPointer constructor, hence raw bytes.)
    fn doc_with_rare_types_before(field: &str) -> RawDocumentBuf {
        fn lenstr(s: &str) -> Vec<u8> {
            let mut v = ((s.len() + 1) as i32).to_le_bytes().to_vec();
            v.extend_from_slice(s.as_bytes());
            v.push(0);
            v
        }
        let mut ptr = lenstr("db.c");
        ptr.extend_from_slice(&[0x01; 12]);
        let elements: Vec<(u8, &str, Vec<u8>)> = vec![
            (0x02, "_id", lenstr("1")),
            (0x0B, "re", b"^a\0i\0".to_vec()),
            (0x0D, "js", lenstr("f()")),
            (0x0E, "sym", lenstr("s")),
            (0xFF, "min", vec![]),
            (0x7F, "max", vec![]),
            (0x06, "undef", vec![]),
            (0x0C, "ptr", ptr),
            (0x10, field, 1_i32.to_le_bytes().to_vec()),
        ];
        let mut body = Vec::new();
        for (t, name, payload) in elements {
            body.push(t);
            body.extend_from_slice(name.as_bytes());
            body.push(0);
            body.extend_from_slice(&payload);
        }
        let mut doc = ((4 + body.len() + 1) as i32).to_le_bytes().to_vec();
        doc.extend_from_slice(&body);
        doc.push(0);
        RawDocumentBuf::from_bytes(doc).unwrap()
    }

    #[test]
    fn set_after_rare_types_overwrites_instead_of_appending() {
        let raw = doc_with_rare_types_before("a");
        let Outcome::Done(Some(out)) = try_apply(
            &raw,
            "c",
            &[set("a", Bson::Int32(9))],
            &Document::new(),
            slate_ast::Dialect::Cosmos,
        )
        .unwrap() else {
            panic!("expected an in-place edit");
        };
        // Count raw keys: decoding to `Document` would hide a duplicate.
        let a_values: Vec<_> = out
            .iter()
            .map(|e| e.unwrap())
            .filter(|(k, _)| *k == "a")
            .map(|(_, v)| v.as_i32())
            .collect();
        assert_eq!(a_values, vec![Some(9)]);
        assert_eq!(out.iter().count(), raw.iter().count());
    }

    #[test]
    fn duplicate_target_field_falls_back() {
        let raw = rawdoc! { "a": 1_i32 };
        assert!(is_fallback(
            &raw,
            &[set("a", Bson::Int32(2)), set("a", Bson::Int32(3))]
        ));
    }
}
