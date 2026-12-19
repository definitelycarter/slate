use bson::raw::RawDocument;
use bson::spec::ElementType;

use slate_rawbson::RawField;

use super::bson_value::{self, BsonValue};
use super::key::{self, Key};
use crate::error::EncodingError;

// ── IndexRecord ──────────────────────────────────────────────
//
// An owned index entry backed by raw key-value bytes from the store.
//
// Key layout:  `i\0{collection}\0{field}\0{v1}…{vN}{doc_id_lp}` (no length suffix)
// Metadata:    `[t1…tN][end_1…end_N : u32 LE][ttl : i64 LE, optional]`, where
//              `end_k` is the cumulative value byte length through component `k`
//              (the value-side precomputed offsets that recover the value/doc_id
//              boundary). A single-field index is the `N == 1` case.
//
// Follows the Record pattern: raw owned bytes + pre-parsed offsets
// for O(1) typed access.

/// An owned index entry with typed accessors over raw bytes.
///
/// Construct via [`IndexRecord::from_pair`] (read side) or
/// [`IndexRecord::encode`] (write side).
#[allow(dead_code)]
pub struct IndexRecord {
    index_key: Vec<u8>,
    metadata: Vec<u8>,
    // Pre-parsed byte offsets into index_key:
    //   index_key[2..field_start-1]             = collection
    //   index_key[field_start..value_start-1]   = field
    //   index_key[value_start..doc_id_start]    = value_bytes
    //   index_key[doc_id_start..]               = doc_id (length-prefixed)
    field_start: usize,
    value_start: usize,
    doc_id_start: usize,
}

#[allow(dead_code)]
impl IndexRecord {
    /// Parse an index entry from raw store key-value bytes (read side).
    ///
    /// Takes ownership of the byte vectors. Returns `None` if the key
    /// is not a valid index key or the metadata is empty.
    pub fn from_pair(key_bytes: Vec<u8>, metadata: Vec<u8>) -> Option<Self> {
        if metadata.is_empty() {
            return None;
        }
        // Validate and compute offsets via a scoped borrow.
        let (field_start, value_start, doc_id_start) = {
            // Parse only the collection/field (the `i` tag is validated here). The
            // value/doc_id boundary is the value-side precomputed offset in the
            // metadata — the cumulative end of the *last* component — never an
            // ambiguous key scan. A single-field index is the one-component case,
            // so this also covers plain indexes.
            let (collection, field) = super::key::parse_index_collection_field(&key_bytes)?;
            let field_start = 2 + collection.len() + 1;
            let value_start = field_start + field.len() + 1;
            let n = component_count(field);
            let doc_id_rel = last_component_end(&metadata, n)?;
            let doc_id_start = value_start + doc_id_rel;
            if doc_id_start > key_bytes.len() {
                return None;
            }
            (field_start, value_start, doc_id_start)
        };
        Some(IndexRecord {
            index_key: key_bytes,
            metadata,
            field_start,
            value_start,
            doc_id_start,
        })
    }

    /// Encode a new index record from components (write side).
    ///
    /// Metadata layout: `[type_byte][end : u32 LE][ttl : i64 LE, optional]`, where
    /// `end` is the value byte length (the value-side precomputed offset that lets
    /// the read side recover the value/doc_id boundary without a key-side suffix).
    pub fn encode(
        collection: &str,
        field: &str,
        doc_id: &BsonValue<'_>,
        value: &BsonValue<'_>,
        ttl_millis: Option<i64>,
    ) -> Result<Self, EncodingError> {
        let mut metadata = Vec::with_capacity(1 + 4 + ttl_millis.map_or(0, |_| 8));
        metadata.push(value.tag as u8);
        metadata.extend_from_slice(&(value.bytes.len() as u32).to_le_bytes());
        if let Some(millis) = ttl_millis {
            metadata.extend_from_slice(&millis.to_le_bytes());
        }

        let index_key = Key::encode_index_key(collection, field, value, doc_id)?;

        let field_start = 2 + collection.len() + 1;
        let value_start = field_start + field.len() + 1;
        // The doc_id sits immediately after the value bytes (no key-side suffix).
        let doc_id_start = value_start + value.bytes.len();

        Ok(IndexRecord {
            index_key,
            metadata,
            field_start,
            value_start,
            doc_id_start,
        })
    }

    /// Encode a *compound* index record from N component values (write side).
    ///
    /// `field` is the joined compound identity (`f1\x01f2`); `values` are the
    /// per-component index values in field order. Metadata layout:
    /// `[t1…tN][end_1…end_N : u32 LE][ttl : i64 LE, optional]`, where `end_k` is
    /// the cumulative value byte length through component `k` (the value-side
    /// precomputed offsets). The read side recovers every component boundary from
    /// these — so the key carries no length suffixes. With a single value this is
    /// byte-for-byte identical to [`encode`](Self::encode).
    pub fn encode_compound(
        collection: &str,
        field: &str,
        doc_id: &BsonValue<'_>,
        values: &[BsonValue<'_>],
        ttl_millis: Option<i64>,
    ) -> Result<Self, EncodingError> {
        let mut metadata = Vec::with_capacity(values.len() * (1 + 4) + ttl_millis.map_or(0, |_| 8));
        for value in values {
            metadata.push(value.tag as u8);
        }
        // Cumulative end-offset per component, in field order.
        let mut cumulative: u32 = 0;
        for value in values {
            cumulative = cumulative.saturating_add(value.bytes.len() as u32);
            metadata.extend_from_slice(&cumulative.to_le_bytes());
        }
        if let Some(millis) = ttl_millis {
            metadata.extend_from_slice(&millis.to_le_bytes());
        }

        let mut index_key = Vec::new();
        Key::encode_compound_index_key_into(&mut index_key, collection, field, values, doc_id)?;

        let field_start = 2 + collection.len() + 1;
        let value_start = field_start + field.len() + 1;
        // The doc_id sits immediately after all the concatenated value bytes (no
        // key-side length suffixes).
        let values_len: usize = values.iter().map(|v| v.bytes.len()).sum();
        let doc_id_start = value_start + values_len;

        Ok(IndexRecord {
            index_key,
            metadata,
            field_start,
            value_start,
            doc_id_start,
        })
    }

    /// Compute index records for a document.
    ///
    /// Returns one `IndexRecord` per indexed field value. Each record contains
    /// the encoded index key and metadata (including TTL if present).
    ///
    /// A compound index identity (one containing the field separator) produces
    /// exactly one combined entry per document, never none (Cosmos DB parity): a
    /// null component is indexed as null, and a missing, array, sub-document or
    /// otherwise unkeyable component as the *undefined* marker (see
    /// [`compound_entry_values`]). A leftmost-prefix scan that leaves a later
    /// component unconstrained must still find the document. Single-field
    /// indexes stay sparse and keep their multikey (`[]`) fan-out.
    pub fn from_document(
        collection: &str,
        indexes: &[String],
        doc: &RawDocument,
        doc_id: &BsonValue<'_>,
        ttl_millis: Option<i64>,
    ) -> Result<Vec<IndexRecord>, EncodingError> {
        Self::collect(collection, indexes, doc, doc_id, ttl_millis, None)
    }

    /// [`from_document`](Self::from_document) plus the document's array markers
    /// (see [`array_markers_from_document`]) found in the **same walk**: each
    /// single-field, non-multikey path's value is read once, and becomes an index
    /// entry if it is a scalar or a marker if it is an array. The write path's
    /// index diff uses this so a write reads each indexed field once.
    pub fn from_document_with_markers(
        collection: &str,
        indexes: &[String],
        doc: &RawDocument,
        doc_id: &BsonValue<'_>,
        ttl_millis: Option<i64>,
    ) -> Result<(Vec<IndexRecord>, Vec<Vec<u8>>), EncodingError> {
        let mut markers = Vec::new();
        let entries = Self::collect(
            collection,
            indexes,
            doc,
            doc_id,
            ttl_millis,
            Some(&mut markers),
        )?;
        Ok((entries, markers))
    }

    /// The shared walk behind [`from_document`](Self::from_document) and
    /// [`from_document_with_markers`](Self::from_document_with_markers); array
    /// markers are collected only when `markers` is given.
    fn collect(
        collection: &str,
        indexes: &[String],
        doc: &RawDocument,
        doc_id: &BsonValue<'_>,
        ttl_millis: Option<i64>,
        mut markers: Option<&mut Vec<Vec<u8>>>,
    ) -> Result<Vec<IndexRecord>, EncodingError> {
        let mut entries = Vec::new();
        for field in indexes {
            if field.as_bytes().contains(&key::FIELD_SEP) {
                let values = compound_entry_values(field, doc);
                entries.push(IndexRecord::encode_compound(
                    collection, field, doc_id, &values, ttl_millis,
                )?);
                continue;
            }
            if !tracks_array_values(field) {
                // Multikey (`[]`) path: one entry per element.
                for val in bson_value::extract_all(doc, field) {
                    // Re-key numerics onto the f64 number tower (unified numeric
                    // index key); a NaN value yields no entry.
                    if let Some(val) = val.into_index_value() {
                        entries.push(IndexRecord::encode(
                            collection, field, doc_id, &val, ttl_millis,
                        )?);
                    }
                }
                continue;
            }
            // Single-field path: read the value once. A scalar becomes an entry
            // (exactly as `extract_all` would produce it); an array has no entry
            // and becomes a marker instead; anything else is skipped (sparse).
            match RawField::get_value(doc.as_bytes(), field) {
                Some(bson::RawBsonRef::Array(_)) => {
                    if let Some(markers) = markers.as_deref_mut() {
                        push_array_marker(markers, collection, field, doc_id)?;
                    }
                }
                Some(raw) => {
                    if let Some(val) =
                        BsonValue::from_raw_bson_ref(raw).and_then(BsonValue::into_index_value)
                    {
                        entries.push(IndexRecord::encode(
                            collection, field, doc_id, &val, ttl_millis,
                        )?);
                    }
                }
                None => {}
            }
        }
        Ok(entries)
    }

    // ── Typed accessors ─────────────────────────────────────────

    /// The collection name.
    pub fn collection(&self) -> Option<&str> {
        std::str::from_utf8(&self.index_key[2..self.field_start - 1]).ok()
    }

    /// The indexed field name.
    pub fn field(&self) -> Option<&str> {
        std::str::from_utf8(&self.index_key[self.field_start..self.value_start - 1]).ok()
    }

    /// The doc_id extracted from the key.
    pub fn doc_id(&self) -> Option<BsonValue<'_>> {
        Some(BsonValue::parse_length_prefixed(&self.index_key[self.doc_id_start..])?.0)
    }

    /// Raw sortable-encoded value bytes (no type tag).
    pub fn value_bytes(&self) -> &[u8] {
        &self.index_key[self.value_start..self.doc_id_start]
    }

    /// The BSON element type of the indexed value (from the metadata).
    pub fn type_byte(&self) -> u8 {
        self.metadata[0]
    }

    // ── Conversions ─────────────────────────────────────────────

    /// Convert the doc_id to `RawBson`.
    pub fn doc_id_bson(&self) -> Option<bson::RawBson> {
        self.doc_id()?.to_raw_bson()
    }

    /// Convert the indexed value to `RawBson`.
    ///
    /// Reconstructs the value from the type tag (metadata) and raw bytes (key).
    pub fn value_bson(&self) -> Option<bson::RawBson> {
        let tag = ElementType::from(self.type_byte())?;
        super::numeric_key::decode_index_value(tag, self.value_bytes())
    }

    // ── TTL ─────────────────────────────────────────────────────

    /// O(1) TTL expiry check on the metadata bytes.
    ///
    /// Returns `false` for entries without a TTL block. The TTL, when present,
    /// follows the `n` type bytes and the `n` u32 value-side end-offsets, so the
    /// offset is derived from the field's component count.
    #[inline]
    pub fn is_expired(&self, now_millis: i64) -> bool {
        let n = self.field().map(component_count).unwrap_or(1);
        is_index_expired_n(&self.metadata, n, now_millis)
    }

    // ── Raw byte access ─────────────────────────────────────────

    /// The raw encoded index key bytes.
    pub fn key_bytes(&self) -> &[u8] {
        &self.index_key
    }

    /// The raw metadata bytes.
    pub fn metadata(&self) -> &[u8] {
        &self.metadata
    }

    /// Consume the record, returning `(index_key, metadata)`.
    pub fn into_parts(self) -> (Vec<u8>, Vec<u8>) {
        (self.index_key, self.metadata)
    }
}

/// The component count of an index field identity: `1` for a plain field, or one
/// more than the number of `FIELD_SEP` bytes for a compound identity.
pub(crate) fn component_count(field: &str) -> usize {
    field
        .as_bytes()
        .iter()
        .filter(|&&b| b == key::FIELD_SEP)
        .count()
        + 1
}

/// The cumulative end-offset of the *last* of `n` components, read from the
/// metadata's value-side offset region.
///
/// Metadata layout: `[t1…tN][end_1…end_N : u32 LE][ttl…]`. The last component's
/// end (= total value byte length = doc_id start relative to `value_start`) is the
/// `n`-th u32, at byte offset `n + 4*(n-1)`. Returns `None` if the metadata is too
/// short to hold the full type+offset header.
pub(crate) fn last_component_end(metadata: &[u8], n: usize) -> Option<usize> {
    const OFF: usize = 4;
    let last = n.checked_sub(1)?;
    let at = n.checked_add(OFF.checked_mul(last)?)?;
    let bytes = metadata.get(at..at.checked_add(OFF)?)?;
    Some(u32::from_le_bytes(bytes.try_into().ok()?) as usize)
}

/// Key bytes of an *undefined* compound component: one that is missing, an
/// array, a sub-document, or a scalar the index can't key (NaN, Decimal128,
/// binary, …). Its metadata type byte is [`ElementType::Undefined`].
///
/// Index keys carry no type tag, so no byte string is outside every type's key
/// range. `00 00` (and [`NULL_KEY`]) sort below every numeric key — the lowest,
/// `-inf`, is `00 0F FF …` — below every datetime and ObjectId short of
/// year −292 million or an all-zero id. It can interleave with `false`, with
/// strings that start with `\0`, and with the empty string, which has no key
/// bytes at all: their entries sort by whatever follows (the next component or
/// the doc id). The executor's recheck, not the key order, is what
/// keeps these entries out of every comparison's results.
pub(crate) const UNDEFINED_KEY: [u8; 2] = [0x00, 0x00];

/// Key bytes of a *null* compound component; metadata type byte
/// [`ElementType::Null`]. Sorts just above [`UNDEFINED_KEY`], as in Cosmos DB.
pub(crate) const NULL_KEY: [u8; 2] = [0x00, 0x01];

/// The index value of an undefined compound component.
fn undefined_component<'a>() -> BsonValue<'a> {
    BsonValue {
        tag: ElementType::Undefined,
        bytes: std::borrow::Cow::Borrowed(&UNDEFINED_KEY),
    }
}

/// The index value of a null compound component.
fn null_component<'a>() -> BsonValue<'a> {
    BsonValue {
        tag: ElementType::Null,
        bytes: std::borrow::Cow::Borrowed(&NULL_KEY),
    }
}

/// The per-component values of a document's compound index entry, in field
/// order. Every document gets one (Cosmos DB parity):
///
/// - a keyable scalar is its index value, numerics re-keyed onto the unified f64
///   key exactly as the single-field write path does;
/// - null is [`NULL_KEY`];
/// - anything else — missing, an array, a sub-document, NaN or another type the
///   index can't key — is the single [`UNDEFINED_KEY`] marker. Arrays get no
///   per-element entries.
fn compound_entry_values<'d>(field: &str, doc: &'d RawDocument) -> Vec<BsonValue<'d>> {
    key::split_index_fields(field)
        .iter()
        .map(|component| compound_component(doc, component))
        .collect()
}

/// One component of [`compound_entry_values`].
fn compound_component<'d>(doc: &'d RawDocument, path: &str) -> BsonValue<'d> {
    let Some(raw_field) = RawField::get_path(doc.as_bytes(), path) else {
        return undefined_component();
    };
    if raw_field.is_null() {
        return null_component();
    }
    raw_field
        .value()
        .and_then(BsonValue::from_raw_bson_ref)
        .and_then(BsonValue::into_index_value)
        .unwrap_or_else(undefined_component)
}

/// O(1) TTL expiry check on raw single-field index metadata bytes.
///
/// Metadata layout: `[type_byte][end : u32 LE]` (5 bytes, no TTL) or
/// `[type_byte][end : u32 LE][8-byte LE i64 millis]` (13 bytes, with TTL). The TTL
/// index is always single-field, so this `n = 1` variant serves the purge path.
#[inline]
pub fn is_index_expired(data: &[u8], now_millis: i64) -> bool {
    is_index_expired_n(data, 1, now_millis)
}

/// O(1) TTL expiry check for an entry with `n` components.
///
/// Metadata is `[t1…tN][end_1…end_N : u32 LE]` (no TTL) or that block followed by
/// an `[8-byte LE i64 millis]` TTL. The millis, when present, begin right after
/// the `n` type bytes and the `n` u32 end-offsets, i.e. at byte offset `n + 4*n`.
/// `false` for any entry with no trailing TTL block.
#[inline]
pub fn is_index_expired_n(data: &[u8], n: usize, now_millis: i64) -> bool {
    const TTL_BYTES: usize = 8;
    const OFF: usize = 4;
    // TTL starts after the `n` type bytes and the `n` u32 value-side end-offsets.
    // Saturating arithmetic is safe here: an overflowed offset reads past the end,
    // so `data.get(..)` yields nothing and the entry reads as not-expired.
    let ttl_start = n.saturating_add(OFF.saturating_mul(n));
    let end = ttl_start.saturating_add(TTL_BYTES);
    if let Ok(bytes) = data.get(ttl_start..end).unwrap_or_default().try_into() {
        i64::from_le_bytes(bytes) < now_millis
    } else {
        false
    }
}

/// One unique-index entry: the `u` key and its value (the owning doc_id,
/// length-prefixed).
pub type UniqueEntry = (Vec<u8>, Vec<u8>);

/// The type tag every number shares in a unique key. `Int32`, `Int64` and
/// `Double` are keyed by their f64 projection (the unified numeric index key)
/// under this one tag, so uniqueness follows query equality: `1`, `1_i64` and
/// `1.0` claim one slot, and so do `-0.0` and `0`.
const UNIQUE_NUMBER_TAG: ElementType = ElementType::Double;

/// One field of a unique key, as a document holds it.
enum UniqueComponent<'d> {
    /// The path is absent, or stops at a scalar or `null` before its end.
    Missing,
    /// The field holds `null`.
    Null,
    /// A keyable scalar, numbers collapsed onto [`UNIQUE_NUMBER_TAG`].
    Value(BsonValue<'d>),
    /// An array (at the field or on the way to it), a sub-document, `NaN`, or
    /// a type unique keys don't cover (Decimal128, binary, …): the document
    /// claims no slot in this index.
    Unkeyable,
}

/// Resolve one dot-path of a unique index in `doc`.
fn unique_component<'d>(doc: &'d RawDocument, path: &str) -> UniqueComponent<'d> {
    let mut bytes = doc.as_bytes();
    let mut segments = path.split('.').peekable();
    while let Some(segment) = segments.next() {
        let Some(field) = RawField::get(bytes, segment) else {
            return UniqueComponent::Missing;
        };
        if segments.peek().is_none() {
            return unique_leaf(&field);
        }
        match field.value() {
            Some(bson::RawBsonRef::Document(sub)) => bytes = sub.as_bytes(),
            Some(bson::RawBsonRef::Array(_)) => return UniqueComponent::Unkeyable,
            // A scalar or `null` on the way: the path names nothing.
            _ => return UniqueComponent::Missing,
        }
    }
    UniqueComponent::Missing
}

/// The [`UniqueComponent`] of a resolved field.
fn unique_leaf<'d>(field: &RawField<'d>) -> UniqueComponent<'d> {
    if field.is_null() {
        return UniqueComponent::Null;
    }
    let Some(value) = field.value().and_then(BsonValue::from_raw_bson_ref) else {
        return UniqueComponent::Unkeyable;
    };
    let numeric = matches!(
        value.tag,
        ElementType::Int32 | ElementType::Int64 | ElementType::Double
    );
    match value.into_index_value() {
        Some(value) if numeric => UniqueComponent::Value(BsonValue {
            tag: UNIQUE_NUMBER_TAG,
            bytes: value.bytes,
        }),
        Some(value) => UniqueComponent::Value(value),
        // NaN: `compare_bson` never treats it as equal to anything.
        None => UniqueComponent::Unkeyable,
    }
}

/// Bytes in a unique-key component's length prefix.
const UNIQUE_LEN_BYTES: usize = 4;

/// Append one unique-key component: `[type_byte][len : u32 BE][value_bytes]`.
///
/// The length makes every component self-delimiting, so a value's bytes can
/// never be read as the start of the next component: without it, the
/// compound keys of `("a", "b\x02c")` and `("a\x02b", "c")` were the same
/// bytes (#115). A BSON document is under 2 GiB, so the `u32` always fits.
fn push_unique_component(
    keyed: &mut Vec<u8>,
    tag: ElementType,
    bytes: &[u8],
) -> Result<(), EncodingError> {
    let len = u32::try_from(bytes.len()).map_err(|_| {
        EncodingError::MalformedRecord(format!(
            "unique key component of {} bytes is longer than a BSON document can be",
            bytes.len()
        ))
    })?;
    keyed.push(tag as u8);
    keyed.extend_from_slice(&len.to_be_bytes());
    keyed.extend_from_slice(bytes);
    Ok(())
}

/// Split the value part of a `u` key back into its components, in field
/// order — the inverse of the encoding [`unique_entries_from_document`]
/// writes. `None` if the bytes aren't a well-formed sequence of
/// `[type_byte][len : u32 BE][value_bytes]` blocks.
pub(crate) fn decode_unique_components(mut keyed: &[u8]) -> Option<Vec<BsonValue<'_>>> {
    let mut components = Vec::new();
    while let Some((&tag, rest)) = keyed.split_first() {
        let tag = ElementType::from(tag)?;
        let (len, rest) = rest.split_first_chunk::<UNIQUE_LEN_BYTES>()?;
        // Lossless: `usize` is at least 32 bits on every target slate builds for.
        let len = u32::from_be_bytes(*len) as usize;
        let bytes = rest.get(..len)?;
        components.push(BsonValue::from_parts(tag, bytes));
        keyed = rest.get(len..)?;
    }
    Some(components)
}

/// The value part of `path`'s unique key for `doc` — each component's
/// `[type_byte][len : u32 BE][value_bytes]` block (see
/// [`push_unique_component`]), in field order — or `None` when the document
/// claims no slot.
///
/// A missing component and a `null` one both key as an empty null block, so
/// they share a slot. With `sparse`, a document missing the field (every
/// component, for a compound index) claims no slot; an explicit `null` still
/// does.
fn unique_key_value(
    path: &str,
    doc: &RawDocument,
    sparse: bool,
) -> Result<Option<Vec<u8>>, EncodingError> {
    let mut keyed = Vec::new();
    let mut all_missing = true;
    for component in path.split(key::FIELD_SEP as char) {
        match unique_component(doc, component) {
            UniqueComponent::Missing => push_unique_component(&mut keyed, ElementType::Null, &[])?,
            UniqueComponent::Null => {
                all_missing = false;
                push_unique_component(&mut keyed, ElementType::Null, &[])?;
            }
            UniqueComponent::Value(value) => {
                all_missing = false;
                push_unique_component(&mut keyed, value.tag, &value.bytes)?;
            }
            UniqueComponent::Unkeyable => return Ok(None),
        }
    }
    if sparse && all_missing {
        return Ok(None);
    }
    Ok(Some(keyed))
}

/// Compute unique-index entries for a document.
///
/// Returns `(u_key, entry_value)` pairs — at most one per unique path (a
/// compound identity for a compound index), whose key is the document's value
/// (value combination) under the rules uniqueness follows:
///
/// - numbers collapse onto their f64 projection under one tag, so numerically
///   equal values clash whatever their BSON type; other types keep their tag,
///   so `"5"` and `5` stay distinct;
/// - a missing field and `null` share the null slot — for a compound index,
///   per component;
/// - a path in `sparse_paths` skips a document missing the field (missing
///   every component, for a compound index);
/// - an array, a sub-document or `NaN` anywhere in the key gives no entry.
///
/// Layout:
/// - key:   `u\0{collection}\0{field}\0{type_byte}{len}{value_bytes}…` (one
///   `[type][len : u32 BE][value]` block per component, a single-field index
///   being the one-component case; the type byte keeps distinct BSON types from
///   aliasing onto one slot, and the length keeps one component's bytes from
///   running into the next)
/// - value: the owning `doc_id`, length-prefixed
pub fn unique_entries_from_document(
    collection: &str,
    unique_paths: &[String],
    sparse_paths: &[String],
    doc: &RawDocument,
    doc_id: &BsonValue<'_>,
) -> Result<Vec<UniqueEntry>, EncodingError> {
    let mut entries = Vec::new();
    for path in unique_paths {
        let sparse = sparse_paths.contains(path);
        let Some(keyed_value) = unique_key_value(path, doc, sparse)? else {
            continue;
        };
        let unique_key = Key::encode_unique_index(collection, path, &keyed_value);
        // length-prefix header is 1 type byte + 2 length bytes
        let mut value = Vec::with_capacity(3 + doc_id.bytes.len());
        doc_id.write_length_prefixed(&mut value)?;
        entries.push((unique_key, value));
    }
    Ok(entries)
}

/// Whether `path` is a single-field, non-multikey index path — the kind that
/// can hold a document whose value is an array without indexing it. Only these
/// paths get array markers: a `.[]` index already indexes each element, and a
/// compound index only ever serves plain comparisons.
pub fn tracks_array_values(path: &str) -> bool {
    !path.contains("[]") && !path.as_bytes().contains(&key::FIELD_SEP)
}

/// Build the array-marker keys for a document: one
/// `a\0{collection}\0{field}\0{doc_id_lp}` key per path in `paths` (see
/// [`tracks_array_values`]) whose value in `doc` is an array, including an empty
/// one. A scalar index holds no entry for such a document; the marker lets the
/// planner tell whether it may answer a Mongo-style equality from that index
/// alone. Markers carry an empty value.
pub fn array_markers_from_document(
    collection: &str,
    paths: &[String],
    doc: &RawDocument,
    doc_id: &BsonValue<'_>,
) -> Result<Vec<Vec<u8>>, EncodingError> {
    let mut markers = Vec::new();
    for path in paths {
        if !tracks_array_values(path) {
            continue;
        }
        if let Some(bson::RawBsonRef::Array(_)) = RawField::get_value(doc.as_bytes(), path) {
            push_array_marker(&mut markers, collection, path, doc_id)?;
        }
    }
    Ok(markers)
}

/// Add `path`'s array marker for `doc_id`, once: the TTL path may also be a user
/// index path, and both walks visit it.
fn push_array_marker(
    markers: &mut Vec<Vec<u8>>,
    collection: &str,
    path: &str,
    doc_id: &BsonValue<'_>,
) -> Result<(), EncodingError> {
    let marker = Key::encode_array_marker(collection, path, doc_id)?;
    if !markers.contains(&marker) {
        markers.push(marker);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::borrow::Cow;

    fn make_index_key(
        collection: &str,
        field: &str,
        value_bytes: &[u8],
        doc_id: &BsonValue<'_>,
    ) -> Vec<u8> {
        // These helpers exercise string (variable-width) values.
        let value = BsonValue {
            tag: ElementType::String,
            bytes: Cow::Borrowed(value_bytes),
        };
        Key::encode_index_key(collection, field, &value, doc_id).unwrap()
    }

    fn str_id(s: &str) -> BsonValue<'static> {
        BsonValue {
            tag: ElementType::String,
            bytes: Cow::Owned(s.as_bytes().to_vec()),
        }
    }

    /// Build single-component String metadata in the value-side-offsets format:
    /// `[String][end:u32 LE][ttl:i64 LE?]`, where `end` = value byte length.
    fn str_meta(value_len: usize, ttl: Option<i64>) -> Vec<u8> {
        let mut m = vec![ElementType::String as u8];
        m.extend_from_slice(&(value_len as u32).to_le_bytes());
        if let Some(t) = ttl {
            m.extend_from_slice(&t.to_le_bytes());
        }
        m
    }

    #[test]
    fn from_pair_parses_index_entry() {
        let doc_id = str_id("doc1");
        let value_bytes = b"Alice";
        let key_bytes = make_index_key("users", "name", value_bytes, &doc_id);
        let metadata = str_meta(value_bytes.len(), None);

        let record = IndexRecord::from_pair(key_bytes, metadata).unwrap();
        assert_eq!(record.collection().unwrap(), "users");
        assert_eq!(record.field().unwrap(), "name");
        assert_eq!(record.doc_id().unwrap(), doc_id);
        assert_eq!(record.value_bytes(), value_bytes);
        assert_eq!(record.type_byte(), ElementType::String as u8);
    }

    #[test]
    fn from_pair_returns_none_for_empty_metadata() {
        let doc_id = str_id("doc1");
        let key_bytes = make_index_key("users", "name", b"Alice", &doc_id);
        assert!(IndexRecord::from_pair(key_bytes, vec![]).is_none());
    }

    #[test]
    fn from_pair_returns_none_for_non_index_key() {
        assert!(IndexRecord::from_pair(b"r\x00users\x00".to_vec(), vec![0x02]).is_none());
    }

    #[test]
    fn encode_produces_valid_record() {
        let doc_id = str_id("doc1");
        let value = BsonValue {
            tag: ElementType::String,
            bytes: Cow::Borrowed(b"Alice"),
        };
        let record = IndexRecord::encode("users", "name", &doc_id, &value, None).unwrap();

        assert_eq!(record.collection().unwrap(), "users");
        assert_eq!(record.field().unwrap(), "name");
        assert_eq!(record.doc_id().unwrap(), doc_id);
        assert_eq!(record.value_bytes(), b"Alice");
        assert_eq!(record.type_byte(), ElementType::String as u8);
    }

    #[test]
    fn encode_with_ttl_produces_9_byte_metadata() {
        let doc_id = str_id("doc1");
        let value = BsonValue {
            tag: ElementType::String,
            bytes: Cow::Borrowed(b"Alice"),
        };
        let record = IndexRecord::encode("users", "name", &doc_id, &value, Some(1_000)).unwrap();

        // [type(1)] + [end:u32(4)] + [ttl:i64(8)] = 13 bytes.
        assert_eq!(record.metadata().len(), 13);
        assert_eq!(record.type_byte(), ElementType::String as u8);
        assert!(record.is_expired(2_000));
        assert!(!record.is_expired(500));
    }

    #[test]
    fn encode_without_ttl_produces_type_plus_offset_metadata() {
        let doc_id = str_id("doc1");
        let value = BsonValue {
            tag: ElementType::String,
            bytes: Cow::Borrowed(b"Alice"),
        };
        let record = IndexRecord::encode("users", "name", &doc_id, &value, None).unwrap();

        // [type(1)] + [end:u32(4)] = 5 bytes, no TTL.
        assert_eq!(record.metadata().len(), 5);
        // The end-offset records the value byte length ("Alice" = 5).
        assert_eq!(
            u32::from_le_bytes(record.metadata()[1..5].try_into().unwrap()),
            5
        );
        assert!(!record.is_expired(i64::MAX));
    }

    #[test]
    fn encode_matches_from_pair() {
        let doc_id = str_id("doc1");
        let value = BsonValue {
            tag: ElementType::String,
            bytes: Cow::Borrowed(b"Alice"),
        };
        let encoded = IndexRecord::encode("users", "name", &doc_id, &value, None).unwrap();

        let key_bytes = make_index_key("users", "name", b"Alice", &doc_id);
        let metadata = str_meta(b"Alice".len(), None);
        let parsed = IndexRecord::from_pair(key_bytes, metadata).unwrap();

        assert_eq!(encoded.key_bytes(), parsed.key_bytes());
        assert_eq!(encoded.metadata(), parsed.metadata());
    }

    #[test]
    fn value_bson_reconstructs_string() {
        let doc_id = str_id("doc1");
        let key_bytes = make_index_key("users", "name", b"Alice", &doc_id);
        let metadata = str_meta(b"Alice".len(), None);

        let record = IndexRecord::from_pair(key_bytes, metadata).unwrap();
        let raw = record.value_bson().unwrap();
        assert_eq!(raw, bson::RawBson::String("Alice".into()));
    }

    #[test]
    fn from_pair_decodes_string_with_docid_like_bytes() {
        // The string's bytes embed `\x00` and a sequence that parses as a valid
        // length-prefixed doc_id (`[0x02][0x00][0x00]` = String, len 0) — exactly
        // the collision the old backward scan could mis-split. The value-side end
        // offset (in the metadata) makes the boundary unambiguous.
        let doc_id = str_id("user-42");
        let value_bytes: &[u8] = b"active\x02\x00\x00\x00trailing";
        let key_bytes = make_index_key("status", "state", value_bytes, &doc_id);
        let metadata = str_meta(value_bytes.len(), None);

        let record = IndexRecord::from_pair(key_bytes, metadata).unwrap();
        assert_eq!(record.value_bytes(), value_bytes);
        assert_eq!(record.doc_id().unwrap(), doc_id);
    }

    #[test]
    fn from_pair_decodes_string_with_oid_id_with_null_bytes() {
        // ObjectId doc_id whose tail bytes resemble a short length-prefixed value,
        // paired with a string value — both decode exactly.
        let oid =
            bson::oid::ObjectId::from_bytes([0x08, 0x00, 0x00, 0x02, 0x00, 0x00, 0, 0, 0, 0, 0, 0]);
        let doc_id = BsonValue {
            tag: ElementType::ObjectId,
            bytes: Cow::Owned(oid.bytes().to_vec()),
        };
        let value_bytes: &[u8] = b"omega";
        let key_bytes = make_index_key("k", "f", value_bytes, &doc_id);
        let metadata = str_meta(value_bytes.len(), None);

        let record = IndexRecord::from_pair(key_bytes, metadata).unwrap();
        assert_eq!(record.value_bytes(), value_bytes);
        assert_eq!(record.doc_id().unwrap(), doc_id);
        assert_eq!(
            record.value_bson().unwrap(),
            bson::RawBson::String("omega".into())
        );
    }

    #[test]
    fn from_pair_decodes_empty_string_value() {
        // A zero-length string value: the end offset records 0, value_bytes is
        // empty, and the doc_id still decodes.
        let doc_id = str_id("d1");
        let key_bytes = make_index_key("k", "f", b"", &doc_id);
        let metadata = str_meta(0, None);

        let record = IndexRecord::from_pair(key_bytes, metadata).unwrap();
        assert_eq!(record.value_bytes(), b"");
        assert_eq!(record.doc_id().unwrap(), doc_id);
    }

    #[test]
    fn value_bson_reconstructs_int32_with_oid_id() {
        // Regression: the sortable encoding of an i32 embeds bytes the boundary scan
        // mis-read, so value_bson() returned None ("malformed value in index key").
        // from_pair must derive the value length from the type byte. An ObjectId _id
        // exercises the value/doc_id boundary; the number round-trips intact.
        let oid = bson::oid::ObjectId::from_bytes([0x07; 12]);
        let doc_id = BsonValue {
            tag: ElementType::ObjectId,
            bytes: Cow::Owned(oid.bytes().to_vec()),
        };
        // The index-write path projects numerics onto the 8-byte f64 key.
        let value = BsonValue::from_bson(&bson::Bson::Int32(3))
            .unwrap()
            .into_index_value()
            .unwrap();

        let (key_bytes, metadata) = IndexRecord::encode("nba", "priority", &doc_id, &value, None)
            .unwrap()
            .into_parts();

        let record = IndexRecord::from_pair(key_bytes, metadata).unwrap();
        assert_eq!(record.value_bson().unwrap(), bson::RawBson::Int32(3));
        assert_eq!(record.doc_id().unwrap(), doc_id);
    }

    #[test]
    fn doc_id_bson_converts() {
        let doc_id = str_id("doc1");
        let key_bytes = make_index_key("users", "name", b"Alice", &doc_id);
        let metadata = str_meta(b"Alice".len(), None);

        let record = IndexRecord::from_pair(key_bytes, metadata).unwrap();
        let raw = record.doc_id_bson().unwrap();
        assert_eq!(raw, bson::RawBson::String("doc1".into()));
    }

    #[test]
    fn into_parts_returns_owned_bytes() {
        let doc_id = str_id("doc1");
        let value = BsonValue {
            tag: ElementType::String,
            bytes: Cow::Borrowed(b"Alice"),
        };
        let record = IndexRecord::encode("users", "name", &doc_id, &value, None).unwrap();

        let expected_key = record.key_bytes().to_vec();
        let expected_meta = record.metadata().to_vec();
        let (key, meta) = record.into_parts();
        assert_eq!(key, expected_key);
        assert_eq!(meta, expected_meta);
    }

    #[test]
    fn is_expired_with_ttl_metadata() {
        // [String][end:u32 = 5][ttl:i64 = 1000].
        let metadata = str_meta(b"Alice".len(), Some(1_000));

        let doc_id = str_id("doc1");
        let key_bytes = make_index_key("users", "name", b"Alice", &doc_id);

        let record = IndexRecord::from_pair(key_bytes, metadata).unwrap();
        assert!(record.is_expired(2_000));
        assert!(!record.is_expired(500));
    }

    #[test]
    fn is_expired_without_ttl() {
        let doc_id = str_id("doc1");
        let key_bytes = make_index_key("users", "name", b"Alice", &doc_id);
        let metadata = str_meta(b"Alice".len(), None);

        let record = IndexRecord::from_pair(key_bytes, metadata).unwrap();
        assert!(!record.is_expired(i64::MAX));
    }

    #[test]
    fn is_index_expired_standalone() {
        // Single-field metadata: [type][end:u32][ttl:i64]. The TTL sits at byte
        // offset n + 4n = 5 (n = 1).
        let with_ttl = str_meta(8, Some(1_000));
        assert!(is_index_expired(&with_ttl, 2_000));
        assert!(!is_index_expired(&with_ttl, 500));

        // No TTL block → never expired (type + end only).
        let no_ttl = str_meta(8, None);
        assert!(!is_index_expired(&no_ttl, i64::MAX));
    }

    // ── from_document tests ────────────────────────────────────

    #[test]
    fn from_document_produces_records() {
        let doc = bson::rawdoc! { "_id": "doc1", "name": "Alice", "age": 30 };
        let doc_id = str_id("doc1");
        let indexes = vec!["name".into(), "age".into()];

        let entries = IndexRecord::from_document("test", &indexes, &doc, &doc_id, None).unwrap();

        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].collection().unwrap(), "test");
        assert_eq!(entries[0].field().unwrap(), "name");
        assert_eq!(entries[1].field().unwrap(), "age");
    }

    #[test]
    fn from_document_array_multi_key() {
        let doc = bson::rawdoc! { "_id": "doc1", "tags": ["rust", "db", "engine"] };
        let doc_id = str_id("doc1");
        let indexes = vec!["tags.[]".into()];

        let entries = IndexRecord::from_document("test", &indexes, &doc, &doc_id, None).unwrap();

        assert_eq!(entries.len(), 3);
    }

    #[test]
    fn from_document_missing_field_produces_nothing() {
        let doc = bson::rawdoc! { "_id": "doc1", "age": 30 };
        let doc_id = str_id("doc1");
        let indexes = vec!["name".into()];

        let entries = IndexRecord::from_document("test", &indexes, &doc, &doc_id, None).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn from_document_with_ttl_sets_metadata() {
        let doc = bson::rawdoc! { "_id": "doc1", "name": "Alice" };
        let doc_id = str_id("doc1");
        let indexes = vec!["name".into()];

        let entries =
            IndexRecord::from_document("test", &indexes, &doc, &doc_id, Some(5_000)).unwrap();

        assert_eq!(entries.len(), 1);
        // [type(1)] + [end:u32(4)] + [ttl:i64(8)] = 13 bytes.
        assert_eq!(entries[0].metadata().len(), 13);
        assert!(entries[0].is_expired(6_000));
        assert!(!entries[0].is_expired(4_000));
    }

    #[test]
    fn from_document_same_doc_produces_identical_keys() {
        let doc = bson::rawdoc! { "_id": "doc1", "name": "Alice" };
        let doc_id = str_id("doc1");
        let indexes = vec!["name".into()];

        let a = IndexRecord::from_document("test", &indexes, &doc, &doc_id, None).unwrap();
        let b = IndexRecord::from_document("test", &indexes, &doc, &doc_id, None).unwrap();

        assert_eq!(a[0].key_bytes(), b[0].key_bytes());
        assert_eq!(a[0].metadata(), b[0].metadata());
    }

    #[test]
    fn from_document_different_values_produce_different_keys() {
        let doc_id = str_id("doc1");
        let indexes = vec!["name".into()];

        let doc1 = bson::rawdoc! { "_id": "doc1", "name": "Alice" };
        let doc2 = bson::rawdoc! { "_id": "doc1", "name": "Bob" };

        let a = IndexRecord::from_document("test", &indexes, &doc1, &doc_id, None).unwrap();
        let b = IndexRecord::from_document("test", &indexes, &doc2, &doc_id, None).unwrap();

        assert_eq!(a.len(), b.len());
        assert_ne!(a[0].key_bytes(), b[0].key_bytes());
    }

    // ── Compound (multi-field) index records ────────────────────

    fn compound_identity(fields: &[&str]) -> String {
        super::super::key::join_index_fields(
            &fields.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        )
    }

    #[test]
    fn single_field_encode_matches_compound_one_component() {
        // The single-value `encode` and the one-component `encode_compound` must
        // be byte-identical (single-field is the N==1 case).
        let doc_id = str_id("doc1");
        let value = BsonValue {
            tag: ElementType::String,
            bytes: Cow::Borrowed(b"Alice"),
        };
        let single = IndexRecord::encode("users", "name", &doc_id, &value, None).unwrap();
        let compound = IndexRecord::encode_compound(
            "users",
            "name",
            &doc_id,
            std::slice::from_ref(&value),
            None,
        )
        .unwrap();
        assert_eq!(single.key_bytes(), compound.key_bytes());
        assert_eq!(single.metadata(), compound.metadata());
    }

    #[test]
    fn compound_from_document_produces_one_entry() {
        let doc = bson::rawdoc! { "_id": "d1", "status": "active", "created_at": 20i64 };
        let doc_id = str_id("d1");
        let identity = compound_identity(&["status", "created_at"]);
        let indexes = vec![identity.clone()];

        let entries = IndexRecord::from_document("orders", &indexes, &doc, &doc_id, None).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].field().unwrap(), identity);
        // 2 type bytes + 2 u32 value-side end-offsets = 2 + 8 = 10 bytes.
        assert_eq!(entries[0].metadata().len(), 10);
        // doc_id round-trips through the value-side-offset boundary resolution.
        assert_eq!(entries[0].doc_id().unwrap(), doc_id);
    }

    #[test]
    fn compound_from_pair_resolves_boundaries() {
        // A string + numeric compound entry must round-trip through `from_pair`'s
        // multi-component offset resolution.
        let doc = bson::rawdoc! { "_id": "d1", "status": "active", "created_at": 20i64 };
        let doc_id = str_id("d1");
        let identity = compound_identity(&["status", "created_at"]);
        let indexes = vec![identity];

        let entries = IndexRecord::from_document("orders", &indexes, &doc, &doc_id, None).unwrap();
        let (key, meta) = entries.into_iter().next().unwrap().into_parts();

        let parsed = IndexRecord::from_pair(key, meta).unwrap();
        assert_eq!(parsed.doc_id().unwrap(), doc_id);
    }

    /// The per-component `(type byte, key bytes)` of a document's single
    /// compound entry on `fields`.
    fn compound_components(doc: &RawDocument, fields: &[&str]) -> Vec<(u8, Vec<u8>)> {
        let doc_id = str_id("d1");
        let indexes = vec![compound_identity(fields)];
        let entries = IndexRecord::from_document("k", &indexes, doc, &doc_id, None).unwrap();
        assert_eq!(entries.len(), 1, "exactly one compound entry: {doc:?}");
        let entry = &entries[0];
        let n = fields.len();
        let meta = entry.metadata();
        let mut start = 0usize;
        let mut out = Vec::new();
        for k in 0..n {
            let at = n + 4 * k;
            let end = u32::from_le_bytes(meta[at..at + 4].try_into().unwrap()) as usize;
            out.push((meta[k], entry.value_bytes()[start..end].to_vec()));
            start = end;
        }
        // The doc id still decodes after the markers.
        assert_eq!(entry.doc_id().unwrap(), doc_id);
        out
    }

    #[test]
    fn compound_missing_null_and_nonscalar_components_get_markers() {
        let undefined = (ElementType::Undefined as u8, UNDEFINED_KEY.to_vec());
        let null = (ElementType::Null as u8, NULL_KEY.to_vec());
        let cases: Vec<(bson::RawDocumentBuf, (u8, Vec<u8>))> = vec![
            (bson::rawdoc! { "_id": "d1", "v": 1 }, undefined.clone()),
            (
                bson::rawdoc! { "_id": "d1", "v": 1, "g": bson::RawBson::Null },
                null,
            ),
            (
                bson::rawdoc! { "_id": "d1", "v": 1, "g": [5] },
                undefined.clone(),
            ),
            (
                bson::rawdoc! { "_id": "d1", "v": 1, "g": [] },
                undefined.clone(),
            ),
            (
                bson::rawdoc! { "_id": "d1", "v": 1, "g": { "x": 1 } },
                undefined.clone(),
            ),
            (
                bson::rawdoc! { "_id": "d1", "v": 1, "g": f64::NAN },
                undefined,
            ),
        ];
        let one = BsonValue::from_bson(&bson::Bson::Int32(1))
            .unwrap()
            .into_index_value()
            .unwrap();
        let one = (ElementType::Int32 as u8, one.bytes.to_vec());
        for (doc, marker) in cases {
            // The marker sits in whichever position the component has.
            assert_eq!(
                compound_components(&doc, &["v", "g"]),
                vec![one.clone(), marker.clone()],
                "{doc:?}"
            );
            assert_eq!(
                compound_components(&doc, &["g", "v"]),
                vec![marker, one.clone()],
                "{doc:?}"
            );
        }
    }

    #[test]
    fn compound_entry_for_document_missing_every_component() {
        let doc = bson::rawdoc! { "_id": "d1" };
        let undefined = (ElementType::Undefined as u8, UNDEFINED_KEY.to_vec());
        assert_eq!(
            compound_components(&doc, &["a", "b.c"]),
            vec![undefined.clone(), undefined]
        );
    }

    #[test]
    fn markers_sort_below_every_numeric_key() {
        let lowest = super::super::numeric_key::encode_index_f64(f64::NEG_INFINITY).unwrap();
        // Whatever follows a marker (another component, or a doc id), it stays
        // below the lowest number.
        for marker in [UNDEFINED_KEY, NULL_KEY] {
            let mut followed = marker.to_vec();
            followed.extend_from_slice(&[0xFF; 8]);
            assert!(followed.as_slice() < lowest.as_slice());
        }
        assert!(UNDEFINED_KEY < NULL_KEY);
    }

    /// The `u` key value (the part after the field) `doc` gets in a unique
    /// index on `fields`, or `None` when it claims no slot.
    fn unique_value(doc: &RawDocument, fields: &[&str], sparse: bool) -> Option<Vec<u8>> {
        let identity = compound_identity(fields);
        let sparse_paths = if sparse {
            vec![identity.clone()]
        } else {
            Vec::new()
        };
        let entries = unique_entries_from_document(
            "c",
            std::slice::from_ref(&identity),
            &sparse_paths,
            doc,
            &str_id("d1"),
        )
        .unwrap();
        assert!(entries.len() <= 1);
        entries.into_iter().next().map(|(key, _)| {
            let (_, field, value) = Key::decode_unique_index(&key).unwrap();
            assert_eq!(field, identity);
            value.to_vec()
        })
    }

    #[test]
    fn unique_numbers_collapse_across_types_and_zero_sign() {
        for fields in [&["v"][..], &["v", "g"][..]] {
            let one = |v: bson::RawBson| {
                unique_value(
                    &bson::rawdoc! { "_id": "d1", "v": v, "g": "x" },
                    fields,
                    false,
                )
                .unwrap()
            };
            let int = one(bson::RawBson::Int32(5));
            assert_eq!(int, one(bson::RawBson::Int64(5)), "{fields:?}");
            assert_eq!(int, one(bson::RawBson::Double(5.0)), "{fields:?}");
            assert_eq!(
                one(bson::RawBson::Double(-0.0)),
                one(bson::RawBson::Int32(0)),
                "{fields:?}"
            );
            assert_ne!(int, one(bson::RawBson::Double(5.5)), "{fields:?}");
            // Other types keep their tag: the string "5" is not the number 5.
            assert_ne!(int, one(bson::RawBson::String("5".into())), "{fields:?}");
            assert_eq!(int[0], UNIQUE_NUMBER_TAG as u8);
        }
    }

    #[test]
    fn unique_missing_and_null_share_the_null_slot() {
        // The null block: the tag and a zero length.
        let null = vec![ElementType::Null as u8, 0, 0, 0, 0];
        let missing = bson::rawdoc! { "_id": "d1" };
        let explicit = bson::rawdoc! { "_id": "d1", "v": bson::RawBson::Null };
        // A path through a scalar or `null` names nothing: missing too.
        let through_scalar = bson::rawdoc! { "_id": "d1", "a": 5 };
        let through_null = bson::rawdoc! { "_id": "d1", "a": bson::RawBson::Null };
        assert_eq!(unique_value(&missing, &["v"], false), Some(null.clone()));
        assert_eq!(unique_value(&explicit, &["v"], false), Some(null.clone()));
        assert_eq!(
            unique_value(&through_scalar, &["a.b"], false),
            Some(null.clone())
        );
        assert_eq!(
            unique_value(&through_null, &["a.b"], false),
            Some(null.clone())
        );
        // Sparse skips only a missing field; an explicit null still counts.
        assert_eq!(unique_value(&missing, &["v"], true), None);
        assert_eq!(unique_value(&through_scalar, &["a.b"], true), None);
        assert_eq!(unique_value(&explicit, &["v"], true), Some(null));
    }

    #[test]
    fn unique_compound_missing_component_counts_as_null() {
        let fields = ["v", "g"];
        let only_v = bson::rawdoc! { "_id": "d1", "v": 1 };
        let null_g = bson::rawdoc! { "_id": "d1", "v": 1, "g": bson::RawBson::Null };
        let neither = bson::rawdoc! { "_id": "d1" };
        let null_both =
            bson::rawdoc! { "_id": "d1", "v": bson::RawBson::Null, "g": bson::RawBson::Null };
        for sparse in [false, true] {
            let key = unique_value(&only_v, &fields, sparse).unwrap();
            assert_eq!(key, unique_value(&null_g, &fields, sparse).unwrap());
            assert!(
                key.ends_with(&[ElementType::Null as u8, 0, 0, 0, 0]),
                "{key:?}"
            );
            assert_ne!(
                key,
                unique_value(&bson::rawdoc! { "_id": "d1", "v": 2 }, &fields, sparse).unwrap()
            );
            assert!(unique_value(&null_both, &fields, sparse).is_some());
        }
        // Missing every component: the null slot, or nothing when sparse.
        assert_eq!(
            unique_value(&neither, &fields, false),
            unique_value(&null_both, &fields, false)
        );
        assert_eq!(unique_value(&neither, &fields, true), None);
    }

    #[test]
    fn unique_arrays_subdocuments_and_nan_claim_no_slot() {
        let docs = [
            bson::rawdoc! { "_id": "d1", "v": [1], "g": 1 },
            bson::rawdoc! { "_id": "d1", "v": [], "g": 1 },
            bson::rawdoc! { "_id": "d1", "v": { "x": 1 }, "g": 1 },
            bson::rawdoc! { "_id": "d1", "v": f64::NAN, "g": 1 },
            bson::rawdoc! { "_id": "d1", "v": bson::Decimal128::from_bytes([0; 16]), "g": 1 },
        ];
        for doc in &docs {
            for sparse in [false, true] {
                assert_eq!(unique_value(doc, &["v"], sparse), None, "{doc:?}");
                assert_eq!(unique_value(doc, &["g", "v"], sparse), None, "{doc:?}");
            }
        }
        // A path through an array is not followed (multikey unique is #40).
        let through_array = bson::rawdoc! { "_id": "d1", "a": [{ "b": 1 }] };
        assert_eq!(unique_value(&through_array, &["a.b"], false), None);
        // A nested scalar is keyed.
        let nested = bson::rawdoc! { "_id": "d1", "a": { "b": 1 } };
        assert_eq!(
            unique_value(&nested, &["a.b"], false),
            unique_value(&bson::rawdoc! { "_id": "d1", "v": 1.0 }, &["v"], false)
        );
    }

    #[test]
    fn unique_strings_holding_type_bytes_dont_collide() {
        // The pair from #115: both used to key as `[2]a[2]b[2]c`.
        let fields = ["x", "y"];
        let a = bson::rawdoc! { "_id": "d1", "x": "a", "y": "b\u{2}c" };
        let b = bson::rawdoc! { "_id": "d1", "x": "a\u{2}b", "y": "c" };
        for sparse in [false, true] {
            let key_a = unique_value(&a, &fields, sparse).unwrap();
            let key_b = unique_value(&b, &fields, sparse).unwrap();
            assert_ne!(key_a, key_b);
            let mut expected = vec![ElementType::String as u8, 0, 0, 0, 1, b'a'];
            expected.extend_from_slice(&[ElementType::String as u8, 0, 0, 0, 3, b'b', 2, b'c']);
            assert_eq!(key_a, expected);
        }
    }

    #[test]
    fn unique_compound_keys_are_distinct_across_component_types() {
        // One value of every keyable type, several of them strings holding
        // type bytes or other values' key bytes, all distinct under equality.
        let number = f64::from_bits(!u64::from_be_bytes(*b"?AAAAAA\n"));
        let values: Vec<bson::RawBson> = vec![
            bson::RawBson::String("a".into()),
            bson::RawBson::String("a\u{2}".into()),
            bson::RawBson::String("a\u{1}?AAAAAA".into()),
            bson::RawBson::String("a\n".into()),
            bson::RawBson::String(String::new()),
            bson::RawBson::Double(number),
            bson::RawBson::Int32(5),
            bson::RawBson::Boolean(true),
            bson::RawBson::Null,
            bson::RawBson::ObjectId(bson::oid::ObjectId::from_bytes([2; 12])),
            bson::RawBson::DateTime(bson::DateTime::from_millis(5)),
        ];
        for sparse in [false, true] {
            let mut keys = std::collections::HashSet::new();
            for x in &values {
                for y in &values {
                    let doc = bson::rawdoc! { "_id": "d1", "x": x.clone(), "y": y.clone() };
                    let key = unique_value(&doc, &["x", "y"], sparse).unwrap();
                    // The key splits back into the two components.
                    let parts = decode_unique_components(&key).unwrap();
                    assert_eq!(parts.len(), 2, "{x:?} {y:?}");
                    assert!(keys.insert(key), "{x:?} {y:?} collides");
                }
            }
            assert_eq!(keys.len(), values.len() * values.len());
        }
    }

    #[test]
    fn decode_unique_components_round_trips_and_rejects_malformed() {
        let doc = bson::rawdoc! { "_id": "d1", "x": "a\u{2}b", "y": 5 };
        let key = unique_value(&doc, &["x", "y"], false).unwrap();
        let parts = decode_unique_components(&key).unwrap();
        assert_eq!(parts[0].to_string(), "a\u{2}b");
        assert_eq!(parts[1].to_string(), "5");
        let missing = unique_value(&bson::rawdoc! { "_id": "d1" }, &["x"], false).unwrap();
        let parts = decode_unique_components(&missing).unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].to_string(), "null");
        // A truncated length, a length past the end, an unknown tag.
        assert!(decode_unique_components(&key[..3]).is_none());
        assert!(decode_unique_components(&key[..key.len() - 1]).is_none());
        assert!(decode_unique_components(&[0x99, 0, 0, 0, 0]).is_none());
        assert_eq!(decode_unique_components(&[]).map(|p| p.len()), Some(0));
    }

    #[test]
    fn compound_two_strings_round_trip() {
        // Two variable-width components: both value-side end-offsets must resolve.
        let doc = bson::rawdoc! { "_id": "d1", "a": "hello", "b": "world" };
        let doc_id = str_id("d1");
        let indexes = vec![compound_identity(&["a", "b"])];

        let entries = IndexRecord::from_document("k", &indexes, &doc, &doc_id, None).unwrap();
        let (key, meta) = entries.into_iter().next().unwrap().into_parts();
        let parsed = IndexRecord::from_pair(key, meta).unwrap();
        assert_eq!(parsed.doc_id().unwrap(), doc_id);
        // 2 type bytes + 2 u32 end-offsets = 10 bytes.
        assert_eq!(parsed.metadata().len(), 10);
    }

    #[test]
    fn compound_with_ttl_resolves_doc_id() {
        // TTL follows the per-component type bytes AND the value-side end-offsets;
        // the doc_id boundary must still resolve, and expiry must read the right
        // offset.
        let doc = bson::rawdoc! { "_id": "d1", "status": "active", "created_at": 20i64, "ttl": bson::DateTime::from_millis(1_000) };
        let doc_id = str_id("d1");
        let indexes = vec![compound_identity(&["status", "created_at"])];

        let entries =
            IndexRecord::from_document("orders", &indexes, &doc, &doc_id, Some(1_000)).unwrap();
        let entry = entries.into_iter().next().unwrap();
        // 2 type bytes + 2 u32 end-offsets (8) + 8 TTL bytes = 18 bytes.
        assert_eq!(entry.metadata().len(), 18);
        assert!(entry.is_expired(2_000));
        assert!(!entry.is_expired(500));
        let (key, meta) = entry.into_parts();
        let parsed = IndexRecord::from_pair(key, meta).unwrap();
        assert_eq!(parsed.doc_id().unwrap(), doc_id);
    }

    #[test]
    fn unique_compound_concatenates_components() {
        let doc = bson::rawdoc! { "_id": "d1", "org_id": "acme", "email": "x@test.com" };
        let doc_id = str_id("d1");
        let identity = compound_identity(&["org_id", "email"]);

        let entries =
            unique_entries_from_document("members", &[identity], &[], &doc, &doc_id).unwrap();
        assert_eq!(entries.len(), 1);
        // The value stores the owning doc_id.
        let (_, value) = &entries[0];
        let (parsed_id, _) = BsonValue::parse_length_prefixed(value).unwrap();
        assert_eq!(parsed_id, doc_id);
    }

    #[test]
    fn unique_compound_distinct_combinations_distinct_keys() {
        let doc_id = str_id("d1");
        let identity = compound_identity(&["org_id", "email"]);

        let same_email_diff_org_a =
            bson::rawdoc! { "_id": "d1", "org_id": "acme", "email": "x@t.com" };
        let same_email_diff_org_b =
            bson::rawdoc! { "_id": "d1", "org_id": "globex", "email": "x@t.com" };

        let a = unique_entries_from_document(
            "members",
            std::slice::from_ref(&identity),
            &[],
            &same_email_diff_org_a,
            &doc_id,
        )
        .unwrap();
        let b = unique_entries_from_document(
            "members",
            &[identity],
            &[],
            &same_email_diff_org_b,
            &doc_id,
        )
        .unwrap();
        // Same email but different org → different unique keys (allowed).
        assert_ne!(a[0].0, b[0].0);
    }

    #[test]
    fn array_markers_only_for_array_values_on_single_field_paths() {
        let doc_id = BsonValue::from_raw_bson_ref(bson::RawBsonRef::String("d1")).unwrap();
        let doc = bson::rawdoc! {
            "_id": "d1",
            "s": "scalar",
            "a": ["x", 1],
            "e": [],
            "n": null,
            "o": { "a": [1] },
        };
        let paths: Vec<String> = ["s", "a", "e", "n", "missing", "o.a", "a.[]", "a\u{1}s"]
            .iter()
            .map(|p| p.to_string())
            .collect();
        let markers = array_markers_from_document("c", &paths, &doc, &doc_id).unwrap();
        let fields: Vec<&str> = markers
            .iter()
            .map(|k| Key::decode_array_marker(k).unwrap().1)
            .collect();
        assert_eq!(fields, vec!["a", "e", "o.a"]);
        assert!(tracks_array_values("a.b"));
        assert!(!tracks_array_values("a.[]"));
        assert!(!tracks_array_values("a\u{1}b"));
    }

    /// The pre-fusion `from_document`, verbatim: every non-compound path
    /// through `extract_all`. The reference the fused walk must match.
    fn from_document_reference(
        collection: &str,
        indexes: &[String],
        doc: &RawDocument,
        doc_id: &BsonValue<'_>,
        ttl_millis: Option<i64>,
    ) -> Vec<IndexRecord> {
        let mut entries = Vec::new();
        for field in indexes {
            if field.as_bytes().contains(&key::FIELD_SEP) {
                let values = compound_entry_values(field, doc);
                entries.push(
                    IndexRecord::encode_compound(collection, field, doc_id, &values, ttl_millis)
                        .unwrap(),
                );
                continue;
            }
            for val in bson_value::extract_all(doc, field) {
                if let Some(val) = val.into_index_value() {
                    entries.push(
                        IndexRecord::encode(collection, field, doc_id, &val, ttl_millis).unwrap(),
                    );
                }
            }
        }
        entries
    }

    /// The single walk the write path uses yields exactly the index entries of
    /// the old `extract_all`-based walk and the markers of
    /// `array_markers_from_document`; `from_document` is unchanged too.
    #[test]
    fn from_document_with_markers_matches_the_two_walks() {
        let doc_id = BsonValue::from_raw_bson_ref(bson::RawBsonRef::String("d1")).unwrap();
        let paths: Vec<String> = [
            "s", "n", "i", "nan", "a", "e", "null", "missing", "o.a", "o.s", "a.[]", "ts",
            "s\u{1}n", "ts",
        ]
        .iter()
        .map(|p| p.to_string())
        .collect();
        let docs = [
            bson::rawdoc! {
                "_id": "d1", "s": "x", "n": 2.5, "i": 7_i64, "nan": f64::NAN,
                "a": ["x", 1], "e": [], "null": null, "o": { "a": [1], "s": "y" },
                "ts": [bson::DateTime::from_millis(1)],
            },
            bson::rawdoc! { "_id": "d1", "s": "only", "a": "scalar", "ts": 5 },
            bson::rawdoc! { "_id": "d1" },
        ];
        for doc in &docs {
            for ttl in [None, Some(1_000)] {
                let (entries, markers) =
                    IndexRecord::from_document_with_markers("c", &paths, doc, &doc_id, ttl)
                        .unwrap();
                let expected = from_document_reference("c", &paths, doc, &doc_id, ttl);
                let pairs = |v: &[IndexRecord]| -> Vec<(Vec<u8>, Vec<u8>)> {
                    v.iter()
                        .map(|e| (e.key_bytes().to_vec(), e.metadata().to_vec()))
                        .collect()
                };
                assert_eq!(pairs(&entries), pairs(&expected), "{doc:?}");
                assert_eq!(
                    pairs(&IndexRecord::from_document("c", &paths, doc, &doc_id, ttl).unwrap()),
                    pairs(&expected),
                    "{doc:?}"
                );
                assert_eq!(
                    markers,
                    array_markers_from_document("c", &paths, doc, &doc_id).unwrap(),
                    "{doc:?}"
                );
            }
        }
        // The duplicated `ts` path yields its marker once.
        let (_, markers) =
            IndexRecord::from_document_with_markers("c", &paths, &docs[0], &doc_id, None).unwrap();
        let fields: Vec<&str> = markers
            .iter()
            .map(|k| Key::decode_array_marker(k).unwrap().1)
            .collect();
        assert_eq!(fields, vec!["a", "e", "o.a", "ts"]);
    }
}
