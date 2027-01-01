use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::Bound;

use bson::raw::{RawBsonRef, RawDocument, RawDocumentBuf};
use bson::spec::ElementType;
use slate_rawbson::other_equal_ids;
use slate_store::{Store, StoreError, Transaction};

use crate::encoding::bson_value::{BsonValue, encode_f64_sortable};
use crate::encoding::index_record::{decode_unique_components, is_index_expired};
use crate::encoding::{IndexRecord, Key, KeyPrefix, Record};
use crate::error::{EncodingError, EngineError};
use crate::index_sync::{IndexChanges, IndexDiff};
use crate::traits::{
    CollectionHandle, CompoundRange, CompoundTail, EngineTransaction, IndexCursor, IndexEntry,
    IndexRange, VectorScanEntry,
};
use crate::validate::validate_raw_document;
use crate::vector::{
    VectorDataType, decode_vector_entry, encode_vector_entry, is_vector_entry_expired, pack_vector,
};

/// A short name for a Bson value the index cannot encode as a key (the
/// `_ => None` arm of [`BsonValue::from_bson`]) — for the `UnscannableBound`
/// error message.
fn unscannable_bson_type(value: &bson::Bson) -> &'static str {
    use bson::Bson;
    match value {
        Bson::Null => "null",
        Bson::Undefined => "undefined",
        Bson::Array(_) => "array",
        Bson::Document(_) => "object",
        Bson::Binary(_) => "binary",
        Bson::Decimal128(_) => "decimal128",
        _ => "non-scalar",
    }
}

/// How an `Eq` recheck constrains a candidate entry's type tag.
enum ExactTag {
    /// Non-numeric `Eq`: the tag must equal this exact type — distinct types can
    /// share sortable bytes, so the tag disambiguates.
    Exact(ElementType),
    /// Numeric `Eq`: the f64 key collapses Int32/Int64/Double, so any numeric tag
    /// matches — but a byte-coincident `DateTime` (also an 8-byte value) must
    /// not, since `compare_bson` treats number vs DateTime as incomparable.
    Numeric,
}

/// What an index scan resolves to: the byte range to seek (a `(Bound, Bound)`
/// pair that `scan_range` consumes as `RangeBounds<Vec<u8>>`), the per-entry
/// `Eq` exact-match, and the field-prefix length for decoding entries.
struct ResolvedScan {
    range: (Bound<Vec<u8>>, Bound<Vec<u8>>),
    /// `Eq` exact-match: the value bytes plus a type-tag constraint. `None` for
    /// `Range`/`Full` (a `Range` is a conservative superset the executor refines).
    exact: Option<(ExactTag, Vec<u8>)>,
    field_prefix_len: usize,
}

/// Turn an [`IndexRange`] into a byte range over a field's index keyspace.
///
/// `Eq(v)` seeks the value's prefix range and carries an exact-match — a byte
/// range can't reject same-bytes-different-type or longer prefix-sharing values
/// (the type isn't in the key). A `Range` becomes a *conservative superset*: it
/// seeks to the lower bound (no over-scan) and stops just past the upper,
/// ignoring inclusivity — the executor's coercing `compare_bson` recheck applies
/// the exact bounds (and cross-type) over whatever we yield. A bound the sparse
/// index can't encode (null / non-scalar) is a contract violation → error. A NaN
/// bound matches nothing → `Ok(None)`, an empty scan (see [`encode_index_value`]).
fn resolve_index_scan(
    collection: &str,
    field: &str,
    range: IndexRange<'_>,
) -> Result<Option<ResolvedScan>, EngineError> {
    let field_prefix =
        KeyPrefix::IndexField(Cow::Borrowed(collection), Cow::Borrowed(field)).encode();
    let field_prefix_len = field_prefix.len();

    // The key at which a value's entries begin: `i\0coll\0field\0` + value bytes.
    let value_key = |value: &[u8]| {
        KeyPrefix::IndexValue(Cow::Borrowed(collection), Cow::Borrowed(field), value).encode()
    };
    // Exclusive upper covering everything sharing `start` as a prefix (one value's
    // entries, or the whole field). `Unbounded` when `start` is all `0xFF`.
    let upper_after = |start: &[u8]| match increment_key(start) {
        Some(end) => Bound::Excluded(end),
        None => Bound::Unbounded,
    };

    let (range, exact) = match range {
        IndexRange::Full => {
            // Compute the exclusive upper from a borrow, then move `field_prefix`
            // into the lower bound — no clone.
            let end = upper_after(&field_prefix);
            ((Bound::Included(field_prefix), end), None)
        }
        IndexRange::Eq(value) => {
            let Some(bv) = encode_index_value(value, field)? else {
                return Ok(None);
            };
            // A numeric Eq accepts any numeric tag (the f64 key already collapses
            // Int32/Int64/Double); a non-numeric Eq must match its exact tag.
            let exact_tag = if is_numeric_tag(bv.tag) {
                ExactTag::Numeric
            } else {
                ExactTag::Exact(bv.tag)
            };
            let value_bytes = bv.bytes.into_owned();
            let start = value_key(&value_bytes);
            let end = upper_after(&start);
            (
                (Bound::Included(start), end),
                Some((exact_tag, value_bytes)),
            )
        }
        IndexRange::Range { lower, upper } => {
            // Encode both bounds before deciding anything, so an unencodable one
            // errors even when the other is NaN.
            let lower = encode_bound(lower, field)?;
            let upper = encode_bound(upper, field)?;
            let (Some(lower), Some(upper)) = (lower, upper) else {
                return Ok(None);
            };
            // Resolve the upper first (a borrow of `field_prefix` when unbounded)
            // so the unbounded-lower case can *move* `field_prefix` into the lower
            // bound rather than clone it.
            let hi = match upper {
                // A single-field value is followed by the doc id.
                Some(v) => range_upper(&field_prefix, &v, true),
                None => upper_after(&field_prefix),
            };
            let lo = match lower {
                Some(v) => Bound::Included(value_key(v.bytes.as_ref())),
                None => Bound::Included(field_prefix),
            };
            ((lo, hi), None)
        }
        IndexRange::Prefix(prefix) => {
            // A string's index value is its raw UTF-8 bytes (no length prefix in
            // the value portion of the key), so the prefix bytes seek straight in:
            // every entry whose key continues `i\0coll\0field\0{prefix}…` shares
            // the prefix. `upper_after` stops just past them (the final prefix byte
            // + 1 — never a carry, as no UTF-8 byte is 0xFF). No exact-match: every
            // prefix-sharing value is a wanted candidate; the executor's residual
            // recheck drops cross-type byte coincidences. Empty prefixes never
            // reach here — the planner keeps those a full scan.
            let start = value_key(prefix.as_bytes());
            let end = upper_after(&start);
            ((Bound::Included(start), end), None)
        }
    };

    Ok(Some(ResolvedScan {
        range,
        exact,
        field_prefix_len,
    }))
}

/// Encode one optional range bound (inclusivity dropped: byte ranges ignore it).
/// The outer `Option` is `None` when the bound is NaN, so the range matches
/// nothing; the inner one is `None` when the side is unbounded.
fn encode_bound(
    bound: Option<(&bson::Bson, bool)>,
    field: &str,
) -> Result<Option<Option<BsonValue<'static>>>, EngineError> {
    match bound {
        None => Ok(Some(None)),
        Some((v, _incl)) => Ok(encode_index_value(v, field)?.map(Some)),
    }
}

/// What a compound index scan resolves to: the byte range to seek and the
/// field-prefix length for decoding entries. Unlike the single-field
/// [`ResolvedScan`], no per-entry exact-match is computed here — the executor
/// rechecks the leading equalities (and the trailing range) exactly, since a
/// variable-width leading component's byte prefix is a conservative superset.
struct ResolvedCompoundScan {
    range: (Bound<Vec<u8>>, Bound<Vec<u8>>),
    field_prefix_len: usize,
    type_byte_count: usize,
}

/// Turn a [`CompoundRange`] into a byte range over a compound index's keyspace.
///
/// The lower bound concatenates the equality-prefix value bytes onto the field
/// prefix, plus the tail's lower bound; the upper bound is the exclusive
/// successor of that prefix, narrowed by the tail's upper bound. Inclusivity is
/// ignored at the byte level (the executor's recheck applies exact bounds), so
/// this is a conservative superset — exactly the single-field `Range` contract,
/// lifted to the compound prefix. As there, a null / non-scalar value errors and
/// a NaN one (in the equality prefix or the tail) matches nothing → `Ok(None)`.
fn resolve_compound_scan(
    collection: &str,
    field: &str,
    range: CompoundRange<'_>,
) -> Result<Option<ResolvedCompoundScan>, EngineError> {
    let field_prefix =
        KeyPrefix::IndexField(Cow::Borrowed(collection), Cow::Borrowed(field)).encode();
    let field_prefix_len = field_prefix.len();
    let type_byte_count = field.as_bytes().iter().filter(|&&b| b == 0x01).count() + 1;

    // Encode every value before building any key, so an unencodable value errors
    // even when another one is NaN.
    let mut eq_values = Vec::with_capacity(range.eq_prefix.len());
    for value in range.eq_prefix {
        eq_values.push(encode_index_value(value, field)?);
    }
    let tail = match range.tail {
        CompoundTail::Unbounded => ResolvedTail::Unbounded,
        CompoundTail::Eq(value) => ResolvedTail::Eq(encode_index_value(value, field)?),
        CompoundTail::Range { lower, upper } => ResolvedTail::Range {
            lower: encode_bound(lower, field)?,
            upper: encode_bound(upper, field)?,
        },
    };
    let eq_count = eq_values.len();

    // Common prefix: field prefix + the equality components' value bytes.
    let mut prefix = field_prefix;
    for value in eq_values {
        let Some(value) = value else {
            return Ok(None);
        };
        prefix.extend_from_slice(value.bytes.as_ref());
    }

    let upper_after = |start: &[u8]| match increment_key(start) {
        Some(end) => Bound::Excluded(end),
        None => Bound::Unbounded,
    };

    let (lo, hi) = match tail {
        ResolvedTail::Unbounded => {
            let end = upper_after(&prefix);
            (Bound::Included(prefix), end)
        }
        ResolvedTail::Eq(None)
        | ResolvedTail::Range { lower: None, .. }
        | ResolvedTail::Range { upper: None, .. } => return Ok(None),
        ResolvedTail::Eq(Some(value)) => {
            let mut lower = prefix;
            lower.extend_from_slice(value.bytes.as_ref());
            let end = upper_after(&lower);
            (Bound::Included(lower), end)
        }
        ResolvedTail::Range {
            lower: Some(lower),
            upper: Some(upper),
        } => {
            // Upper first so the unbounded-lower case can move `prefix`.
            let mut numeric_upper = false;
            let hi = match upper {
                Some(upper) => {
                    // The ranged component is followed by the doc id only when it
                    // is the last one; otherwise the next component's bytes follow.
                    let last = eq_count + 1 == type_byte_count;
                    numeric_upper = is_numeric_tag(upper.tag);
                    range_upper(&prefix, &upper, last)
                }
                None => upper_after(&prefix),
            };
            let lo = match lower {
                Some(v) => {
                    let mut key = prefix;
                    key.extend_from_slice(v.bytes.as_ref());
                    Bound::Included(key)
                }
                // A numeric `<` / `<=` can only match numbers, and every numeric
                // key is at least `-inf`'s. Starting there skips the null and
                // undefined markers, which sort below it (`UNDEFINED_KEY`).
                None if numeric_upper => {
                    let mut key = prefix;
                    key.extend_from_slice(&encode_f64_sortable(f64::NEG_INFINITY));
                    Bound::Included(key)
                }
                None => Bound::Included(prefix),
            };
            (lo, hi)
        }
    };

    Ok(Some(ResolvedCompoundScan {
        range: (lo, hi),
        field_prefix_len,
        type_byte_count,
    }))
}

/// A [`CompoundTail`] with its values encoded ([`encode_index_value`] /
/// [`encode_bound`]): a `None` value is a NaN, which makes the scan empty.
enum ResolvedTail {
    Unbounded,
    Eq(Option<BsonValue<'static>>),
    Range {
        lower: Option<Option<BsonValue<'static>>>,
        upper: Option<Option<BsonValue<'static>>>,
    },
}

/// Encode a query bound as index-key bytes. Shared by `Eq` and `Range`
/// resolution, single-field and compound.
///
/// - `Ok(Some(_))`: the bound's key. Numerics are projected onto the f64 index
///   key so the seek matches stored entries (the write path does the same);
///   non-numerics pass through.
/// - `Ok(None)`: the bound is NaN. NaN has no key, and no value compares equal
///   to, below or above it (`WHERE` treats it as incomparable), so a scan bounded
///   by it matches nothing. The caller scans an empty range: an index must never
///   change a query's result, and the same query without an index returns no
///   rows (#69).
/// - `Err(UnscannableBound)`: null or a non-scalar value, which the sparse index
///   can't hold — a contract violation (the planner never sends one).
fn encode_index_value(
    value: &bson::Bson,
    field: &str,
) -> Result<Option<BsonValue<'static>>, EngineError> {
    let encoded = BsonValue::from_bson(value).ok_or_else(|| EngineError::UnscannableBound {
        field: field.to_string(),
        value_type: unscannable_bson_type(value),
    })?;
    // `into_index_value` drops only NaN (every other value has a key).
    Ok(encoded.into_index_value())
}

/// The highest type tag a doc id can carry (`BsonValue::from_raw_bson_ref`
/// accepts ObjectId, String, Int32, Int64, Double, DateTime and Boolean). An
/// index key puts the doc id's tag byte straight after the last component's
/// value bytes.
const MAX_DOC_ID_TAG: u8 = ElementType::Int64 as u8;

/// Exclusive upper bound for a range scan whose upper value `upper` sits right
/// after `prefix` (the field prefix plus any equality components). `last` says
/// whether `upper`'s component is the index's last, so that the doc id follows
/// it, rather than another component's bytes.
///
/// Fixed-width values just stop past `prefix ++ upper`. A string is stored as
/// its raw bytes with no terminator, so a stored string `s` that is a proper
/// prefix of `upper` (and so sorts below it) is followed by whatever comes
/// next, which can sort past `prefix ++ upper`: `"a"` then a string id's tag
/// `0x02` is `a\x02…`, above the `< "a\0"` bound. The bound must cover every
/// such entry:
/// - last component: what follows is a doc-id tag, at most
///   [`MAX_DOC_ID_TAG`]. Cut `upper` at its first byte that a tag can exceed
///   and stop just past the tag range there. Ordinary text (no bytes that low)
///   keeps the tight bound.
/// - otherwise: the next component can start with any byte, so only the end of
///   `prefix` is safe.
///
/// The executor rechecks every candidate, so a wider range costs work only.
fn range_upper(prefix: &[u8], upper: &BsonValue<'_>, last: bool) -> Bound<Vec<u8>> {
    let after = |key: &[u8]| match increment_key(key) {
        Some(end) => Bound::Excluded(end),
        None => Bound::Unbounded,
    };
    let bytes: &[u8] = &upper.bytes;
    if upper.tag != ElementType::String {
        let mut key = Vec::with_capacity(prefix.len() + bytes.len());
        key.extend_from_slice(prefix);
        key.extend_from_slice(bytes);
        return after(&key);
    }
    if !last {
        return after(prefix);
    }
    let mut key = Vec::with_capacity(prefix.len() + bytes.len() + 1);
    key.extend_from_slice(prefix);
    match bytes.iter().position(|&b| b <= MAX_DOC_ID_TAG) {
        Some(cut) => {
            key.extend_from_slice(&bytes[..cut]);
            key.push(MAX_DOC_ID_TAG + 1);
            Bound::Excluded(key)
        }
        None => {
            key.extend_from_slice(bytes);
            after(&key)
        }
    }
}

/// Whether `tag` is one of the numeric types unified onto the f64 index key.
fn is_numeric_tag(tag: ElementType) -> bool {
    matches!(
        tag,
        ElementType::Int32 | ElementType::Int64 | ElementType::Double
    )
}

/// Decode one raw store entry into an `IndexEntry`, applying the single-field
/// scan's per-entry filter: expiry first (the common drop), then the `Eq`
/// exact-match (a byte range can't reject same-bytes-different-type or longer
/// prefix-sharing values). `Ok(None)` ⇒ skip (expired / non-match), `Ok(Some)`
/// ⇒ keep, `Err` ⇒ malformed key. Shared by `scan_index` and the seekable
/// [`KvIndexCursor`] so both honour the identical contract.
fn filter_entry(
    key: Vec<u8>,
    metadata: Vec<u8>,
    field_prefix_len: usize,
    exact: &Option<(ExactTag, Vec<u8>)>,
    ttl: i64,
) -> Result<Option<IndexEntry>, EngineError> {
    // Single-field scan: one component (n = 1).
    let Some(entry) = IndexEntry::from_raw(key, metadata, field_prefix_len, 1) else {
        return Err(EngineError::InvalidKey("invalid index key".into()));
    };
    if entry.is_expired(ttl) {
        return Ok(None);
    }
    if let Some((want_tag, want_bytes)) = exact {
        let tag_ok = match want_tag {
            ExactTag::Exact(t) => entry.element_type() == Some(*t),
            ExactTag::Numeric => entry.element_type().is_some_and(is_numeric_tag),
        };
        if entry.value_bytes() != want_bytes.as_slice() || !tag_ok {
            return Ok(None);
        }
    }
    Ok(Some(entry))
}

/// Cheap `next()` steps a galloping [`IndexCursor::seek`] takes before paying one
/// fresh range seek for the residual gap. Keeps the balanced (interleaved) case
/// on sequential advances — a fresh seek costs several× a `next()` on every
/// backend — while still bounding the skewed case to a per-output seek. The spike
/// found `8` a good balance; revisit with the real intersection bench.
const GALLOP_LIMIT: usize = 8;

/// The exclusive successor of a byte key: its last non-`0xFF` byte incremented,
/// trailing `0xFF`s carried. `None` when every byte is `0xFF`.
fn increment_key(key: &[u8]) -> Option<Vec<u8>> {
    let mut upper = key.to_vec();
    for byte in upper.iter_mut().rev() {
        match byte.checked_add(1) {
            Some(b) => {
                *byte = b;
                return Some(upper);
            }
            None => *byte = 0x00,
        }
    }
    None
}

// ── KvTransaction ──────────────────────────────────────────────

pub struct KvTransaction<'a, S: Store + 'a> {
    pub(crate) txn: S::Txn<'a>,
    pub(crate) now_millis: i64,
    /// Per-transaction memoization of resolved collection handles, keyed by
    /// `(cf, name)`. Resolving a handle costs a sys-CF get, an index prefix
    /// scan, and a deserialize; a single query resolves it twice (find meta and
    /// executor node), and a `find_one` loop repeats that per call. Cached
    /// handles are invalidated by the DDL methods that change a collection's
    /// shape (`drop_collection`, `create_index_with_options`, `drop_index`).
    #[allow(clippy::type_complexity)]
    pub(crate) catalog_cache:
        RefCell<HashMap<(String, String), CollectionHandle<<S::Txn<'a> as Transaction>::Cf>>>,
}

// ── Private helpers ─────────────────────────────────────────────

impl<'a, S: Store + 'a> KvTransaction<'a, S> {
    pub(crate) fn extract_pk(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        doc: &RawDocument,
    ) -> Result<BsonValue<'static>, EngineError> {
        match doc.get(handle.pk_path()) {
            Ok(Some(val)) => {
                let bv = BsonValue::from_raw_bson_ref(val)
                    .ok_or_else(|| EngineError::InvalidDocument("unsupported pk type".into()))?;
                Ok(BsonValue {
                    tag: bv.tag,
                    bytes: Cow::Owned(bv.bytes.into_owned()),
                })
            }
            _ => Err(EngineError::InvalidDocument(format!(
                "missing pk field '{}'",
                handle.pk_path()
            ))),
        }
    }

    /// Check `changes`, then write them. The unique-slot check runs before any
    /// write, so a [`EngineError::UniqueViolation`] leaves nothing behind.
    pub(crate) fn apply_index_changes(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        changes: &IndexChanges,
    ) -> Result<(), EngineError> {
        self.check_unique_puts(handle, changes, &[])?;
        self.write_index_changes(handle, changes)
    }

    /// Fail if any unique slot `changes` would take is already owned by a
    /// *different* document — including one whose owner has expired but not
    /// yet been purged (we intentionally fail rather than steal the slot). A
    /// slot already owned by this document is idempotent, and so is one owned by
    /// a document in `replaced`, which this write removes. Two concurrent
    /// inserts of the same value write the same `u` key and collide as a
    /// write-write conflict at commit, so this in-snapshot check need only
    /// catch already-visible duplicates. Reads only.
    fn check_unique_puts(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        changes: &IndexChanges,
        replaced: &[ExpiredRecord],
    ) -> Result<(), EngineError> {
        for (key, value) in &changes.unique_puts {
            if let Some(existing) = self.txn.get(handle.cf(), key)?
                && existing != *value
                && !replaced.iter().any(|r| r.owns_slot(&existing))
            {
                return Err(unique_violation(handle.name(), key, &existing));
            }
        }
        Ok(())
    }

    /// Write `changes`, which [`check_unique_puts`](Self::check_unique_puts)
    /// has already passed.
    fn write_index_changes(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        changes: &IndexChanges,
    ) -> Result<(), EngineError> {
        if !changes.deletes.is_empty() {
            let refs: Vec<&[u8]> = changes.deletes.iter().map(|k| k.as_slice()).collect();
            self.txn.delete_batch(handle.cf(), &refs)?;
        }
        if !changes.puts.is_empty() {
            let refs: Vec<(&[u8], &[u8])> = changes
                .puts
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            self.txn.put_batch(handle.cf(), &refs)?;
        }

        // Unique-index entries. Deletes are blind — a `u` slot is owned by
        // exactly one document, so nothing else can have taken it. The keys a
        // write frees and the keys it takes are disjoint (the diff cancels a
        // key on both sides), so freeing first changes nothing the check saw.
        for key in &changes.unique_deletes {
            self.txn.delete(handle.cf(), key)?;
        }
        for (key, value) in &changes.unique_puts {
            self.txn.put(handle.cf(), key, value)?;
        }
        Ok(())
    }

    /// Everything [`put_nx`](EngineTransaction::put_nx) decides before it
    /// writes: the primary key is free (a live record with the same key, or an
    /// equal number of another type as its key, is a
    /// [`EngineError::DuplicateKey`]) and no unique slot the document needs is
    /// owned by another document (an [`EngineError::UniqueViolation`]).
    /// Reads only.
    fn prepare_put_nx(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        doc: &RawDocument,
    ) -> Result<PreparedPut<'static>, EngineError> {
        let doc_id = self.extract_pk(handle, doc)?;

        validate_raw_document(doc)?;

        let encoded_key = Key::encode_record_key(handle.name(), &doc_id)?;
        let old_data = self.txn.get(handle.cf(), &encoded_key)?;

        if let Some(ref data) = old_data
            && !Record::is_expired(data, self.now_millis)
        {
            return Err(EngineError::DuplicateKey(doc_id.to_string()));
        }
        let replaced = self.expired_equal_ids(handle, &doc_id)?;

        let record = Record::encoder()
            .with_ttl_at_path(handle.ttl_path())
            .encode(doc);

        let changes = IndexDiff::new(&record, &doc_id)
            .with_old_record(old_data.as_deref())
            .with_property_paths(handle.indexes())
            .with_unique_property_paths(handle.unique_indexes(), handle.sparse_indexes())
            .with_property_path(handle.ttl_path())
            .diff(handle.name())?;
        self.check_unique_puts(handle, &changes, &replaced)?;

        Ok(PreparedPut {
            doc_id,
            encoded_key,
            record,
            changes,
            replaced,
        })
    }

    /// Look for records whose id is the same number as `doc_id` in another type.
    /// A live one is a [`EngineError::DuplicateKey`]; expired ones are returned,
    /// for the insert to remove. Reads nothing unless `doc_id` is a number.
    ///
    /// Each key is read for update. The insert doesn't write these keys, so
    /// otherwise two concurrent inserts of `1_i32` and `1_i64` would share no
    /// key, and RocksDB would let both commit.
    fn expired_equal_ids(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        doc_id: &BsonValue<'_>,
    ) -> Result<Vec<ExpiredRecord>, EngineError> {
        let mut expired = Vec::new();
        if !is_numeric_tag(doc_id.tag) {
            return Ok(expired);
        }
        let Some(id) = doc_id.to_raw_bson() else {
            return Ok(expired);
        };
        for other in other_equal_ids(id.as_raw_bson_ref()) {
            let Some(other_id) = BsonValue::from_raw_bson_ref(other) else {
                continue;
            };
            let encoded_key = Key::encode_record_key(handle.name(), &other_id)?;
            let Some(data) = self.txn.get_for_update(handle.cf(), &encoded_key)? else {
                continue;
            };
            if !Record::is_expired(&data, self.now_millis) {
                return Err(EngineError::DuplicateKey(format!(
                    "{doc_id} ({:?}) equals the stored key {other_id} ({:?})",
                    doc_id.tag, other_id.tag
                )));
            }
            let changes = self.removal_changes(handle, &other_id, &data)?;
            expired.push(ExpiredRecord {
                doc_id: other_id,
                encoded_key,
                changes,
            });
        }
        Ok(expired)
    }

    /// The index changes that removing the record `data` of `doc_id` needs.
    fn removal_changes(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        doc_id: &BsonValue<'_>,
        data: &[u8],
    ) -> Result<IndexChanges, EngineError> {
        IndexDiff::for_delete(doc_id)
            .with_old_record(Some(data))
            .with_property_paths(handle.indexes())
            .with_unique_property_paths(handle.unique_indexes(), handle.sparse_indexes())
            .with_property_path(handle.ttl_path())
            .diff(handle.name())
    }

    /// Remove a record and everything derived from it. `changes` comes from
    /// [`removal_changes`](Self::removal_changes).
    fn remove_record(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        doc_id: &BsonValue<'_>,
        encoded_key: &[u8],
        changes: &IndexChanges,
    ) -> Result<(), EngineError> {
        self.write_index_changes(handle, changes)?;
        self.maintain_vector_indexes_on_delete(handle, doc_id)?;
        Ok(self.txn.delete(handle.cf(), encoded_key)?)
    }

    /// Check whether [`put_nx`](EngineTransaction::put_nx) of `doc` would
    /// collide, without writing anything: `Ok(())` if the insert is clear,
    /// [`EngineError::DuplicateKey`] if a live document has the same primary
    /// key or an equal number of another type,
    /// [`EngineError::UniqueViolation`] if a unique index already holds one of
    /// its values for another document. Other errors (a missing primary key, a
    /// malformed document) are the ones `put_nx` would return.
    ///
    /// Lets a caller skip a colliding document before running anything that
    /// writes on its behalf, such as before-insert triggers.
    pub fn check_insert(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        doc: &RawDocument,
    ) -> Result<(), EngineError> {
        self.prepare_put_nx(handle, doc).map(drop)
    }

    /// Bring the vector indexes in sync with a written document.
    ///
    /// For each declared vector field: pack the new embedding, frame it with the
    /// document's TTL (so a vector scan can drop expired entries reading only the
    /// vector keyspace — see [`encode_vector_entry`]), and write it at the doc's
    /// vector key (overwriting in place — vector entries are keyed by doc_id, not
    /// value, so a changed embedding needs no separate delete), or, if the field
    /// is now absent, blind-delete any stale entry. A wrong-dimensionality or
    /// non-numeric vector returns an error, aborting the write (Cosmos parity).
    /// `ttl_millis` is the document's TTL (the same value stamped into its record
    /// and index entries). Zero-cost when the collection has no vector indexes.
    fn maintain_vector_indexes_on_put(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        doc_id: &BsonValue<'_>,
        doc: &RawDocument,
        ttl_millis: Option<i64>,
    ) -> Result<(), EngineError> {
        for spec in handle.vector_indexes() {
            let key = Key::encode_vector_key(handle.name(), &spec.path, doc_id)?;
            match pack_vector(doc, &spec.path, spec.dims, spec.dtype)? {
                Some(packed) => {
                    let entry = encode_vector_entry(ttl_millis, &packed);
                    self.txn.put(handle.cf(), &key, &entry)?
                }
                None => self.txn.delete(handle.cf(), &key)?,
            }
        }
        Ok(())
    }

    /// Remove a document's vector entries (delete path). Blind deletes — a vector
    /// key is owned by exactly one document. No-op when there are no vector indexes.
    fn maintain_vector_indexes_on_delete(
        &self,
        handle: &CollectionHandle<<S::Txn<'a> as Transaction>::Cf>,
        doc_id: &BsonValue<'_>,
    ) -> Result<(), EngineError> {
        for spec in handle.vector_indexes() {
            let key = Key::encode_vector_key(handle.name(), &spec.path, doc_id)?;
            self.txn.delete(handle.cf(), &key)?;
        }
        Ok(())
    }
}

/// A document [`KvTransaction::prepare_put_nx`] has cleared for insertion: its
/// key, encoded record and the index changes to write.
struct PreparedPut<'v> {
    doc_id: BsonValue<'v>,
    encoded_key: Vec<u8>,
    record: Record,
    changes: IndexChanges,
    /// Expired documents with an equal id of another type, which the insert
    /// removes. At most three, and almost always none.
    replaced: Vec<ExpiredRecord>,
}

/// An expired document that an insert removes, because its id is the same number
/// in another type.
struct ExpiredRecord {
    doc_id: BsonValue<'static>,
    encoded_key: Vec<u8>,
    changes: IndexChanges,
}

impl ExpiredRecord {
    /// Whether this document owns the unique slot holding `slot_value` (the
    /// owner's id, length-prefixed).
    fn owns_slot(&self, slot_value: &[u8]) -> bool {
        BsonValue::parse_length_prefixed(slot_value).is_some_and(|(owner, _)| owner == self.doc_id)
    }
}

/// Build a [`EngineError::UniqueViolation`] from the colliding `u` key and the
/// existing slot value (the owning doc_id, length-prefixed).
pub(crate) fn unique_violation(collection: &str, key: &[u8], existing_value: &[u8]) -> EngineError {
    let (field, value) = match Key::decode_unique_index(key) {
        Some((_, field, keyed)) => {
            // A single-field key renders its one value (`5`, `null`); a
            // compound key the tuple, in field order (`(5, null)`).
            let value = match decode_unique_components(keyed).as_deref() {
                Some([one]) => one.to_string(),
                Some(components) => {
                    let parts: Vec<String> = components.iter().map(ToString::to_string).collect();
                    format!("({})", parts.join(", "))
                }
                None => "<unknown>".to_string(),
            };
            (field.to_string(), value)
        }
        None => ("<unknown>".to_string(), "<unknown>".to_string()),
    };
    let existing_id = BsonValue::parse_length_prefixed(existing_value)
        .map(|(bv, _)| bv.to_string())
        .unwrap_or_else(|| "<unknown>".to_string());
    EngineError::UniqueViolation {
        index: format!("{collection}.{field}"),
        value,
        existing_id,
    }
}

// ── EngineTransaction impl ──────────────────────────────────────

impl<'a, S: Store + 'a> EngineTransaction for KvTransaction<'a, S> {
    type Cf = <S::Txn<'a> as Transaction>::Cf;

    fn now_millis(&self) -> i64 {
        self.now_millis
    }

    fn get(
        &self,
        handle: &CollectionHandle<Self::Cf>,
        doc_id: &RawBsonRef<'_>,
    ) -> Result<Option<RawDocumentBuf>, EngineError> {
        let doc_id = BsonValue::from_raw_bson_ref(*doc_id)
            .ok_or_else(|| EngineError::InvalidDocument("unsupported _id type".into()))?;
        let encoded = match Key::encode_record_key(handle.name(), &doc_id) {
            Ok(encoded) => encoded,
            // Writes reject an id this long, so no stored document has one.
            Err(EncodingError::DocIdTooLong { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        match self.txn.get(handle.cf(), &encoded)? {
            None => Ok(None),
            Some(data) if Record::is_expired(&data, self.now_millis) => Ok(None),
            Some(data) => Ok(Some(RawDocumentBuf::try_from(Record::from_bytes(data)?)?)),
        }
    }

    fn put(
        &self,
        handle: &CollectionHandle<Self::Cf>,
        doc: &RawDocument,
    ) -> Result<(), EngineError> {
        let doc_id = self.extract_pk(handle, doc)?;

        validate_raw_document(doc)?;

        let encoded_key = Key::encode_record_key(handle.name(), &doc_id)?;
        let record = Record::encoder()
            .with_ttl_at_path(handle.ttl_path())
            .encode(doc);
        let old_data = self.txn.get(handle.cf(), &encoded_key)?;

        // Fast path: identical record bytes means nothing changed — skip
        // the index diff entirely. Unlikely in practice (overwriting a
        // document with the same data) but avoids decoding both records
        // and diffing index entries for zero result.
        if old_data.as_deref() == Some(record.as_bytes()) {
            return Ok(());
        }

        let changes = IndexDiff::new(&record, &doc_id)
            .with_old_record(old_data.as_deref())
            .with_property_paths(handle.indexes())
            .with_unique_property_paths(handle.unique_indexes(), handle.sparse_indexes())
            .with_property_path(handle.ttl_path())
            .diff(handle.name())?;

        self.apply_index_changes(handle, &changes)?;
        self.maintain_vector_indexes_on_put(handle, &doc_id, doc, record.ttl_millis())?;
        self.txn.put(handle.cf(), &encoded_key, record.as_bytes())?;

        Ok(())
    }

    fn put_nx(
        &self,
        handle: &CollectionHandle<Self::Cf>,
        doc: &RawDocument,
    ) -> Result<(), EngineError> {
        let PreparedPut {
            doc_id,
            encoded_key,
            record,
            changes,
            replaced,
        } = self.prepare_put_nx(handle, doc)?;

        // First, so that a unique slot one of these frees can be taken below.
        for old in &replaced {
            self.remove_record(handle, &old.doc_id, &old.encoded_key, &old.changes)?;
        }
        self.write_index_changes(handle, &changes)?;
        self.maintain_vector_indexes_on_put(handle, &doc_id, doc, record.ttl_millis())?;
        self.txn.put(handle.cf(), &encoded_key, record.as_bytes())?;

        Ok(())
    }

    fn delete(
        &self,
        handle: &CollectionHandle<Self::Cf>,
        doc_id: &RawBsonRef<'_>,
    ) -> Result<(), EngineError> {
        let doc_id = BsonValue::from_raw_bson_ref(*doc_id)
            .ok_or_else(|| EngineError::InvalidDocument("unsupported _id type".into()))?;
        let encoded = match Key::encode_record_key(handle.name(), &doc_id) {
            Ok(encoded) => encoded,
            // Writes reject an id this long, so there is nothing to delete.
            Err(EncodingError::DocIdTooLong { .. }) => return Ok(()),
            Err(e) => return Err(e.into()),
        };

        let old_data = self.txn.get(handle.cf(), &encoded)?;
        if let Some(ref data) = old_data {
            let changes = self.removal_changes(handle, &doc_id, data)?;
            self.remove_record(handle, &doc_id, &encoded, &changes)?;
        }

        Ok(())
    }

    fn scan<'b>(
        &'b self,
        handle: &CollectionHandle<Self::Cf>,
    ) -> Result<Box<dyn Iterator<Item = Result<RawDocumentBuf, EngineError>> + 'b>, EngineError>
    {
        let now = self.now_millis;
        let prefix = KeyPrefix::Record(Cow::Borrowed(handle.name())).encode();
        let iter = self.txn.scan_prefix(handle.cf(), &prefix)?;
        Ok(Box::new(iter.filter_map(move |result| match result {
            Err(e) => Some(Err(EngineError::Store(e))),
            Ok((_key_bytes, value_bytes)) => {
                if Record::is_expired(&value_bytes, now) {
                    return None;
                }
                match Record::from_bytes(value_bytes).and_then(RawDocumentBuf::try_from) {
                    Ok(doc) => Some(Ok(doc)),
                    Err(e) => Some(Err(e)),
                }
            }
        })))
    }

    fn has_array_values(
        &self,
        handle: &CollectionHandle<Self::Cf>,
        field: &str,
    ) -> Result<bool, EngineError> {
        let prefix =
            KeyPrefix::ArrayMarkerField(Cow::Borrowed(handle.name()), Cow::Borrowed(field))
                .encode();
        // Existence only: one seek, no iterator and no key/value copies. Not
        // cached per transaction — the seek costs about what a (collection,
        // field) cache lookup would, and a write transaction can add or remove
        // markers between queries.
        Ok(self.txn.has_prefix(handle.cf(), &prefix)?)
    }

    fn scan_index<'b>(
        &'b self,
        handle: &CollectionHandle<Self::Cf>,
        field: &str,
        range: IndexRange<'_>,
        reverse: bool,
    ) -> Result<Box<dyn Iterator<Item = Result<IndexEntry, EngineError>> + 'b>, EngineError> {
        let ttl = self.now_millis;
        let Some(ResolvedScan {
            range,
            exact,
            field_prefix_len,
        }) = resolve_index_scan(handle.name(), field, range)?
        else {
            // A NaN bound matches nothing.
            return Ok(Box::new(std::iter::empty()));
        };

        // `scan_range` seeks straight to the lower bound (no lower-bound
        // over-scan) and stops past the upper, so the per-entry work is only the
        // expiry check and `Eq`'s exact-match — no manual bounds/early-termination.
        let mut iter = self.txn.scan_range(handle.cf(), range, reverse)?;
        let mut done = false;

        Ok(Box::new(std::iter::from_fn(move || {
            if done {
                return None;
            }
            for result in iter.by_ref() {
                let (key_bytes, metadata_bytes) = match result {
                    Ok(kv) => kv,
                    Err(e) => {
                        done = true;
                        return Some(Err(EngineError::Store(e)));
                    }
                };
                // Per-entry filter (expiry, then `Eq` exact-match) — shared with
                // the seekable cursor so both honour the identical contract.
                match filter_entry(key_bytes, metadata_bytes, field_prefix_len, &exact, ttl) {
                    Ok(Some(entry)) => return Some(Ok(entry)),
                    Ok(None) => continue,
                    Err(e) => {
                        done = true;
                        return Some(Err(e));
                    }
                }
            }
            done = true;
            None
        })))
    }

    fn scan_compound_index<'b>(
        &'b self,
        handle: &CollectionHandle<Self::Cf>,
        field: &str,
        range: CompoundRange<'_>,
        reverse: bool,
    ) -> Result<Box<dyn Iterator<Item = Result<IndexEntry, EngineError>> + 'b>, EngineError> {
        let ttl = self.now_millis;
        let Some(ResolvedCompoundScan {
            range,
            field_prefix_len,
            type_byte_count,
        }) = resolve_compound_scan(handle.name(), field, range)?
        else {
            // A NaN value matches nothing.
            return Ok(Box::new(std::iter::empty()));
        };

        let mut iter = self.txn.scan_range(handle.cf(), range, reverse)?;
        let mut done = false;

        Ok(Box::new(std::iter::from_fn(move || {
            if done {
                return None;
            }
            for result in iter.by_ref() {
                let (key_bytes, metadata_bytes) = match result {
                    Ok(kv) => kv,
                    Err(e) => {
                        done = true;
                        return Some(Err(EngineError::Store(e)));
                    }
                };
                let Some(entry) = IndexEntry::from_raw(
                    key_bytes,
                    metadata_bytes,
                    field_prefix_len,
                    type_byte_count,
                ) else {
                    done = true;
                    return Some(Err(EngineError::InvalidKey("invalid index key".into())));
                };
                if entry.is_expired(ttl) {
                    continue;
                }
                // No engine-side exact-match: the byte seek is a conservative
                // superset over the compound prefix, and the executor rechecks
                // every leading equality (and the trailing range) exactly via the
                // entry's per-component values.
                return Some(Ok(entry));
            }
            done = true;
            None
        })))
    }

    fn open_index_cursor<'b>(
        &'b self,
        handle: &CollectionHandle<Self::Cf>,
        field: &str,
        value: &bson::Bson,
        reverse: bool,
    ) -> Result<Box<dyn IndexCursor + 'b>, EngineError> {
        let ttl = self.now_millis;
        let Some(ResolvedScan {
            range,
            exact,
            field_prefix_len,
        }) = resolve_index_scan(handle.name(), field, IndexRange::Eq(value))?
        else {
            // A NaN value matches nothing.
            return Ok(Box::new(EmptyIndexCursor));
        };
        let (lower, upper) = range;
        // An `Eq` scan always resolves to an inclusive value-prefix lower bound;
        // the cursor seeks by appending raw doc-id bytes onto that prefix.
        let Bound::Included(value_prefix) = lower else {
            return Err(EngineError::InvalidKey(
                "equality index scan must resolve to an inclusive lower bound".into(),
            ));
        };
        // Clone the cf handle (a cheap Arc bump): the cursor outlives the borrowed
        // `handle` and re-issues `scan_range` on the cf for every seek. The cloned
        // `value_prefix`/`upper` feed the initial scan while the cursor keeps the
        // originals for later seek-key construction (`scan_range` consumes its
        // owned bounds).
        let cf = handle.cf().clone();
        let init: (Bound<Vec<u8>>, Bound<Vec<u8>>) =
            (Bound::Included(value_prefix.clone()), upper.clone());
        let iter = self.txn.scan_range(&cf, init, reverse)?;
        let mut cursor: KvIndexCursor<'b, 'a, S> = KvIndexCursor {
            txn: &self.txn,
            cf,
            value_prefix,
            upper,
            exact,
            field_prefix_len,
            ttl,
            reverse,
            iter,
            current: None,
        };
        cursor.pull()?;
        Ok(Box::new(cursor))
    }

    fn scan_vectors<'b>(
        &'b self,
        handle: &CollectionHandle<Self::Cf>,
        field: &str,
    ) -> Result<Box<dyn Iterator<Item = Result<VectorScanEntry, EngineError>> + 'b>, EngineError>
    {
        let now = self.now_millis;
        // The dtype is the decode schema: a quantized index dequantizes its packed
        // blob back to approximate `f32` here (the executor then rescores with the
        // document's exact float32). Resolve it from the field's spec; an unknown
        // field has no entries to decode, so the default is harmless.
        let dtype = handle
            .vector_indexes()
            .iter()
            .find(|s| s.path == field)
            .map_or(VectorDataType::Float32, |s| s.dtype);
        let prefix =
            KeyPrefix::VectorField(Cow::Borrowed(handle.name()), Cow::Borrowed(field)).encode();
        let iter = self.txn.scan_prefix(handle.cf(), &prefix)?;
        // Own `field` for the (cold) error path so the iterator doesn't borrow the
        // caller's `&str` past this call.
        let field = field.to_string();
        Ok(Box::new(iter.filter_map(move |result| {
            let (key_bytes, value_bytes) = match result {
                Ok(kv) => kv,
                Err(e) => return Some(Err(EngineError::Store(e))),
            };
            // Expiry first — an O(1) tag-byte check (no record read), matching how
            // a traditional index scan reads the TTL from the entry's metadata. An
            // expired-but-not-yet-purged document is dropped here rather than
            // yielded only to be discarded by the downstream key-lookup (which
            // would return fewer than k from a top-k). A TTL-free collection pays
            // just the single tag read.
            if is_vector_entry_expired(&value_bytes, now) {
                return None;
            }
            let doc_id = match Key::decode(&key_bytes) {
                Some(Key::Vector(_, _, doc_id)) => match doc_id.to_raw_bson() {
                    Some(id) => id,
                    None => {
                        return Some(Err(EngineError::InvalidKey(
                            "unsupported doc_id type in vector key".into(),
                        )));
                    }
                },
                _ => return Some(Err(EngineError::InvalidKey("invalid vector key".into()))),
            };
            match decode_vector_entry(&value_bytes, dtype) {
                Some(vector) => Some(Ok((doc_id, vector))),
                None => Some(Err(EngineError::InvalidDocument(format!(
                    "vector entry for '{field}' is malformed"
                )))),
            }
        })))
    }

    fn purge(&self, handle: &CollectionHandle<Self::Cf>) -> Result<u64, EngineError> {
        self.purge_before(handle, self.now_millis)
    }

    fn purge_before(
        &self,
        handle: &CollectionHandle<Self::Cf>,
        as_of_millis: i64,
    ) -> Result<u64, EngineError> {
        let ttl_prefix = KeyPrefix::IndexField(
            Cow::Borrowed(handle.name()),
            Cow::Borrowed(handle.ttl_path()),
        )
        .encode();
        let iter = self.txn.scan_prefix(handle.cf(), &ttl_prefix)?;

        let mut expired_ids: Vec<BsonValue<'static>> = Vec::new();
        for result in iter {
            let (key_bytes, metadata_bytes) = result?;
            if !is_index_expired(&metadata_bytes, as_of_millis) {
                break;
            }
            let Some(record) = IndexRecord::from_pair(key_bytes, metadata_bytes) else {
                continue;
            };
            let Some(id) = record.doc_id() else {
                continue;
            };
            expired_ids.push(BsonValue {
                tag: id.tag,
                bytes: Cow::Owned(id.bytes.into_owned()),
            });
        }

        let mut deleted = 0u64;
        for doc_id in &expired_ids {
            let encoded = Key::encode_record_key(handle.name(), doc_id)?;
            let old_data = self.txn.get(handle.cf(), &encoded)?;
            if let Some(ref data) = old_data {
                let changes = self.removal_changes(handle, doc_id, data)?;
                self.remove_record(handle, doc_id, &encoded, &changes)?;
                deleted += 1;
            }
        }

        Ok(deleted)
    }

    fn commit(self) -> Result<(), EngineError> {
        Ok(self.txn.commit()?)
    }

    fn rollback(self) -> Result<(), EngineError> {
        Ok(self.txn.rollback()?)
    }
}

// ── KvIndexCursor ───────────────────────────────────────────────

/// The raw `(key, value)` iterator a store range scan yields, borrowed for `'t`.
type ScanIter<'t> = Box<dyn Iterator<Item = Result<(Vec<u8>, Vec<u8>), StoreError>> + 't>;

/// A seekable cursor over one equality index range — the engine seam the
/// index-intersection skip-merge zig-zags. Holds an open `scan_range` over the
/// value's keyspace; `seek` carries a small gap with cheap `next()`s and re-issues
/// a fresh range scan only to skip a large one (see [`IndexCursor`]).
///
/// `'t` is the borrow of the engine transaction; `'a` is the transaction's own
/// lifetime (`'a: 't`).
struct KvIndexCursor<'t, 'a: 't, S: Store + 'a> {
    txn: &'t S::Txn<'a>,
    cf: <S::Txn<'a> as Transaction>::Cf,
    /// `i\0coll\0field\0value_bytes` — the fixed value prefix. A seek key is this
    /// followed by the target's raw doc-id bytes.
    value_prefix: Vec<u8>,
    /// Exclusive successor of `value_prefix` (the value range's upper bound), or
    /// `Unbounded` when the prefix is all-`0xFF`.
    upper: Bound<Vec<u8>>,
    exact: Option<(ExactTag, Vec<u8>)>,
    field_prefix_len: usize,
    ttl: i64,
    reverse: bool,
    iter: ScanIter<'t>,
    current: Option<IndexEntry>,
}

/// The cursor over an equality range that matches nothing (a NaN value).
struct EmptyIndexCursor;

impl IndexCursor for EmptyIndexCursor {
    fn peek(&self) -> Option<&IndexEntry> {
        None
    }

    fn advance(&mut self) -> Result<(), EngineError> {
        Ok(())
    }

    fn seek(&mut self, _doc_id: &[u8]) -> Result<(), EngineError> {
        Ok(())
    }
}

impl<'t, 'a: 't, S: Store + 'a> KvIndexCursor<'t, 'a, S> {
    /// Pull the next kept entry from the open iterator into `current` (skipping
    /// expired / `Eq`-mismatched entries), or `None` at the range's end.
    fn pull(&mut self) -> Result<(), EngineError> {
        loop {
            match self.iter.next() {
                None => {
                    self.current = None;
                    return Ok(());
                }
                Some(Err(e)) => {
                    self.current = None;
                    return Err(EngineError::Store(e));
                }
                Some(Ok((key, metadata))) => {
                    match filter_entry(key, metadata, self.field_prefix_len, &self.exact, self.ttl)?
                    {
                        Some(entry) => {
                            self.current = Some(entry);
                            return Ok(());
                        }
                        None => continue,
                    }
                }
            }
        }
    }

    /// Re-open the underlying iterator positioned at the first entry at-or-past
    /// `doc_id` in scan order, then pull. Forward: lower-bound the value range at
    /// `value_prefix ++ doc_id`. Reverse: upper-bound it there (inclusive) and let
    /// the reverse scan yield the largest ≤ entry first. The `value_prefix` /
    /// `upper` clones are required — `scan_range` consumes its owned bounds and the
    /// cursor keeps the originals for the next seek (both are short key prefixes).
    fn reseek(&mut self, doc_id: &[u8]) -> Result<(), EngineError> {
        let mut bound_key = self.value_prefix.clone();
        bound_key.extend_from_slice(doc_id);
        let range: (Bound<Vec<u8>>, Bound<Vec<u8>>) = if self.reverse {
            (
                Bound::Included(self.value_prefix.clone()),
                Bound::Included(bound_key),
            )
        } else {
            (Bound::Included(bound_key), self.upper.clone())
        };
        self.iter = self.txn.scan_range(&self.cf, range, self.reverse)?;
        self.pull()
    }

    /// Whether `current` has reached `doc_id` in scan order — or the cursor is
    /// exhausted, in which case there is nothing further to reach.
    fn reached(&self, doc_id: &[u8]) -> Result<bool, EngineError> {
        match &self.current {
            None => Ok(true),
            Some(entry) => {
                let cur = entry.doc_id_bytes()?;
                Ok(if self.reverse {
                    cur <= doc_id
                } else {
                    cur >= doc_id
                })
            }
        }
    }
}

impl<'t, 'a: 't, S: Store + 'a> IndexCursor for KvIndexCursor<'t, 'a, S> {
    fn peek(&self) -> Option<&IndexEntry> {
        self.current.as_ref()
    }

    fn advance(&mut self) -> Result<(), EngineError> {
        self.pull()
    }

    fn seek(&mut self, doc_id: &[u8]) -> Result<(), EngineError> {
        // Gallop: cheap sequential advances carry a small gap (gaps ≈ 1 in the
        // balanced/interleaved case, so this never seeks there)...
        for _ in 0..GALLOP_LIMIT {
            if self.reached(doc_id)? {
                return Ok(());
            }
            self.pull()?;
        }
        // ...and one fresh range seek pays for a large residual gap (the skewed
        // case), landing exactly at the target.
        if !self.reached(doc_id)? {
            self.reseek(doc_id)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A numeric `<` with no lower bound starts its compound seek at the `-inf`
    /// key, past the null and undefined markers that sort below every number;
    /// a string `<` keeps starting at the bare prefix, since strings can sort
    /// below the markers.
    #[test]
    fn numeric_upper_only_range_seeks_from_negative_infinity() {
        let field = "v\u{1}g";
        let prefix = KeyPrefix::IndexField(Cow::Borrowed("c"), Cow::Borrowed(field)).encode();
        let five = bson::Bson::Int32(5);
        let resolved = resolve_compound_scan(
            "c",
            field,
            CompoundRange {
                eq_prefix: &[],
                tail: CompoundTail::Range {
                    lower: None,
                    upper: Some((&five, false)),
                },
            },
        )
        .unwrap()
        .unwrap();
        let mut want = prefix.clone();
        want.extend_from_slice(&encode_f64_sortable(f64::NEG_INFINITY));
        assert_eq!(resolved.range.0, Bound::Included(want.clone()));

        // Both markers, whatever follows them, sort below that start.
        for marker in [
            crate::encoding::index_record::UNDEFINED_KEY,
            crate::encoding::index_record::NULL_KEY,
        ] {
            let mut key = prefix.clone();
            key.extend_from_slice(&marker);
            key.extend_from_slice(&[0xFF; 12]);
            assert!(key < want);
        }

        let b = bson::Bson::String("b".into());
        let resolved = resolve_compound_scan(
            "c",
            field,
            CompoundRange {
                eq_prefix: &[],
                tail: CompoundTail::Range {
                    lower: None,
                    upper: Some((&b, false)),
                },
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(resolved.range.0, Bound::Included(prefix));
    }
}
