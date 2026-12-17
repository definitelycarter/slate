use bson::raw::{RawBsonRef, RawDocument, RawDocumentBuf};
use slate_rawbson::RawField;

use crate::error::{EncodingError, EngineError};

// ── Wire format ───────────────────────────────────────────────
//
// Layout:
//   [0x00][BSON...]                       — no TTL
//   [0x01][8-byte LE i64 millis][BSON...] — has TTL

const TAG_NO_TTL: u8 = 0x00;
const TAG_TTL: u8 = 0x01;
const TTL_SIZE: usize = 8;

// ── RecordEncoder ─────────────────────────────────────────────

enum TtlSource<'a> {
    None,
    Explicit(i64),
    FromPath(&'a str),
}

/// Builder for encoding a BSON document into a [`Record`].
pub struct RecordEncoder<'a> {
    ttl: TtlSource<'a>,
}

impl<'a> RecordEncoder<'a> {
    /// Set an explicit TTL in milliseconds.
    pub fn with_ttl(self, millis: i64) -> Self {
        RecordEncoder {
            ttl: TtlSource::Explicit(millis),
        }
    }

    /// Extract TTL from a DateTime field at the given path in the document.
    pub fn with_ttl_at_path(self, path: &'a str) -> Self {
        RecordEncoder {
            ttl: TtlSource::FromPath(path),
        }
    }

    /// Encode a BSON document into a Record.
    pub fn encode(self, doc: &RawDocument) -> Record {
        let ttl_millis = match self.ttl {
            TtlSource::None => None,
            TtlSource::Explicit(millis) => Some(millis),
            TtlSource::FromPath(path) => extract_datetime_millis(doc, path),
        };

        let bson_bytes = doc.as_bytes();
        match ttl_millis {
            Some(millis) => {
                let bson_start = 1 + TTL_SIZE;
                let mut bytes = Vec::with_capacity(bson_start + bson_bytes.len());
                bytes.push(TAG_TTL);
                bytes.extend_from_slice(&millis.to_le_bytes());
                bytes.extend_from_slice(bson_bytes);
                Record { bytes, bson_start }
            }
            None => {
                let mut bytes = Vec::with_capacity(1 + bson_bytes.len());
                bytes.push(TAG_NO_TTL);
                bytes.extend_from_slice(bson_bytes);
                Record {
                    bytes,
                    bson_start: 1,
                }
            }
        }
    }
}

// ── Record ────────────────────────────────────────────────────

/// A stored record: header + raw BSON document bytes.
///
/// Holds the raw storage bytes and lazily validates the BSON
/// portion on access via [`doc()`](Record::doc).
///
/// Construct via [`Record::encoder()`] for writes,
/// or [`Record::from_bytes()`] for reads.
pub struct Record {
    bytes: Vec<u8>,
    bson_start: usize,
}

impl Record {
    /// Create a [`RecordEncoder`] for building a new record.
    pub fn encoder() -> RecordEncoder<'static> {
        RecordEncoder {
            ttl: TtlSource::None,
        }
    }

    /// Wrap raw storage bytes as a Record.
    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self, EngineError> {
        if bytes.is_empty() {
            return Err(EncodingError::MalformedRecord("empty record".into()).into());
        }
        let bson_start = match bytes[0] {
            TAG_NO_TTL => 1,
            TAG_TTL => {
                let header_len = 1 + TTL_SIZE;
                if bytes.len() < header_len {
                    return Err(
                        EncodingError::MalformedRecord("truncated TTL header".into()).into(),
                    );
                }
                header_len
            }
            tag => {
                return Err(
                    EncodingError::MalformedRecord(format!("unknown tag: 0x{tag:02X}")).into(),
                );
            }
        };
        Ok(Record { bytes, bson_start })
    }

    /// Raw storage bytes (header + BSON).
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Consume self and return the raw storage bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Borrow the BSON document portion, validating on access.
    pub fn doc(&self) -> Result<&RawDocument, EngineError> {
        let bson = self
            .bytes
            .get(self.bson_start..)
            .ok_or_else(|| EncodingError::MalformedRecord("truncated record header".into()))?;
        RawDocument::from_bytes(bson).map_err(|e| EncodingError::Bson(e).into())
    }

    /// Read the TTL millis from the record header.
    pub fn ttl_millis(&self) -> Option<i64> {
        Record::ttl_millis_raw(&self.bytes)
    }

    /// Extract TTL millis from raw record bytes without full decode.
    ///
    /// `None` when the record has no TTL, and also when `data` is empty or its
    /// TTL header is truncated.
    pub fn ttl_millis_raw(data: &[u8]) -> Option<i64> {
        if *data.first()? != TAG_TTL {
            return None;
        }
        let millis = data.get(1..)?.first_chunk::<TTL_SIZE>()?;
        Some(i64::from_le_bytes(*millis))
    }

    /// O(1) TTL expiry check on raw encoded bytes without full decode.
    #[inline]
    pub fn is_expired(data: &[u8], now_millis: i64) -> bool {
        matches!(Record::ttl_millis_raw(data), Some(millis) if millis < now_millis)
    }
}

impl TryFrom<Record> for RawDocumentBuf {
    type Error = EngineError;

    fn try_from(mut record: Record) -> Result<Self, Self::Error> {
        record.bytes.drain(..record.bson_start);
        RawDocumentBuf::from_bytes(record.bytes).map_err(|e| EncodingError::Bson(e).into())
    }
}

/// Extract a DateTime field's millis from a raw BSON document.
///
/// Supports dot-paths (e.g. `"meta.expires_at"`) via the leaf `slate-rawbson`
/// scanner; yields `None` unless the resolved leaf is a `DateTime`.
fn extract_datetime_millis(doc: &RawDocument, path: &str) -> Option<i64> {
    match RawField::get_value(doc.as_bytes(), path)? {
        RawBsonRef::DateTime(dt) => Some(dt.timestamp_millis()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_ttl_roundtrip() {
        let doc = bson::rawdoc! { "_id": "a", "name": "test" };
        let record = Record::encoder().encode(&doc);
        assert_eq!(record.as_bytes()[0], TAG_NO_TTL);
        assert!(!Record::is_expired(record.as_bytes(), i64::MAX));
        assert_eq!(record.doc().unwrap(), doc.as_ref());
        let doc_buf = RawDocumentBuf::try_from(record).unwrap();
        assert_eq!(doc_buf, doc);
    }

    #[test]
    fn with_ttl_at_path_roundtrip() {
        let dt = bson::DateTime::from_millis(1_700_000_000_000);
        let doc = bson::rawdoc! { "_id": "a", "ttl": dt };
        let record = Record::encoder().with_ttl_at_path("ttl").encode(&doc);
        assert_eq!(record.as_bytes()[0], TAG_TTL);
        assert_eq!(record.ttl_millis(), Some(1_700_000_000_000));
        assert!(Record::is_expired(record.as_bytes(), 1_800_000_000_000));
        assert!(!Record::is_expired(record.as_bytes(), 1_600_000_000_000));
        assert_eq!(record.doc().unwrap(), doc.as_ref());
    }

    #[test]
    fn with_explicit_ttl() {
        let doc = bson::rawdoc! { "_id": "a", "name": "test" };
        let record = Record::encoder().with_ttl(5_000).encode(&doc);
        assert_eq!(record.as_bytes()[0], TAG_TTL);
        assert_eq!(record.ttl_millis(), Some(5_000));
        assert!(Record::is_expired(record.as_bytes(), 6_000));
        assert!(!Record::is_expired(record.as_bytes(), 4_000));
    }

    #[test]
    fn with_ttl_at_path_missing_field() {
        let doc = bson::rawdoc! { "_id": "a", "name": "test" };
        let record = Record::encoder().with_ttl_at_path("ttl").encode(&doc);
        assert_eq!(record.as_bytes()[0], TAG_NO_TTL);
        assert_eq!(record.ttl_millis(), None);
    }

    #[test]
    fn with_ttl_at_path_custom_field() {
        let dt = bson::DateTime::from_millis(42_000);
        let doc = bson::rawdoc! { "_id": "a", "expires_at": dt };
        let record = Record::encoder()
            .with_ttl_at_path("expires_at")
            .encode(&doc);
        assert_eq!(record.ttl_millis(), Some(42_000));
    }

    #[test]
    fn from_bytes_roundtrip() {
        let doc = bson::rawdoc! { "_id": "a", "name": "test" };
        let original = Record::encoder().encode(&doc);
        let bytes = original.into_bytes();
        let restored = Record::from_bytes(bytes).unwrap();
        assert_eq!(restored.doc().unwrap(), doc.as_ref());
    }

    #[test]
    fn expired() {
        let dt = bson::DateTime::from_millis(1_000);
        let doc = bson::rawdoc! { "_id": "a", "ttl": dt };
        let record = Record::encoder().with_ttl_at_path("ttl").encode(&doc);
        assert!(Record::is_expired(record.as_bytes(), 2_000));
        assert!(!Record::is_expired(record.as_bytes(), 500));
    }

    #[test]
    fn no_ttl_not_expired() {
        let doc = bson::rawdoc! { "_id": "a", "name": "test" };
        let record = Record::encoder().encode(&doc);
        assert!(!Record::is_expired(record.as_bytes(), i64::MAX));
    }

    #[test]
    fn ttl_millis_raw_empty_or_truncated_is_none() {
        assert_eq!(Record::ttl_millis_raw(&[]), None);
        assert_eq!(Record::ttl_millis_raw(&[TAG_TTL]), None);
        assert_eq!(Record::ttl_millis_raw(&[TAG_TTL, 1, 2, 3]), None);
        assert!(!Record::is_expired(&[], i64::MAX));
        assert!(!Record::is_expired(&[TAG_TTL, 1], i64::MAX));
    }

    #[test]
    fn header_only_record_has_ttl_but_no_document() {
        let mut bytes = vec![TAG_TTL];
        bytes.extend_from_slice(&42_i64.to_le_bytes());
        let record = Record::from_bytes(bytes).unwrap();
        assert_eq!(record.ttl_millis(), Some(42));
        assert!(record.doc().is_err());
        assert!(RawDocumentBuf::try_from(record).is_err());
    }

    #[test]
    fn record_with_corrupt_bson_errors_not_panics() {
        // Valid tag, then a BSON body whose length header is negative.
        let mut bytes = vec![TAG_NO_TTL];
        bytes.extend_from_slice(&(-1_i32).to_le_bytes());
        bytes.push(0);
        let record = Record::from_bytes(bytes).unwrap();
        assert_eq!(record.ttl_millis(), None);
        assert!(record.doc().is_err());
    }

    #[test]
    fn from_bytes_empty_errors() {
        assert!(Record::from_bytes(vec![]).is_err());
    }

    #[test]
    fn try_into_raw_document_buf() {
        let doc = bson::rawdoc! { "_id": "a", "name": "test" };
        let record = Record::encoder().encode(&doc);
        let doc_buf: RawDocumentBuf = record.try_into().unwrap();
        assert_eq!(doc_buf, doc);
    }

    #[test]
    fn with_ttl_at_nested_path() {
        let dt = bson::DateTime::from_millis(99_000);
        let doc = bson::rawdoc! { "_id": "a", "meta": { "expires_at": dt } };
        let record = Record::encoder()
            .with_ttl_at_path("meta.expires_at")
            .encode(&doc);
        assert_eq!(record.ttl_millis(), Some(99_000));
        assert!(Record::is_expired(record.as_bytes(), 100_000));
        assert!(!Record::is_expired(record.as_bytes(), 50_000));
    }

    #[test]
    fn with_ttl_at_deeply_nested_path() {
        let dt = bson::DateTime::from_millis(7_000);
        let doc = bson::rawdoc! { "_id": "a", "a": { "b": { "ttl": dt } } };
        let record = Record::encoder().with_ttl_at_path("a.b.ttl").encode(&doc);
        assert_eq!(record.ttl_millis(), Some(7_000));
    }

    #[test]
    fn with_ttl_at_nested_path_missing() {
        let doc = bson::rawdoc! { "_id": "a", "meta": { "name": "test" } };
        let record = Record::encoder()
            .with_ttl_at_path("meta.expires_at")
            .encode(&doc);
        assert_eq!(record.as_bytes()[0], TAG_NO_TTL);
    }

    #[test]
    fn with_ttl_at_nested_path_non_document_intermediate() {
        let doc = bson::rawdoc! { "_id": "a", "meta": "not a doc" };
        let record = Record::encoder()
            .with_ttl_at_path("meta.expires_at")
            .encode(&doc);
        assert_eq!(record.as_bytes()[0], TAG_NO_TTL);
    }
}
