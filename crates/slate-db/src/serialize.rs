//! Serializing caller-supplied values to raw BSON without overflowing the stack.
//!
//! The API takes any [`Serialize`] value, and serializing one recurses once per
//! level inside serde and `bson`, so an owned `bson::Document` nested thousands
//! deep would abort the process before Slate saw a byte of it. [`to_raw`] passes
//! the value through [`Guarded`], which counts levels on the way down and fails
//! at [`MAX_SERIALIZED_LEVELS`].
//!
//! That limit only bounds the stack. It is looser than
//! [`MAX_DATA_DEPTH`](slate_rawbson::MAX_DATA_DEPTH), which is checked on the
//! raw bytes, where each level is counted once.

use std::cell::Cell;

use bson::raw::RawDocumentBuf;
use serde::Serialize;
use serde::ser::{
    Error, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant, SerializeTuple,
    SerializeTupleStruct, SerializeTupleVariant, Serializer,
};
use slate_rawbson::{MAX_DATA_DEPTH, TooDeep, check_depth, check_value_depth};

use crate::error::DbError;

/// Twice the data limit, because a level of data can take two calls (a
/// JavaScript scope is a struct holding a document) and because a filter nests
/// two containers, a document and an array, for each `$and`/`$or` level of the
/// 64 a query may have. The rest leaves room for an operator document around a
/// value, and for the structs that represent BSON scalars such as `ObjectId`.
const MAX_SERIALIZED_LEVELS: usize = 2 * MAX_DATA_DEPTH + 8;

/// Serialize a filter. How deep it may nest is the translator's to check.
pub(crate) fn filter<T: Serialize>(value: &T) -> Result<RawDocumentBuf, DbError> {
    to_raw(value, DbError::InvalidQuery, "filter")
}

/// Serialize an update document. The translator checks the values it assigns.
pub(crate) fn update<T: Serialize>(value: &T) -> Result<RawDocumentBuf, DbError> {
    to_raw(value, DbError::InvalidQuery, "update")
}

/// Serialize a document to store. The engine checks its depth when it is written.
pub(crate) fn document<T: Serialize>(value: &T) -> Result<RawDocumentBuf, DbError> {
    to_raw(value, DbError::InvalidDocument, "document")
}

/// Serialize a query's parameters, each of which may be as deep as a document.
pub(crate) fn params<T: Serialize>(value: &T) -> Result<RawDocumentBuf, DbError> {
    let params = to_raw(value, DbError::InvalidQuery, "parameters")?;
    for entry in params.iter() {
        let (name, value) = entry?;
        check_value_depth(value)
            .map_err(|e| DbError::InvalidQuery(format!("parameter @{} is {e}", name.as_str())))?;
    }
    Ok(params)
}

/// Deserialize a result document into the caller's `T`. A document stored before
/// the depth limit existed may be too deep to do that safely.
pub(crate) fn from_raw<T: serde::de::DeserializeOwned>(
    doc: &bson::RawDocument,
) -> Result<T, DbError> {
    check_depth(doc).map_err(stored_too_deep)?;
    Ok(bson::deserialize_from_slice(doc.as_bytes())?)
}

/// The error for reading a value that is too deep into a typed or owned one.
pub(crate) fn stored_too_deep(e: TooDeep) -> DbError {
    DbError::InvalidDocument(format!("value to decode is {e}; read it as raw BSON"))
}

fn to_raw<T: Serialize>(
    value: &T,
    error: fn(String) -> DbError,
    what: &str,
) -> Result<RawDocumentBuf, DbError> {
    let too_deep = Cell::new(false);
    let guard = Guard {
        levels: MAX_SERIALIZED_LEVELS,
        too_deep: &too_deep,
    };
    bson::serialize_to_raw_document_buf(&Guarded { value, guard }).map_err(|e| {
        if too_deep.get() {
            error(format!("{what} is {TooDeep}"))
        } else {
            e.into()
        }
    })
}

/// How many more levels a value may nest, and where to record that it nests more.
#[derive(Clone, Copy)]
struct Guard<'g> {
    levels: usize,
    too_deep: &'g Cell<bool>,
}

impl<'g> Guard<'g> {
    /// The guard for what is inside one more level.
    fn enter<E: Error>(self) -> Result<Self, E> {
        match self.levels.checked_sub(1) {
            Some(levels) => Ok(Guard { levels, ..self }),
            None => {
                self.too_deep.set(true);
                Err(E::custom(TooDeep))
            }
        }
    }

    fn wrap<T: ?Sized>(self, value: &T) -> Guarded<'g, &T> {
        Guarded { value, guard: self }
    }
}

/// A value whose serialization is counted by `guard`; also the serializer and
/// the compound serializers wrapping the real ones, which it forwards to.
struct Guarded<'g, T> {
    value: T,
    guard: Guard<'g>,
}

impl<T: Serialize> Serialize for Guarded<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.value.serialize(Guarded {
            value: serializer,
            guard: self.guard,
        })
    }
}

/// Forward scalar methods, which add no level.
macro_rules! forward {
    ($($method:ident($($arg:ident: $ty:ty),*);)*) => {
        $(fn $method(self, $($arg: $ty),*) -> Result<Self::Ok, Self::Error> {
            self.value.$method($($arg),*)
        })*
    };
}

impl<'g, S: Serializer> Guarded<'g, S> {
    /// Start a compound value: one more level.
    fn compound<C>(
        self,
        start: impl FnOnce(S) -> Result<C, S::Error>,
    ) -> Result<Guarded<'g, C>, S::Error> {
        let guard = self.guard.enter()?;
        Ok(Guarded {
            value: start(self.value)?,
            guard,
        })
    }
}

impl<'g, S: Serializer> Serializer for Guarded<'g, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = Guarded<'g, S::SerializeSeq>;
    type SerializeTuple = Guarded<'g, S::SerializeTuple>;
    type SerializeTupleStruct = Guarded<'g, S::SerializeTupleStruct>;
    type SerializeTupleVariant = Guarded<'g, S::SerializeTupleVariant>;
    type SerializeMap = Guarded<'g, S::SerializeMap>;
    type SerializeStruct = Guarded<'g, S::SerializeStruct>;
    type SerializeStructVariant = Guarded<'g, S::SerializeStructVariant>;

    forward! {
        serialize_bool(v: bool);
        serialize_i8(v: i8);
        serialize_i16(v: i16);
        serialize_i32(v: i32);
        serialize_i64(v: i64);
        serialize_i128(v: i128);
        serialize_u8(v: u8);
        serialize_u16(v: u16);
        serialize_u32(v: u32);
        serialize_u64(v: u64);
        serialize_u128(v: u128);
        serialize_f32(v: f32);
        serialize_f64(v: f64);
        serialize_char(v: char);
        serialize_str(v: &str);
        serialize_bytes(v: &[u8]);
        serialize_none();
        serialize_unit();
        serialize_unit_struct(name: &'static str);
        serialize_unit_variant(name: &'static str, index: u32, variant: &'static str);
    }

    fn is_human_readable(&self) -> bool {
        self.value.is_human_readable()
    }

    fn collect_str<T: std::fmt::Display + ?Sized>(self, value: &T) -> Result<S::Ok, S::Error> {
        self.value.collect_str(value)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<S::Ok, S::Error> {
        self.value.serialize_some(&self.guard.wrap(value))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<S::Ok, S::Error> {
        self.value
            .serialize_newtype_struct(name, &self.guard.wrap(value))
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<S::Ok, S::Error> {
        let inner = self.guard.enter()?;
        self.value
            .serialize_newtype_variant(name, index, variant, &inner.wrap(value))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, S::Error> {
        self.compound(|s| s.serialize_seq(len))
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, S::Error> {
        self.compound(|s| s.serialize_tuple(len))
    }

    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, S::Error> {
        self.compound(|s| s.serialize_tuple_struct(name, len))
    }

    fn serialize_tuple_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, S::Error> {
        self.compound(|s| s.serialize_tuple_variant(name, index, variant, len))
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, S::Error> {
        self.compound(|s| s.serialize_map(len))
    }

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, S::Error> {
        self.compound(|s| s.serialize_struct(name, len))
    }

    fn serialize_struct_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, S::Error> {
        self.compound(|s| s.serialize_struct_variant(name, index, variant, len))
    }
}

/// Forward a compound serializer whose elements have no key.
macro_rules! forward_elements {
    ($($trait:ident::$method:ident;)*) => {
        $(impl<C: $trait> $trait for Guarded<'_, C> {
            type Ok = C::Ok;
            type Error = C::Error;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), C::Error> {
                self.value.$method(&self.guard.wrap(value))
            }

            fn end(self) -> Result<C::Ok, C::Error> {
                self.value.end()
            }
        })*
    };
}

forward_elements! {
    SerializeSeq::serialize_element;
    SerializeTuple::serialize_element;
    SerializeTupleStruct::serialize_field;
    SerializeTupleVariant::serialize_field;
}

/// Forward a compound serializer whose fields are named.
macro_rules! forward_fields {
    ($($trait:ident)*) => {
        $(impl<C: $trait> $trait for Guarded<'_, C> {
            type Ok = C::Ok;
            type Error = C::Error;

            fn serialize_field<T: Serialize + ?Sized>(
                &mut self,
                key: &'static str,
                value: &T,
            ) -> Result<(), C::Error> {
                self.value.serialize_field(key, &self.guard.wrap(value))
            }

            fn skip_field(&mut self, key: &'static str) -> Result<(), C::Error> {
                self.value.skip_field(key)
            }

            fn end(self) -> Result<C::Ok, C::Error> {
                self.value.end()
            }
        })*
    };
}

forward_fields! { SerializeStruct SerializeStructVariant }

// Keys are forwarded as they are: a BSON key is a string, so it can't nest.
impl<C: SerializeMap> SerializeMap for Guarded<'_, C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), C::Error> {
        self.value.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), C::Error> {
        self.value.serialize_value(&self.guard.wrap(value))
    }

    fn serialize_entry<K: Serialize + ?Sized, V: Serialize + ?Sized>(
        &mut self,
        key: &K,
        value: &V,
    ) -> Result<(), C::Error> {
        self.value.serialize_entry(key, &self.guard.wrap(value))
    }

    fn end(self) -> Result<C::Ok, C::Error> {
        self.value.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{Bson, doc, oid::ObjectId, rawdoc};
    use std::collections::BTreeMap;

    /// Every shape serde can produce; the guard must not change any encoding.
    #[derive(Serialize)]
    struct Shapes {
        unit: (),
        none: Option<i32>,
        some: Option<Box<Newtype>>,
        tuple: (i8, u16, f32, char),
        tuple_struct: Pair,
        map: BTreeMap<String, u32>,
        variants: Vec<Variant>,
        raw: RawDocumentBuf,
        raw_array: bson::RawArrayBuf,
        id: ObjectId,
        #[serde(serialize_with = "human_readable")]
        text: ObjectId,
        #[serde(skip_serializing_if = "Option::is_none")]
        skipped: Option<i32>,
    }

    #[derive(Serialize)]
    struct Newtype(i64);

    #[derive(Serialize)]
    struct Pair(i32, String);

    #[derive(Serialize)]
    enum Variant {
        Unit,
        Newtype(i32),
        Tuple(i32, bool),
        Struct { a: i32 },
    }

    fn human_readable<S: Serializer>(id: &ObjectId, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(id)
    }

    #[test]
    fn encodes_exactly_as_bson_does() {
        let id = ObjectId::new();
        let mut raw_array = bson::RawArrayBuf::new();
        raw_array.push(1);
        let shapes = Shapes {
            unit: (),
            none: None,
            some: Some(Box::new(Newtype(1))),
            tuple: (1, 2, 0.5, 'x'),
            tuple_struct: Pair(1, "b".into()),
            map: BTreeMap::from([("k".into(), 7)]),
            variants: vec![
                Variant::Unit,
                Variant::Newtype(1),
                Variant::Tuple(1, true),
                Variant::Struct { a: 1 },
            ],
            raw: rawdoc! { "a": { "b": [1, 2] } },
            raw_array,
            id,
            text: id,
            skipped: None,
        };
        let want = bson::serialize_to_raw_document_buf(&shapes).unwrap();
        assert_eq!(document(&shapes).unwrap(), want);

        let every_type = doc! {
            "double": 1.5, "string": "s", "array": [1, "a", [Bson::Null]], "doc": { "x": 1 },
            "bool": true, "null": Bson::Null, "i32": 1, "i64": 2_i64, "id": id,
            "date": bson::DateTime::from_millis(5),
            "timestamp": Bson::Timestamp(bson::Timestamp { time: 1, increment: 2 }),
            "binary": bson::Binary { subtype: bson::spec::BinarySubtype::Uuid, bytes: vec![0; 16] },
            "regex": Bson::RegularExpression(bson::Regex {
                pattern: bson::cstr!("a").into(), options: bson::cstr!("i").into(),
            }),
            "code": Bson::JavaScriptCode("f".into()),
            "scoped": Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                code: "f".into(), scope: doc! { "x": { "y": id } },
            }),
            "symbol": Bson::Symbol("s".into()),
            "decimal": "1.25".parse::<bson::Decimal128>().unwrap(),
            "undefined": Bson::Undefined, "min": Bson::MinKey, "max": Bson::MaxKey,
        };
        let want = bson::serialize_to_raw_document_buf(&every_type).unwrap();
        assert_eq!(document(&every_type).unwrap(), want);
        assert_eq!(document(&want).unwrap(), want);
    }

    #[test]
    fn a_failure_other_than_depth_keeps_its_error() {
        let err = document(&doc! { "a\0b": 1 }).unwrap_err();
        assert!(matches!(err, DbError::Serialization(_)), "{err}");
        assert!(document(&1).is_err());
    }
}
