//! Borrowed MessagePack decoding for the token model emitted by the storage encoder.
use rmp::Marker::{self, *};
use serde::{
    Deserializer,
    de::{
        DeserializeSeed, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor,
        value::BorrowedStrDeserializer,
    },
    forward_to_deserialize_any,
};

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
use super::super::json_value::CheckValue;
use super::{Error, MAX_DEPTH};
#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
use serde::de::value::EnumAccessDeserializer;

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
mod json_compare;

pub(super) fn from_seed<'de, S: DeserializeSeed<'de>>(
    input: &'de [u8],
    seed: S,
) -> Result<S::Value, Error> {
    decode(input, seed, Unchecked)
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(super) fn from_seed_with_checkpoint<'de, S: DeserializeSeed<'de>>(
    input: &'de [u8],
    seed: S,
    stride: usize,
    check: impl FnMut() -> Result<(), Error>,
) -> Result<S::Value, Error> {
    decode(input, seed, ByteCheckpoint::new(input.len(), stride, check))
}

fn decode<'de, S: DeserializeSeed<'de>>(
    input: &'de [u8],
    seed: S,
    checkpoint: impl DecodeCheckpoint,
) -> Result<S::Value, Error> {
    if input.is_empty() {
        return Err(Error::Invalid);
    }
    let mut decoder = Decoder {
        input,
        depth: 0,
        checkpoint,
    };
    let value = seed.deserialize(&mut decoder)?;
    if !decoder.input.is_empty() {
        return Err(Error::Invalid);
    }
    Ok(value)
}

/// A bounded array walk that can also preserve original element bytes.
#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(crate) struct ArrayReader<'de, C = Unchecked> {
    decoder: Decoder<'de, C>,
    left: usize,
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
impl<'de> ArrayReader<'de> {
    pub(crate) fn new(input: &'de [u8], count: u64) -> Result<Self, Error> {
        let mut decoder = Decoder {
            input,
            depth: 1,
            checkpoint: Unchecked,
        };
        let left = decoder.array_len()?;
        if left as u64 != count || left > decoder.input.len() {
            return Err(Error::Invalid);
        }
        Ok(Self { decoder, left })
    }

    /// Check work between tokens, including tokens within a single element.
    pub(crate) fn with_checkpoint<F: FnMut() -> Result<(), Error>>(
        self,
        stride: usize,
        check: F,
    ) -> ArrayReader<'de, ByteCheckpoint<F>> {
        ArrayReader {
            decoder: Decoder {
                input: self.decoder.input,
                depth: self.decoder.depth,
                checkpoint: ByteCheckpoint::new(self.decoder.input.len(), stride, check),
            },
            left: self.left,
        }
    }
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
impl<'de, C: DecodeCheckpoint> ArrayReader<'de, C> {
    pub(crate) fn next<S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, Error> {
        self.left = self.left.checked_sub(1).ok_or(Error::Invalid)?;
        seed.deserialize(&mut self.decoder)
    }

    pub(crate) fn next_tuple<T>(
        &mut self,
        len: usize,
        read: impl FnOnce(&mut Sequence<'_, 'de, C>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.left = self.left.checked_sub(1).ok_or(Error::Invalid)?;
        self.decoder.tuple(len, read)
    }

    pub(crate) fn remaining_bytes(&self) -> &'de [u8] {
        self.decoder.input
    }

    pub(crate) fn finish(self) -> Result<(), Error> {
        if self.left != 0 || !self.decoder.input.is_empty() {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}
/// A complete borrowed JSON value checked against its enclosing depth limit.
#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
#[derive(Clone, Copy)]
pub(crate) struct CheckedJson<'de> {
    bytes: &'de [u8],
    room: u8,
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
impl CheckedJson<'_> {
    pub(crate) fn matches_value(self, expected: &serde_json::Value) -> bool {
        from_seed(self.bytes, CheckValue::new(self.room, Some(expected))).is_ok()
    }
}

pub(crate) trait DecodeCheckpoint {
    fn check(&mut self, remaining: usize) -> Result<(), Error>;
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn rewind(&mut self, remaining: usize) -> Result<(), Error>;
}

pub(crate) struct Unchecked;

impl DecodeCheckpoint for Unchecked {
    #[inline]
    fn check(&mut self, _: usize) -> Result<(), Error> {
        Ok(())
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn rewind(&mut self, _: usize) -> Result<(), Error> {
        Ok(())
    }
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(crate) struct ByteCheckpoint<F> {
    stride: usize,
    remaining: usize,
    check: F,
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
impl<F> ByteCheckpoint<F> {
    fn new(remaining: usize, stride: usize, check: F) -> Self {
        Self {
            remaining,
            stride,
            check,
        }
    }
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
impl<F: FnMut() -> Result<(), Error>> DecodeCheckpoint for ByteCheckpoint<F> {
    #[inline]
    fn check(&mut self, remaining: usize) -> Result<(), Error> {
        if self.remaining - remaining >= self.stride {
            (self.check)()?;
            self.remaining = remaining;
        }
        Ok(())
    }

    fn rewind(&mut self, remaining: usize) -> Result<(), Error> {
        (self.check)()?;
        self.remaining = remaining;
        Ok(())
    }
}

struct Decoder<'de, C> {
    input: &'de [u8],
    depth: usize,
    checkpoint: C,
}

impl<'de, C: DecodeCheckpoint> Decoder<'de, C> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        let (head, tail) = self.input.split_first_chunk().ok_or(Error::Invalid)?;
        self.input = tail;
        Ok(*head)
    }

    fn bytes(&mut self, len: usize) -> Result<&'de [u8], Error> {
        let (head, tail) = self.input.split_at_checked(len).ok_or(Error::Invalid)?;
        self.input = tail;
        Ok(head)
    }

    fn marker(&mut self) -> Result<Marker, Error> {
        self.marker_byte().map(Marker::from_u8)
    }

    fn marker_byte(&mut self) -> Result<u8, Error> {
        self.checkpoint.check(self.input.len())?;
        Ok(self.take::<1>()?[0])
    }

    fn peek(&self) -> Result<Marker, Error> {
        self.input
            .first()
            .copied()
            .map(Marker::from_u8)
            .ok_or(Error::Invalid)
    }

    fn len(&mut self, marker: Marker) -> Result<usize, Error> {
        match marker {
            FixStr(len) | FixArray(len) | FixMap(len) => Ok(usize::from(len)),
            Str8 | Bin8 => Ok(usize::from(self.take::<1>()?[0])),
            Str16 | Bin16 | Array16 | Map16 => Ok(usize::from(u16::from_be_bytes(self.take()?))),
            Str32 | Bin32 | Array32 | Map32 => {
                usize::try_from(u32::from_be_bytes(self.take()?)).map_err(|_| Error::Invalid)
            }
            _ => Err(Error::Invalid),
        }
    }

    fn text(&mut self, marker: Marker) -> Result<&'de str, Error> {
        if !matches!(marker, FixStr(_) | Str8 | Str16 | Str32) {
            return Err(Error::Invalid);
        }
        let len = self.len(marker)?;
        std::str::from_utf8(self.bytes(len)?).map_err(|_| Error::Invalid)
    }

    fn array_len(&mut self) -> Result<usize, Error> {
        let marker = self.marker()?;
        if !matches!(marker, FixArray(_) | Array16 | Array32) {
            return Err(Error::Invalid);
        }
        self.len(marker)
    }

    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, Error>) -> Result<T, Error> {
        if self.depth + 1 >= MAX_DEPTH {
            return Err(Error::Nesting);
        }
        self.depth += 1;
        let result = f(self);
        self.depth -= 1;
        result
    }

    fn array<V: Visitor<'de>>(&mut self, left: usize, visitor: V) -> Result<V::Value, Error> {
        self.sequence(left, |seq| visitor.visit_seq(seq))
    }

    fn tuple<T>(
        &mut self,
        len: usize,
        read: impl FnOnce(&mut Sequence<'_, 'de, C>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        if self.array_len()? != len {
            return Err(Error::Invalid);
        }
        self.sequence(len, read)
    }

    fn sequence<T>(
        &mut self,
        left: usize,
        read: impl FnOnce(&mut Sequence<'_, 'de, C>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        // Every element needs at least a marker; do not offer impossible size hints.
        if left > self.input.len() {
            return Err(Error::Invalid);
        }
        self.nested(|decoder| {
            let mut seq = Sequence { decoder, left };
            let value = read(&mut seq)?;
            if seq.left != 0 {
                return Err(Error::Invalid);
            }
            Ok(value)
        })
    }

    fn read_map<T>(
        &mut self,
        read: impl FnOnce(&mut Map<'_, 'de, C>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let marker = self.marker()?;
        if !matches!(marker, FixMap(_) | Map16 | Map32) {
            return Err(Error::Invalid);
        }
        let left = self.len(marker)?;
        self.map(left, read)
    }

    fn map<T>(
        &mut self,
        left: usize,
        read: impl FnOnce(&mut Map<'_, 'de, C>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        if left > self.input.len() / 2 {
            return Err(Error::Invalid);
        }
        self.nested(|decoder| {
            let mut entries = Map {
                decoder,
                left,
                value_pending: false,
            };
            let value = read(&mut entries)?;
            if entries.left != 0 || entries.value_pending {
                return Err(Error::Invalid);
            }
            Ok(value)
        })
    }

    fn wide_integer(&mut self) -> Result<[u8; 16], Error> {
        // Rust's 128-bit integers have one wire representation. In particular,
        // an ordinary signed MessagePack integer must not wrap into a u128.
        if self.marker()? != Bin8 || self.take::<1>()? != [16] {
            return Err(Error::Invalid);
        }
        self.take()
    }

    fn visit_marker<V: Visitor<'de>>(
        &mut self,
        marker: Marker,
        visitor: V,
    ) -> Result<V::Value, Error> {
        match marker {
            Null => visitor.visit_unit(),
            False | True => visitor.visit_bool(marker == True),
            FixPos(value) => visitor.visit_u8(value),
            FixNeg(value) => visitor.visit_i8(value),
            U8 => visitor.visit_u8(self.take::<1>()?[0]),
            I8 => visitor.visit_i8(i8::from_be_bytes(self.take()?)),
            U16 => visitor.visit_u16(u16::from_be_bytes(self.take()?)),
            I16 => visitor.visit_i16(i16::from_be_bytes(self.take()?)),
            U32 => visitor.visit_u32(u32::from_be_bytes(self.take()?)),
            I32 => visitor.visit_i32(i32::from_be_bytes(self.take()?)),
            U64 => visitor.visit_u64(u64::from_be_bytes(self.take()?)),
            I64 => visitor.visit_i64(i64::from_be_bytes(self.take()?)),
            F32 => visitor.visit_f32(f32::from_be_bytes(self.take()?)),
            F64 => visitor.visit_f64(f64::from_be_bytes(self.take()?)),
            FixStr(_) | Str8 | Str16 | Str32 => visitor.visit_borrowed_str(self.text(marker)?),
            Bin8 | Bin16 | Bin32 => {
                let len = self.len(marker)?;
                visitor.visit_borrowed_bytes(self.bytes(len)?)
            }
            FixArray(_) | Array16 | Array32 => {
                let len = self.len(marker)?;
                self.array(len, visitor)
            }
            FixMap(_) | Map16 | Map32 => {
                let len = self.len(marker)?;
                self.map(len, |map| visitor.visit_map(map))
            }
            Reserved | FixExt1 | FixExt2 | FixExt4 | FixExt8 | FixExt16 | Ext8 | Ext16 | Ext32 => {
                Err(Error::Invalid)
            }
        }
    }

    fn read_enum<T>(
        &mut self,
        read: impl FnOnce(&mut Variant<'_, 'de, C>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let marker = self.marker()?;
        match marker {
            FixStr(_) | Str8 | Str16 | Str32 => {
                let name = self.text(marker)?;
                Variant::<C>::read(name, VariantBody::Unit, read)
            }
            FixMap(1) => self.nested(|decoder| {
                let marker = decoder.marker()?;
                let name = decoder.text(marker)?;
                Variant::read(name, VariantBody::Value(decoder), read)
            }),
            _ => Err(Error::Invalid),
        }
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn validate_json(
        &mut self,
        room: u8,
        expected: Option<&serde_json::Value>,
    ) -> Result<(), Error> {
        let seed = CheckValue::new(room, expected);
        if expected.is_some() {
            return seed.deserialize(self);
        }

        let start = self.input;
        match self.ordered_json(room) {
            Err(Error::UnorderedObject) => {
                // Replay at most once, and only on disorder. Invalid data and
                // interrupted work must not trigger another scan.
                self.checkpoint.rewind(start.len())?;
                self.input = start;
                seed.deserialize(self)
            }
            result => result,
        }
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn compare_json(&mut self, expected: CheckedJson<'_>) -> Result<(), Error> {
        use json_compare::COMPARE_STRIDE;

        let start = self.input;
        if let Some((candidate, rest)) = start.split_at_checked(expected.bytes.len()) {
            let mut remaining = start.len();
            for (left, right) in candidate
                .chunks(COMPARE_STRIDE)
                .zip(expected.bytes.chunks(COMPARE_STRIDE))
            {
                self.checkpoint.check(remaining)?;
                if left != right {
                    break;
                }
                remaining -= left.len();
            }
            if remaining == rest.len() {
                self.input = rest;
                return self.checkpoint.check(remaining);
            }
        }

        // Different bytes may still encode the same value (for example a
        // different map order or integer width). Normal writes byte-match.
        self.checkpoint.rewind(start.len())?;
        let mut right = Decoder {
            input: expected.bytes,
            depth: self.depth,
            checkpoint: Unchecked,
        };
        self.compare_json_value(&mut right, expected.room)?;
        self.checkpoint.check(self.input.len())
    }

    /// The normal writer emits keys in order. Validate those objects using
    /// only the previous borrowed key, recursively and without a key set.
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn ordered_json(&mut self, room: u8) -> Result<(), Error> {
        let byte = self.marker_byte()?;
        // Fixints, nil, and booleans have no body and are always valid JSON.
        if matches!(byte, 0..=0x7f | 0xe0..=0xff | 0xc0 | 0xc2 | 0xc3) {
            return Ok(());
        }
        let marker = Marker::from_u8(byte);
        match marker {
            FixArray(_) | Array16 | Array32 => {
                let room = room.checked_sub(1).ok_or(Error::Nesting)?;
                let len = self.len(marker)?;
                if len > self.input.len() {
                    return Err(Error::Invalid);
                }
                self.nested(|decoder| {
                    for _ in 0..len {
                        decoder.ordered_json(room)?;
                    }
                    Ok(())
                })
            }
            FixMap(_) | Map16 | Map32 => {
                let room = room.checked_sub(1).ok_or(Error::Nesting)?;
                let len = self.len(marker)?;
                if len > self.input.len() / 2 {
                    return Err(Error::Invalid);
                }
                self.nested(|decoder| {
                    use std::cmp::Ordering;

                    let mut previous: Option<&str> = None;
                    for _ in 0..len {
                        let marker = decoder.marker()?;
                        let key = decoder.text(marker)?;
                        if let Some(previous) = previous {
                            match previous.cmp(key) {
                                Ordering::Less => {}
                                Ordering::Equal => return Err(Error::Invalid),
                                Ordering::Greater => return Err(Error::UnorderedObject),
                            }
                        }
                        previous = Some(key);
                        decoder.ordered_json(room)?;
                    }
                    Ok(())
                })
            }
            _ => self.visit_marker(marker, CheckValue::new(room, None)),
        }
    }
}

impl<'de, C: DecodeCheckpoint> Deserializer<'de> for &mut Decoder<'de, C> {
    type Error = Error;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let marker = self.marker()?;
        self.visit_marker(marker, visitor)
    }

    fn deserialize_u128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_u128(u128::from_be_bytes(self.wide_integer()?))
    }

    fn deserialize_i128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_i128(i128::from_be_bytes(self.wide_integer()?))
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let marker = self.marker()?;
        visitor.visit_borrowed_str(self.text(marker)?)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let marker = self.marker()?;
        if !matches!(marker, Bin8 | Bin16 | Bin32) {
            return Err(Error::Invalid);
        }
        let len = self.len(marker)?;
        visitor.visit_borrowed_bytes(self.bytes(len)?)
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if self.peek()? == Null {
            self.checkpoint.check(self.input.len())?;
            self.take::<1>()?;
            visitor.visit_none()
        } else {
            self.nested(|decoder| visitor.visit_some(decoder))
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.nested(|decoder| visitor.visit_newtype_struct(decoder))
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        if self.marker()? != FixArray(0) {
            return Err(Error::Invalid);
        }
        self.nested(|_| visitor.visit_unit())
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let len = self.array_len()?;
        self.array(len, visitor)
    }

    fn deserialize_tuple<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        self.tuple(len, |seq| visitor.visit_seq(seq))
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.deserialize_tuple(len, visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.read_map(|map| visitor.visit_map(map))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.deserialize_map(visitor)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.read_enum(|variant| visitor.visit_enum(variant))
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char unit ignored_any
    }
}

pub(crate) struct Sequence<'a, 'de, C> {
    decoder: &'a mut Decoder<'de, C>,
    left: usize,
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
impl<'de, C: DecodeCheckpoint> Sequence<'_, 'de, C> {
    pub(crate) fn required<T: serde::Deserialize<'de>>(&mut self) -> Result<T, Error> {
        self.next_element()?.ok_or(Error::Invalid)
    }

    pub(crate) fn validate_json(
        &mut self,
        room: u8,
        expected: Option<&serde_json::Value>,
    ) -> Result<(), Error> {
        self.left = self.left.checked_sub(1).ok_or(Error::Invalid)?;
        self.decoder.validate_json(room, expected)
    }

    pub(crate) fn compare_json(&mut self, expected: CheckedJson<'_>) -> Result<(), Error> {
        self.left = self.left.checked_sub(1).ok_or(Error::Invalid)?;
        self.decoder.compare_json(expected)
    }

    /// Project one named struct variant; deserialize every other variant with
    /// the original enum's schema, without rereading its tag.
    pub(crate) fn project_variant<E: serde::Deserialize<'de>, T>(
        &mut self,
        name: &str,
        project: impl FnOnce(&mut Map<'_, 'de, C>) -> Result<T, Error>,
        typed: impl FnOnce(E) -> T,
    ) -> Result<T, Error> {
        self.left = self.left.checked_sub(1).ok_or(Error::Invalid)?;
        self.decoder.read_enum(|variant| {
            if variant.name == Some(name) {
                variant.name = None;
                variant.take_value()?.read_map(project)
            } else {
                E::deserialize(EnumAccessDeserializer::new(variant)).map(typed)
            }
        })
    }

    pub(crate) fn next_tuple<T>(
        &mut self,
        len: usize,
        read: impl FnOnce(&mut Sequence<'_, 'de, C>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.left = self.left.checked_sub(1).ok_or(Error::Invalid)?;
        self.decoder.tuple(len, read)
    }

    pub(crate) fn remaining_bytes(&self) -> &'de [u8] {
        self.decoder.input
    }
}

impl<'de, C: DecodeCheckpoint> SeqAccess<'de> for Sequence<'_, 'de, C> {
    type Error = Error;

    fn next_element_seed<S: DeserializeSeed<'de>>(
        &mut self,
        seed: S,
    ) -> Result<Option<S::Value>, Error> {
        if self.left == 0 {
            return Ok(None);
        }
        let value = seed.deserialize(&mut *self.decoder)?;
        self.left -= 1;
        Ok(Some(value))
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.left)
    }
}

pub(crate) struct Map<'a, 'de, C> {
    decoder: &'a mut Decoder<'de, C>,
    left: usize,
    value_pending: bool,
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
impl<'de, C: DecodeCheckpoint> Map<'_, 'de, C> {
    pub(crate) fn checked_json(&mut self, room: u8) -> Result<CheckedJson<'de>, Error> {
        if !self.value_pending {
            return Err(Error::Invalid);
        }
        let start = self.decoder.input;
        self.decoder.validate_json(room, None)?;
        self.value_pending = false;
        self.left -= 1;
        Ok(CheckedJson {
            bytes: &start[..start.len() - self.decoder.input.len()],
            room,
        })
    }
}

impl<'de, C: DecodeCheckpoint> MapAccess<'de> for Map<'_, 'de, C> {
    type Error = Error;

    fn next_key_seed<S: DeserializeSeed<'de>>(
        &mut self,
        seed: S,
    ) -> Result<Option<S::Value>, Error> {
        if self.value_pending {
            return Err(Error::Invalid);
        }
        if self.left == 0 {
            return Ok(None);
        }
        let key = seed.deserialize(&mut *self.decoder)?;
        self.value_pending = true;
        Ok(Some(key))
    }

    fn next_value_seed<S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, Error> {
        if !self.value_pending {
            return Err(Error::Invalid);
        }
        let value = seed.deserialize(&mut *self.decoder)?;
        self.value_pending = false;
        self.left -= 1;
        Ok(value)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.left)
    }
}

struct Variant<'a, 'de, C> {
    name: Option<&'de str>,
    body: Option<VariantBody<'a, 'de, C>>,
}

enum VariantBody<'a, 'de, C> {
    Unit,
    Value(&'a mut Decoder<'de, C>),
}

impl<'a, 'de, C: DecodeCheckpoint> Variant<'a, 'de, C> {
    fn read<T>(
        name: &'de str,
        body: VariantBody<'a, 'de, C>,
        read: impl FnOnce(&mut Self) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut variant = Self {
            name: Some(name),
            body: Some(body),
        };
        let value = read(&mut variant)?;
        if variant.name.is_some() || variant.body.is_some() {
            return Err(Error::Invalid);
        }
        Ok(value)
    }

    fn take_value(&mut self) -> Result<&'a mut Decoder<'de, C>, Error> {
        match self.body.take() {
            Some(VariantBody::Value(decoder)) => Ok(decoder),
            _ => Err(Error::Invalid),
        }
    }
}

impl<'de, C: DecodeCheckpoint> EnumAccess<'de> for &mut Variant<'_, 'de, C> {
    type Error = Error;
    type Variant = Self;

    fn variant_seed<S: DeserializeSeed<'de>>(self, seed: S) -> Result<(S::Value, Self), Error> {
        let name = self.name.take().ok_or(Error::Invalid)?;
        Ok((seed.deserialize(BorrowedStrDeserializer::new(name))?, self))
    }
}

impl<'de, C: DecodeCheckpoint> VariantAccess<'de> for &mut Variant<'_, 'de, C> {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Error> {
        match self.body.take() {
            Some(VariantBody::Unit) => Ok(()),
            _ => Err(Error::Invalid),
        }
    }

    fn newtype_variant_seed<S: DeserializeSeed<'de>>(self, seed: S) -> Result<S::Value, Error> {
        seed.deserialize(self.take_value()?)
    }

    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        self.take_value()?.deserialize_tuple(len, visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.take_value()?.deserialize_map(visitor)
    }
}
