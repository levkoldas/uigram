//! MessagePack writer with a shared byte and recursion budget.
use std::{
    fmt,
    io::{self, Write},
};

use rmp::{Marker, encode};
use serde::{
    Serialize,
    ser::{self, Serializer},
};

use super::{Error, MAX_DEPTH};
use crate::codec::reserve_buffer;

pub(super) enum Output<'a> {
    Bytes(&'a mut Vec<u8>),
    Count,
    Hash {
        digest: &'a mut crate::codec::DigestWriter,
        pending: Option<(Vec<u8>, usize)>,
    },
}

struct Sink<'a> {
    output: Output<'a>,
    remaining: usize,
}

#[derive(Clone, Copy)]
struct Patch(usize);

fn append(buffer: &mut Vec<u8>, bytes: &[u8], limit: usize) -> io::Result<()> {
    let new_len = buffer
        .len()
        .checked_add(bytes.len())
        .filter(|&n| n <= limit)
        .ok_or(io::ErrorKind::FileTooLarge)?;
    reserve_buffer(buffer, new_len, limit).map_err(|_| io::ErrorKind::OutOfMemory)?;
    buffer.extend_from_slice(bytes);
    Ok(())
}

impl Write for Sink<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.write_all(bytes)?;
        Ok(bytes.len())
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        let remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or(io::ErrorKind::FileTooLarge)?;
        match &mut self.output {
            Output::Bytes(out) => append(
                out,
                bytes,
                out.len()
                    .saturating_add(self.remaining)
                    .min(isize::MAX as usize),
            )?,
            Output::Count => {}
            Output::Hash { digest, pending } => match pending {
                Some((buffer, limit)) => append(buffer, bytes, *limit)?,
                None => digest.write_all(bytes)?,
            },
        }
        self.remaining = remaining;
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Sink<'_> {
    // Unknown lengths take a fixed five-byte header. Patch it in place instead
    // of using a separate unbounded Vec for each nested collection.
    fn begin(&mut self, marker: Marker) -> Result<Patch, Error> {
        let offset = match &mut self.output {
            Output::Bytes(bytes) => bytes.len(),
            Output::Count => 0,
            Output::Hash { pending, .. } => pending
                .get_or_insert_with(|| (Vec::new(), self.remaining.min(isize::MAX as usize)))
                .0
                .len(),
        };
        self.write_all(&[marker.to_u8(), 0, 0, 0, 0])
            .map_err(write_error)?;
        Ok(Patch(offset))
    }

    fn finish(&mut self, Patch(at): Patch, count: u32) -> Result<(), Error> {
        let length = count.to_be_bytes();
        match &mut self.output {
            Output::Bytes(bytes) => bytes[at + 1..at + 5].copy_from_slice(&length),
            Output::Count => {}
            Output::Hash { digest, pending } => {
                pending.as_mut().expect("unpatched digest block").0[at + 1..at + 5]
                    .copy_from_slice(&length);
                if at == 0 {
                    let (bytes, _) = pending.take().expect("outer patch owns the digest block");
                    digest.write_all(&bytes).map_err(|_| Error::Encoding)?;
                }
            }
        }
        Ok(())
    }
}

struct Encoder<'a> {
    sink: Sink<'a>,
    depth: usize,
    last_nil_at: Option<usize>,
}

pub(super) fn write(
    value: &(impl Serialize + ?Sized),
    output: Output<'_>,
    limit: usize,
) -> Result<usize, Error> {
    let mut encoder = Encoder {
        sink: Sink {
            output,
            remaining: limit,
        },
        depth: 0,
        last_nil_at: None,
    };
    value.serialize(&mut encoder)?;
    Ok(limit - encoder.sink.remaining)
}

fn length(len: usize) -> Result<u32, Error> {
    u32::try_from(len).map_err(|_| Error::Capacity)
}

fn write_error(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::FileTooLarge => Error::Capacity,
        io::ErrorKind::OutOfMemory => Error::Allocation,
        _ => Error::Encoding,
    }
}

fn written<T>(result: Result<T, encode::ValueWriteError>) -> Result<(), Error> {
    result.map(drop).map_err(|error| match error {
        encode::ValueWriteError::InvalidMarkerWrite(error)
        | encode::ValueWriteError::InvalidDataWrite(error) => write_error(error),
    })
}

impl<'a> Encoder<'a> {
    fn child<T: Serialize + ?Sized>(&mut self, value: &T, levels: usize) -> Result<(), Error> {
        self.check_depth(levels)?;
        self.depth += levels;
        let result = value.serialize(&mut *self);
        self.depth -= levels;
        result
    }

    fn check_depth(&self, levels: usize) -> Result<(), Error> {
        if self.depth + levels >= MAX_DEPTH {
            Err(Error::Nesting)
        } else {
            Ok(())
        }
    }

    fn variant(&mut self, variant: &str) -> Result<(), Error> {
        self.check_depth(1)?;
        written(encode::write_map_len(&mut self.sink, 1))?;
        self.serialize_str(variant)
    }

    fn container(
        &mut self,
        len: Option<usize>,
        map: bool,
        levels: usize,
    ) -> Result<Compound<'_, 'a>, Error> {
        self.check_depth(levels)?;
        let expected = len.map(length).transpose()?;
        let patch = if let Some(len) = expected {
            written(if map {
                encode::write_map_len(&mut self.sink, len)
            } else {
                encode::write_array_len(&mut self.sink, len)
            })?;
            // A value needs at least a marker byte, including nil.
            if u64::from(len) * if map { 2 } else { 1 } > self.sink.remaining as u64 {
                return Err(Error::Capacity);
            }
            None
        } else {
            Some(
                self.sink
                    .begin(if map { Marker::Map32 } else { Marker::Array32 })?,
            )
        };
        Ok(Compound {
            encoder: self,
            expected,
            patch,
            count: 0,
            levels,
            key_written: false,
        })
    }
}

impl<'s, 'a> Serializer for &'s mut Encoder<'a> {
    type Ok = ();
    type Error = Error;
    type SerializeSeq = Compound<'s, 'a>;
    type SerializeTuple = Self::SerializeSeq;
    type SerializeTupleStruct = Self::SerializeSeq;
    type SerializeTupleVariant = Self::SerializeSeq;
    type SerializeMap = Self::SerializeSeq;
    type SerializeStruct = Self::SerializeSeq;
    type SerializeStructVariant = Self::SerializeSeq;

    fn is_human_readable(&self) -> bool {
        false
    }
    fn serialize_bool(self, v: bool) -> Result<(), Error> {
        encode::write_bool(&mut self.sink, v).map_err(write_error)
    }
    fn serialize_i8(self, v: i8) -> Result<(), Error> {
        self.serialize_i64(i64::from(v))
    }
    fn serialize_i16(self, v: i16) -> Result<(), Error> {
        self.serialize_i64(i64::from(v))
    }
    fn serialize_i32(self, v: i32) -> Result<(), Error> {
        self.serialize_i64(i64::from(v))
    }
    fn serialize_i64(self, v: i64) -> Result<(), Error> {
        written(encode::write_sint(&mut self.sink, v))
    }
    fn serialize_i128(self, v: i128) -> Result<(), Error> {
        self.serialize_bytes(&v.to_be_bytes())
    }
    fn serialize_u8(self, v: u8) -> Result<(), Error> {
        self.serialize_u64(u64::from(v))
    }
    fn serialize_u16(self, v: u16) -> Result<(), Error> {
        self.serialize_u64(u64::from(v))
    }
    fn serialize_u32(self, v: u32) -> Result<(), Error> {
        self.serialize_u64(u64::from(v))
    }
    fn serialize_u64(self, v: u64) -> Result<(), Error> {
        written(encode::write_uint(&mut self.sink, v))
    }
    fn serialize_u128(self, v: u128) -> Result<(), Error> {
        self.serialize_bytes(&v.to_be_bytes())
    }
    fn serialize_f32(self, v: f32) -> Result<(), Error> {
        written(encode::write_f32(&mut self.sink, v))
    }
    fn serialize_f64(self, v: f64) -> Result<(), Error> {
        written(encode::write_f64(&mut self.sink, v))
    }
    fn serialize_char(self, v: char) -> Result<(), Error> {
        self.serialize_str(v.encode_utf8(&mut [0; 4]))
    }
    fn serialize_str(self, v: &str) -> Result<(), Error> {
        length(v.len())?;
        written(encode::write_str(&mut self.sink, v))
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<(), Error> {
        length(v.len())?;
        written(encode::write_bin(&mut self.sink, v))
    }
    fn serialize_unit(self) -> Result<(), Error> {
        let start = self.sink.remaining;
        encode::write_nil(&mut self.sink).map_err(write_error)?;
        self.last_nil_at = Some(start);
        Ok(())
    }
    fn serialize_none(self) -> Result<(), Error> {
        self.serialize_unit()
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<(), Error> {
        self.check_depth(1)?;
        written(encode::write_array_len(&mut self.sink, 0))
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Error> {
        let start = self.sink.remaining;
        self.child(value, 1)?;
        // Some has no framing of its own. A nil at the same byte position
        // would silently decode as None, including nested Some(None).
        if self.last_nil_at == Some(start) {
            return Err(Error::NullableOption);
        }
        Ok(())
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<(), Error> {
        self.serialize_str(variant)
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.child(value, 1)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.variant(variant)?;
        self.child(value, 1)
    }
    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Error> {
        self.container(len, false, 1)
    }
    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Error> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_struct(
        self,
        _: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Error> {
        self.serialize_tuple(len)
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Error> {
        self.variant(variant)?;
        self.container(Some(len), false, 2)
    }
    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Error> {
        self.container(len, true, 1)
    }
    fn serialize_struct(self, _: &'static str, len: usize) -> Result<Self::SerializeStruct, Error> {
        self.serialize_map(Some(len))
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, Error> {
        self.variant(variant)?;
        self.container(Some(len), true, 2)
    }
    fn collect_str<T: fmt::Display + ?Sized>(self, value: &T) -> Result<(), Error> {
        struct Format<'a, 'b> {
            sink: &'a mut Sink<'b>,
            length: u32,
            failed: Option<Error>,
        }
        impl fmt::Write for Format<'_, '_> {
            fn write_str(&mut self, text: &str) -> fmt::Result {
                if self.failed.is_some() {
                    return Err(fmt::Error);
                }
                let result = length(text.len()).and_then(|n| {
                    let next = self.length.checked_add(n).ok_or(Error::Capacity)?;
                    self.sink.write_all(text.as_bytes()).map_err(write_error)?;
                    Ok(next)
                });
                match result {
                    Ok(next) => {
                        self.length = next;
                        Ok(())
                    }
                    Err(error) => {
                        self.failed = Some(error);
                        Err(fmt::Error)
                    }
                }
            }
        }
        let patch = self.sink.begin(Marker::Str32)?;
        let mut format = Format {
            sink: &mut self.sink,
            length: 0,
            failed: None,
        };
        let result = fmt::write(&mut format, format_args!("{value}"));
        if let Some(error) = format.failed {
            return Err(error);
        }
        result.map_err(|_| Error::Encoding)?;
        let len = format.length;
        self.sink.finish(patch, len)
    }
}

struct Compound<'s, 'a> {
    encoder: &'s mut Encoder<'a>,
    expected: Option<u32>,
    patch: Option<Patch>,
    count: u32,
    levels: usize,
    key_written: bool,
}

impl Compound<'_, '_> {
    fn room(&self) -> Result<(), Error> {
        if self.count >= self.expected.unwrap_or(u32::MAX) {
            Err(Error::Encoding)
        } else {
            Ok(())
        }
    }

    fn item<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        self.room()?;
        self.encoder.child(value, self.levels)?;
        self.count += 1;
        Ok(())
    }

    fn complete(self) -> Result<(), Error> {
        if self.key_written || self.expected.is_some_and(|len| self.count != len) {
            return Err(Error::Encoding);
        }
        if let Some(patch) = self.patch {
            self.encoder.sink.finish(patch, self.count)?;
        }
        Ok(())
    }
}

macro_rules! seq {
    ($($trait:ident::$method:ident),+ $(,)?) => {$ (
        impl ser::$trait for Compound<'_, '_> {
            type Ok = ();
            type Error = Error;
            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> { self.item(value) }
            fn end(self) -> Result<(), Error> { self.complete() }
        }
    )+};
}
seq!(
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field,
    SerializeTupleVariant::serialize_field
);

impl ser::SerializeMap for Compound<'_, '_> {
    type Ok = ();
    type Error = Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Error> {
        self.room()?;
        if self.key_written {
            return Err(Error::Encoding);
        }
        self.encoder.child(key, self.levels)?;
        self.key_written = true;
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        if !self.key_written {
            return Err(Error::Encoding);
        }
        self.item(value)?;
        self.key_written = false;
        Ok(())
    }

    fn end(self) -> Result<(), Error> {
        self.complete()
    }
}

macro_rules! fields {
    ($($trait:ident),+ $(,)?) => {$ (
        impl ser::$trait for Compound<'_, '_> {
            type Ok = ();
            type Error = Error;
            fn serialize_field<T: Serialize + ?Sized>(&mut self, name: &'static str, value: &T) -> Result<(), Error> {
                self.room()?;
                (&mut *self.encoder).serialize_str(name)?;
                self.item(value)
            }
            fn end(self) -> Result<(), Error> { self.complete() }
        }
    )+};
}
fields!(SerializeStruct, SerializeStructVariant);
