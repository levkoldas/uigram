//! Shared encoding for typed values that cross a storage boundary.
use std::marker::PhantomData;

use serde::de::{SeqAccess, Visitor, value::SeqAccessDeserializer};
use serde::{
    Deserialize, Serialize,
    de::{DeserializeOwned, DeserializeSeed},
};

use super::MAX_JSON_DEPTH;

mod decode;
mod encode;
#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(crate) use decode::{ArrayReader, CheckedJson, DecodeCheckpoint, Sequence};
use encode::Output;

// Externally tagged enums can add a container relative to JSON.
const MAX_DEPTH: usize = MAX_JSON_DEPTH as usize * 2 + 2;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("binary value exceeds its byte limit")]
    Capacity,
    #[error("could not allocate the bounded binary value")]
    Allocation,
    #[error("binary value exceeds its nesting limit")]
    Nesting,
    #[error("value cannot be encoded as MessagePack")]
    Encoding,
    #[error("MessagePack cannot distinguish a present nil value from None; use a tagged enum")]
    NullableOption,
    #[error("invalid MessagePack value")]
    Invalid,
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    #[error("binary decoding was interrupted")]
    Interrupted,
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    #[error("binary object keys are out of order")]
    UnorderedObject,
}

impl serde::ser::Error for Error {
    fn custom<T: std::fmt::Display>(_: T) -> Self {
        Self::Encoding
    }
}

impl serde::de::Error for Error {
    fn custom<T: std::fmt::Display>(_: T) -> Self {
        Self::Invalid
    }
}

/// Append one value; `limit` bounds newly appended bytes, excluding any prefix.
pub(crate) fn append<T: Serialize + ?Sized>(
    value: &T,
    out: &mut Vec<u8>,
    limit: usize,
) -> Result<usize, Error> {
    let start = out.len();
    let result = encode::write(value, Output::Bytes(out), limit);
    if result.is_err() {
        out.truncate(start);
    }
    result
}

/// Measure an already-formed typed value without allocating or reading blob bodies.
pub(crate) fn serialized_size<T: Serialize + ?Sized>(
    value: &T,
    limit: usize,
) -> Result<usize, Error> {
    encode::write(value, Output::Count, limit)
}

/// Hash the compact representation while enforcing its byte and nesting bounds.
pub(crate) fn digest<T: Serialize + ?Sized>(value: &T, limit: usize) -> Result<[u8; 32], Error> {
    let mut digest = super::DigestWriter::default();
    encode::write(
        value,
        Output::Hash {
            digest: &mut digest,
            pending: None,
        },
        limit,
    )?;
    Ok(digest.finish())
}

/// A positional row is an actual array, never a binary byte sequence.
pub(crate) struct ArrayRow<T>(pub(crate) T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for ArrayRow<T> {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct ReadArray<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for ReadArray<T> {
            type Value = ArrayRow<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a compact array row")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
                T::deserialize(SeqAccessDeserializer::new(seq)).map(ArrayRow)
            }
        }

        de.deserialize_seq(ReadArray(PhantomData))
    }
}

pub(crate) fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, Error> {
    decode_seed(body, PhantomData::<T>)
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(crate) fn decode_with_checkpoint<T: DeserializeOwned>(
    body: &[u8],
    stride: usize,
    check: impl FnMut() -> Result<(), Error>,
) -> Result<T, Error> {
    decode::from_seed_with_checkpoint(body, PhantomData::<T>, stride, check)
}

pub(crate) fn decode_seed<'de, S: DeserializeSeed<'de>>(
    body: &'de [u8],
    seed: S,
) -> Result<S::Value, Error> {
    decode::from_seed(body, seed)
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, collections::BTreeMap};

    use super::*;
    use rmp::Marker;
    use serde::{Serializer, ser::SerializeSeq};

    struct Entries<'a> {
        visits: &'a Cell<u32>,
        count: u32,
    }

    impl Serialize for Entries<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut seq = serializer.serialize_seq(None)?;
            for i in 0..self.count {
                self.visits.set(i + 1);
                seq.serialize_element(&i)?;
            }
            seq.end()
        }
    }

    #[test]
    fn unknown_sequence_stops_at_the_budget_instead_of_buffering_the_remainder() {
        let visits = Cell::new(0);
        let input = Entries {
            visits: &visits,
            count: 10_000,
        };
        let mut bytes = vec![0xaa];
        // Five bytes of framing and three one-byte values fit.
        assert!(matches!(
            append(&input, &mut bytes, 8),
            Err(Error::Capacity)
        ));
        assert_eq!(visits.get(), 4);
        assert_eq!(bytes, [0xaa]);
        visits.set(0);
        assert!(matches!(serialized_size(&input, 8), Err(Error::Capacity)));
        assert_eq!(visits.get(), 4);
    }

    #[test]
    fn impossible_known_collection_length_stops_before_visiting_elements() {
        struct Known<'a>(&'a Cell<bool>);
        impl Serialize for Known<'_> {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut seq = serializer.serialize_seq(Some(16))?;
                self.0.set(true);
                for _ in 0..16 {
                    seq.serialize_element(&())?;
                }
                seq.end()
            }
        }
        let visited = Cell::new(false);
        let input = Known(&visited);
        let mut bytes = vec![0xaa];
        assert!(matches!(
            append(&input, &mut bytes, 18),
            Err(Error::Capacity)
        ));
        assert_eq!(bytes, [0xaa]);
        assert!(!visited.get());
        assert_eq!(append(&input, &mut bytes, 19).unwrap(), 19);
        assert_eq!(decode::<Vec<()>>(&bytes[1..]).unwrap(), [(); 16]);
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Flattened {
        title: String,
        #[serde(flatten)]
        data: BTreeMap<String, Vec<u64>>,
    }

    #[test]
    fn unknown_map_counting_and_encoding_match_at_the_exact_limit() {
        let value = Flattened {
            title: "compile".into(),
            data: BTreeMap::from([("durations".into(), vec![5, 1024, u64::MAX])]),
        };
        let size = serialized_size(&value, usize::MAX).unwrap();
        let mut bytes = Vec::new();
        assert_eq!(append(&value, &mut bytes, size).unwrap(), size);
        assert_eq!(decode::<Flattened>(&bytes).unwrap(), value);
        assert!(matches!(
            serialized_size(&value, size - 1),
            Err(Error::Capacity)
        ));
        use sha2::{Digest, Sha256};
        // A known-length prefix and suffix surround the unknown-length map.
        let value = ("prefix", value, 42u8);
        bytes.clear();
        let size = append(&value, &mut bytes, usize::MAX).unwrap();
        let expected: [u8; 32] = Sha256::digest(bytes).into();
        assert_eq!(digest(&value, size).unwrap(), expected);
        assert!(matches!(digest(&value, size - 1), Err(Error::Capacity)));
    }

    struct Formatted<'a>(&'a Cell<usize>);

    impl std::fmt::Display for Formatted<'_> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            for i in 1..=16 {
                self.0.set(i);
                f.write_str("é")?;
            }
            Ok(())
        }
    }

    impl Serialize for Formatted<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.collect_str(self)
        }
    }

    #[test]
    fn streamed_display_uses_utf8_byte_limits_and_roundtrips() {
        let visits = Cell::new(0);
        let value = Formatted(&visits);
        let mut bytes = Vec::new();
        assert!(matches!(
            append(&value, &mut bytes, 7),
            Err(Error::Capacity)
        ));
        assert_eq!(visits.get(), 2);
        assert!(bytes.is_empty());
        let size = serialized_size(&value, 37).unwrap();
        assert_eq!(append(&value, &mut bytes, size).unwrap(), 37);
        assert_eq!(decode::<String>(&bytes).unwrap(), "é".repeat(16));
    }

    #[test]
    fn decoder_rejects_a_truncated_collection_or_trailing_value() {
        assert!(matches!(
            decode::<Vec<u8>>(&[0xdd, 0, 0, 1, 0, 0]),
            Err(Error::Invalid)
        ));
        assert!(matches!(decode::<u8>(&[0, 0]), Err(Error::Invalid)));

        // The child array ends before the next string, even if a word of
        // single-byte integers is followed by a trailing scalar.
        let value = ([7u8; 16], "next");
        let mut bytes = Vec::new();
        append(&value, &mut bytes, 64).unwrap();
        assert_eq!(
            decode::<([u8; 16], String)>(&bytes).unwrap(),
            (value.0, value.1.into())
        );
        bytes.push(0);
        assert!(matches!(
            decode::<([u8; 16], String)>(&bytes),
            Err(Error::Invalid)
        ));
    }

    #[test]
    fn binary_text_and_sequences_are_distinct() {
        let text = [0xa1, b'x'];
        let blob = [0xc4, 1, b'x'];
        assert_eq!(decode_seed(&text, PhantomData::<&str>).unwrap(), "x");
        assert_eq!(decode_seed(&blob, PhantomData::<&[u8]>).unwrap(), b"x");
        assert!(matches!(decode::<String>(&blob), Err(Error::Invalid)));
        assert!(matches!(decode::<Vec<u8>>(&blob), Err(Error::Invalid)));
        assert!(matches!(
            decode_seed(&text, PhantomData::<&[u8]>),
            Err(Error::Invalid)
        ));
        assert!(matches!(
            decode_seed(&[0xa1, 0xff], PhantomData::<&[u8]>),
            Err(Error::Invalid)
        ));
    }

    #[test]
    fn wide_integers_require_a_sixteen_byte_payload_and_preserve_their_bits() {
        let values = (i128::MIN, -1_i128, i128::MAX, 0_u128, u128::MAX);
        let mut bytes = Vec::new();
        append(&values, &mut bytes, usize::MAX).unwrap();
        assert_eq!(
            decode::<(i128, i128, i128, u128, u128)>(&bytes).unwrap(),
            values
        );
        assert!(matches!(decode::<u128>(&[0xff]), Err(Error::Invalid)));
        assert!(matches!(decode::<u128>(&[1]), Err(Error::Invalid)));
        assert!(matches!(
            decode::<i128>(&[0xc4, 1, 0xff]),
            Err(Error::Invalid)
        ));
    }

    #[test]
    fn tagged_payloads_cannot_be_read_as_unit_variants() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        enum Change {
            Clear,
            Set(()),
            Update(u8, bool),
        }
        let values = [Change::Clear, Change::Set(()), Change::Update(1, true)];
        let mut bytes = Vec::new();
        append(&values, &mut bytes, usize::MAX).unwrap();
        assert_eq!(decode::<[Change; 3]>(&bytes).unwrap(), values);
        bytes.clear();
        append(&BTreeMap::from([("Clear", ())]), &mut bytes, usize::MAX).unwrap();
        assert!(matches!(decode::<Change>(&bytes), Err(Error::Invalid)));
    }

    #[test]
    fn present_nil_cannot_round_trip_as_none_or_share_its_digest() {
        let absent: Option<Option<u8>> = None;
        let mut bytes = Vec::new();
        append(&absent, &mut bytes, 1).unwrap();
        assert_eq!(decode::<Option<Option<u8>>>(&bytes).unwrap(), absent);
        assert_eq!(bytes, [Marker::Null.to_u8()]);

        for error in [
            append(&Some(None::<u8>), &mut bytes, 1).unwrap_err(),
            append(&Some(serde_json::Value::Null), &mut bytes, 1).unwrap_err(),
            serialized_size(&Some(()), 1).unwrap_err(),
            digest(&Some(None::<u8>), 1).unwrap_err(),
        ] {
            assert!(matches!(error, Error::NullableOption));
        }
        assert_eq!(bytes, [Marker::Null.to_u8()]);

        bytes.clear();
        let value = Some([None, Some(0u8), None]);
        append(&value, &mut bytes, 4).unwrap();
        assert_eq!(decode::<Option<[Option<u8>; 3]>>(&bytes).unwrap(), value);
    }

    struct Nested(usize);
    impl Serialize for Nested {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            if self.0 == 0 {
                serializer.serialize_unit()
            } else {
                let mut seq = serializer.serialize_seq(Some(1))?;
                seq.serialize_element(&Nested(self.0 - 1))?;
                seq.end()
            }
        }
    }

    #[test]
    fn nesting_is_bounded_during_encoding_and_decoding() {
        let mut bytes = Vec::new();
        let deep = Nested(MAX_DEPTH);
        assert!(matches!(
            append(&deep, &mut bytes, usize::MAX),
            Err(Error::Nesting)
        ));
        assert!(bytes.is_empty());
        assert!(matches!(
            serialized_size(&deep, usize::MAX),
            Err(Error::Nesting)
        ));
        bytes.resize(MAX_DEPTH, Marker::FixArray(1).to_u8());
        bytes.push(Marker::Null.to_u8());
        assert!(matches!(
            decode::<serde::de::IgnoredAny>(&bytes),
            Err(Error::Nesting)
        ));
        // An empty container at the limit still consumes one level.
        bytes.truncate(MAX_DEPTH - 1);
        bytes.push(Marker::FixArray(0).to_u8());
        assert!(matches!(
            decode::<serde::de::IgnoredAny>(&bytes),
            Err(Error::Nesting)
        ));
        assert!(decode::<serde::de::IgnoredAny>(&bytes[1..]).is_ok());
    }
}
