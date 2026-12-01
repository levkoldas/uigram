//! Keep retained octets binary in storage and canonical Base64 in JSON.
use std::{fmt, mem::MaybeUninit};

use base64_simd::{Out, STANDARD};
use bytes::Bytes;
use serde::{Deserializer, Serializer, de};

// Only the final chunk can be padded. Reuse one stack buffer, including for
// serializers that stream Display chunks directly into the output.
const ENCODE_BLOCK_BYTES: usize = 3 * 1024;

struct Base64<'a>(&'a [u8]);

impl fmt::Display for Base64<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut buffer = [MaybeUninit::uninit(); STANDARD.encoded_length(ENCODE_BLOCK_BYTES)];
        for chunk in self.0.chunks(ENCODE_BLOCK_BYTES) {
            f.write_str(STANDARD.encode_as_str(chunk, Out::from_uninit_slice(&mut buffer)))?;
        }
        Ok(())
    }
}

pub(crate) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    if serializer.is_human_readable() {
        serializer.collect_str(&Base64(bytes))
    } else {
        serializer.serialize_bytes(bytes)
    }
}

/// Read fixed-size octets directly into an array, without an owned blob.
pub(crate) fn deserialize_fixed<'de, const N: usize, D: Deserializer<'de>>(
    de: D,
) -> Result<[u8; N], D::Error> {
    struct Fixed<const N: usize>(bool);

    impl<const N: usize> de::Visitor<'_> for Fixed<N> {
        type Value = [u8; N];

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            let form = if self.0 {
                "canonical Base64"
            } else {
                "native binary"
            };
            write!(f, "{N} bytes encoded as {form}")
        }

        fn visit_str<E: de::Error>(self, text: &str) -> Result<Self::Value, E> {
            if !self.0 {
                return Err(E::custom("expected fixed binary bytes, not text"));
            }
            if STANDARD.decoded_length(text.as_bytes()).ok() != Some(N) {
                return Err(E::custom("invalid fixed Base64 byte length"));
            }
            let mut bytes = [0; N];
            STANDARD
                .decode(text.as_bytes(), Out::from_slice(&mut bytes))
                .map_err(|_| E::custom("invalid fixed Base64 bytes"))?;
            Ok(bytes)
        }

        fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<Self::Value, E> {
            if self.0 {
                return Err(E::custom("expected Base64 text, not binary bytes"));
            }
            bytes
                .try_into()
                .map_err(|_| E::invalid_length(bytes.len(), &self))
        }
    }

    let human_readable = de.is_human_readable();
    de.deserialize_any(Fixed::<N>(human_readable))
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(de: D) -> Result<Bytes, D::Error> {
    deserialize_bounded::<{ usize::MAX }, _>(de)
}

pub(crate) fn deserialize_bounded<'de, const LIMIT: usize, D: Deserializer<'de>>(
    de: D,
) -> Result<Bytes, D::Error> {
    struct Blob<const LIMIT: usize>;

    impl<const LIMIT: usize> Blob<LIMIT> {
        fn check<E: de::Error>(len: usize) -> Result<(), E> {
            if len > LIMIT {
                Err(E::custom("byte payload exceeds its limit"))
            } else {
                Ok(())
            }
        }
    }

    impl<const LIMIT: usize> de::Visitor<'_> for Blob<LIMIT> {
        type Value = Bytes;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("canonical base64 text or native bytes")
        }

        fn visit_str<E: de::Error>(self, text: &str) -> Result<Bytes, E> {
            let invalid = |_| E::custom("invalid base64 byte payload");
            if LIMIT != usize::MAX {
                // Equal encoded lengths can represent different byte counts.
                Self::check(STANDARD.decoded_length(text.as_bytes()).map_err(invalid)?)?;
            }
            STANDARD
                .decode_to_vec(text)
                .map(Bytes::from)
                .map_err(invalid)
        }

        fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<Bytes, E> {
            Self::check(bytes.len())?;
            Ok(Bytes::copy_from_slice(bytes))
        }

        fn visit_byte_buf<E: de::Error>(self, bytes: Vec<u8>) -> Result<Bytes, E> {
            Self::check(bytes.len())?;
            Ok(bytes.into())
        }
    }

    // Serde may buffer an untagged variant before visiting this field; the
    // native byte versus string token survives buffering, the format flag may not.
    de.deserialize_any(Blob::<LIMIT>)
}

/// Check a retained blob's representation without owning its bytes.
#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(crate) struct CheckedBlob;

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
impl<'de> serde::Deserialize<'de> for CheckedBlob {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Check;

        impl de::Visitor<'_> for Check {
            type Value = CheckedBlob;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("canonical base64 text or native bytes")
            }

            fn visit_bytes<E: de::Error>(self, _: &[u8]) -> Result<CheckedBlob, E> {
                Ok(CheckedBlob)
            }

            fn visit_str<E: de::Error>(self, text: &str) -> Result<CheckedBlob, E> {
                STANDARD
                    .check(text.as_bytes())
                    .map(|()| CheckedBlob)
                    .map_err(|_| E::custom("invalid base64 byte payload"))
            }
        }

        de.deserialize_any(Check)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        codec::binary,
        event::{RawFormat, RawUpdate},
        transport::RawResponse,
    };

    #[test]
    fn fixed_digest_requires_exactly_one_canonical_byte_string() {
        #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
        struct Digest(
            #[serde(
                serialize_with = "serialize",
                deserialize_with = "deserialize_fixed::<32, _>"
            )]
            [u8; 32],
        );

        let digest = Digest([0xff; 32]);
        let text = serde_json::to_value(&digest).unwrap();
        let encoded = text.as_str().unwrap();
        assert_eq!(encoded, STANDARD.encode_to_string(digest.0));
        assert_eq!(
            serde_json::from_str::<Digest>(&text.to_string()).unwrap(),
            digest
        );
        for malformed in [
            serde_json::json!(digest.0),
            serde_json::json!(encoded.trim_end_matches('=')),
            serde_json::json!(STANDARD.encode_to_string([0xff; 31])),
            serde_json::json!(STANDARD.encode_to_string([0xff; 33])),
        ] {
            assert!(serde_json::from_value::<Digest>(malformed).is_err());
        }

        let mut bytes = Vec::new();
        assert_eq!(binary::append(&digest, &mut bytes, 34).unwrap(), 34);
        assert_eq!(&bytes[..2], &[rmp::Marker::Bin8.to_u8(), 32]);
        assert_eq!(binary::decode::<Digest>(&bytes).unwrap(), digest);
        bytes.clear();
        binary::append(&encoded, &mut bytes, usize::MAX).unwrap();
        assert!(binary::decode::<Digest>(&bytes).is_err());
        bytes.clear();
        binary::append(&digest.0, &mut bytes, usize::MAX).unwrap();
        assert!(binary::decode::<Digest>(&bytes).is_err());
        for len in [31, 33] {
            bytes.clear();
            let blob = Bytes::from(vec![0xff; len]);
            binary::append(&blob, &mut bytes, usize::MAX).unwrap();
            assert!(binary::decode::<Digest>(&bytes).is_err());
        }
    }

    #[test]
    fn wire_evidence_round_trips_non_utf8_in_json_and_messagepack() {
        let bytes = Bytes::from_static(&[0, 255, 10, 128]);
        let format = RawFormat::Mtproto { layer: 200 };
        let update = RawUpdate {
            format: format.clone(),
            bytes: bytes.clone(),
        };
        let reply = RawResponse { format, bytes };
        let json = serde_json::to_value((&update, &reply)).unwrap();
        assert_eq!(json[0]["bytes"], "AP8KgA==");
        assert_eq!(json[1]["bytes"], "AP8KgA==");
        assert_eq!(
            serde_json::from_value::<(RawUpdate, RawResponse)>(json).unwrap(),
            (update.clone(), reply.clone())
        );

        let mut bin = Vec::new();
        binary::append(&(&update, &reply), &mut bin, usize::MAX).unwrap();
        assert_eq!(
            binary::decode::<(RawUpdate, RawResponse)>(&bin).unwrap(),
            (update, reply)
        );
    }

    #[test]
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn raw_projection_requires_the_same_valid_fields_as_full_decode() {
        use crate::event::RawUpdateFields;
        use serde_json::json;

        let mut encoded = Vec::new();
        for (raw, valid) in [
            (json!({"format": "BotApi", "bytes": "AA=="}), true),
            (json!({"format": "BotApi", "bytes": "AB=="}), false),
            (json!({"format": "BotApi", "bytes": ["AA=="]}), false),
            (json!({"format": "BotApi"}), false),
            (json!({"format": "Unknown", "bytes": "AA=="}), false),
        ] {
            encoded.clear();
            binary::append(&raw, &mut encoded, 1024).unwrap();
            assert_eq!(binary::decode::<RawUpdate>(&encoded).is_ok(), valid);
            assert_eq!(
                binary::decode::<RawUpdateFields<CheckedBlob>>(&encoded).is_ok(),
                valid
            );
        }
    }

    #[test]
    fn blob_streaming_matches_canonical_padding_at_block_boundaries() {
        use base64::{Engine as _, engine::general_purpose::STANDARD as REFERENCE};

        let bytes: Bytes = (0..=u8::MAX)
            .cycle()
            .take(ENCODE_BLOCK_BYTES * 2 + 2)
            .collect::<Vec<_>>()
            .into();
        for len in [
            0,
            1,
            2,
            3,
            ENCODE_BLOCK_BYTES - 1,
            ENCODE_BLOCK_BYTES,
            ENCODE_BLOCK_BYTES + 1,
            ENCODE_BLOCK_BYTES + 2,
            bytes.len(),
        ] {
            let update = RawUpdate {
                format: RawFormat::Mtproto { layer: 1 },
                bytes: bytes.slice(..len),
            };
            let encoded = serde_json::to_vec(&update).unwrap();
            let tree: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(tree["bytes"], REFERENCE.encode(&update.bytes));
            assert_eq!(
                serde_json::from_slice::<RawUpdate>(&encoded).unwrap(),
                update
            );
        }
    }

    #[test]
    fn blob_rejects_old_integer_arrays_bad_padding_and_decoded_overflow() {
        fn decode<'de, D: Deserializer<'de>>(de: D) -> Result<Bytes, D::Error> {
            deserialize_bounded::<1, _>(de)
        }
        #[derive(serde::Deserialize)]
        struct SingleByte(#[serde(deserialize_with = "decode")] Bytes);

        let decoded = serde_json::from_str::<SingleByte>(r#""/w==""#).unwrap();
        assert_eq!(&decoded.0[..], &[255]);
        for invalid in ["[255]", r#""/x==""#, r#""/w""#, r#""/w===""#, r#""/ w==""#] {
            assert!(
                serde_json::from_str::<SingleByte>(invalid).is_err(),
                "{invalid}"
            );
        }
        // The overflowing value has the same encoded width as one byte.
        let Err(error) = serde_json::from_str::<SingleByte>(r#""//8=""#) else {
            panic!("accepted two decoded bytes under a one-byte limit");
        };
        assert!(error.to_string().contains("byte payload exceeds its limit"));

        let mut bin = Vec::new();
        binary::append(&Bytes::from_static(b"ab"), &mut bin, 4).unwrap();
        assert!(binary::decode::<SingleByte>(&bin).is_err());
    }
}
