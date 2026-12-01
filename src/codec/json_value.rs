//! Decode application JSON without treating any object key as a Serde token.
use std::{collections::BTreeMap, fmt, sync::Arc};

use serde::{Deserialize, Deserializer, de};
use serde_json::{Map, Number, Value, map::Entry};

pub(crate) fn deserialize<'de, D, T>(de: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    Decoded<T>: Deserialize<'de>,
{
    Decoded::<T>::deserialize(de).map(|value| value.0)
}

pub(crate) fn deserialize_option<'de, D, T>(de: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    Decoded<T>: Deserialize<'de>,
{
    Option::<Decoded<T>>::deserialize(de).map(|value| value.map(|value| value.0))
}

// This wrapper only participates in decoding. The public fields keep their
// native Rust types and use their usual Serialize implementations.
pub(crate) struct Decoded<T>(T);

impl<T> Decoded<T> {
    pub(crate) fn into_inner(self) -> T {
        self.0
    }
}

impl<'de> Deserialize<'de> for Decoded<Value> {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        de::DeserializeSeed::deserialize(ReadValue, de).map(Self)
    }
}

impl<'de> Deserialize<'de> for Decoded<Arc<Value>> {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        deserialize::<_, Value>(de).map(|value| Self(Arc::new(value)))
    }
}

impl<'de> Deserialize<'de> for Decoded<BTreeMap<String, Value>> {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        super::deserialize_unique_map_with::<_, _, _, { usize::MAX }>(de, ReadKey, ReadValue)
            .map(Self)
    }
}

impl<'de> Deserialize<'de> for Decoded<Vec<Value>> {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Array;
        impl<'de> de::Visitor<'de> for Array {
            type Value = Vec<Value>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON array")
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
                read_array(seq)
            }
        }
        de.deserialize_seq(Array).map(Self)
    }
}

#[derive(Clone, Copy)]
struct ReadKey;

impl<'de> de::DeserializeSeed<'de> for ReadKey {
    type Value = String;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<String, D::Error> {
        de.deserialize_str(self)
    }
}

impl de::Visitor<'_> for ReadKey {
    type Value = String;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON object name")
    }

    fn visit_str<E: de::Error>(self, key: &str) -> Result<String, E> {
        Ok(key.into())
    }

    fn visit_string<E: de::Error>(self, key: String) -> Result<String, E> {
        Ok(key)
    }
}

#[derive(Clone, Copy)]
struct ReadValue;

impl<'de> de::DeserializeSeed<'de> for ReadValue {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Value, D::Error> {
        de.deserialize_any(self)
    }
}

fn read_array<'de, A: de::SeqAccess<'de>>(mut seq: A) -> Result<Vec<Value>, A::Error> {
    // MessagePack knows the element count; cap speculative allocation because
    // each decoded Value can be much larger than its encoded token.
    let capacity = seq
        .size_hint()
        .unwrap_or_default()
        .min(4096 / size_of::<Value>());
    let mut values = Vec::with_capacity(capacity);
    while let Some(value) = seq.next_element_seed(ReadValue)? {
        values.push(value);
    }
    Ok(values)
}

impl<'de> de::Visitor<'de> for ReadValue {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Value, E> {
        Number::from_f64(value)
            .map(Value::Number)
            .ok_or_else(|| E::custom("non-finite JSON number"))
    }

    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.into()))
    }

    fn visit_string<E: de::Error>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }

    fn visit_seq<A: de::SeqAccess<'de>>(self, seq: A) -> Result<Value, A::Error> {
        read_array(seq).map(Value::Array)
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut entries: A) -> Result<Value, A::Error> {
        let mut object = Map::new();
        while let Some(key) = entries.next_key_seed(ReadKey)? {
            let Entry::Vacant(slot) = object.entry(key) else {
                return Err(de::Error::custom("duplicate JSON object key"));
            };
            slot.insert(entries.next_value_seed(self)?);
        }
        Ok(Value::Object(object))
    }
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(crate) use validation::CheckValue;

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
mod validation {
    use super::*;
    use crate::codec::RejectExtra;
    use serde::de::Error as _;
    use std::collections::HashSet;

    #[derive(Default)]
    struct UniqueKeys<'a> {
        small: [&'a str; 8],
        len: usize,
        wide: Option<HashSet<&'a str>>,
    }

    impl<'a> UniqueKeys<'a> {
        fn insert(&mut self, key: &'a str) -> bool {
            if let Some(wide) = &mut self.wide {
                return wide.insert(key);
            }
            if self.small[..self.len].contains(&key) {
                return false;
            }
            if let Some(slot) = self.small.get_mut(self.len) {
                *slot = key;
                self.len += 1;
            } else {
                let wide = self.wide.insert(HashSet::from(self.small));
                wide.insert(key);
            }
            true
        }
    }

    // Only mismatched key order needs a set. Seed it with the keys already
    // matched so this path cannot accept duplicates of the ordered prefix.
    #[cold]
    fn compare_unordered<'de, A: de::MapAccess<'de>>(
        mut entries: A,
        object: &Map<String, Value>,
        room: u8,
        prefix: usize,
        mut key: &'de str,
    ) -> Result<(), A::Error> {
        let mut seen = UniqueKeys::default();
        for previous in object.keys().take(prefix) {
            seen.insert(previous);
        }
        for index in prefix..object.len() {
            if index != prefix {
                key = entries
                    .next_key()?
                    .ok_or_else(|| A::Error::custom("short JSON object"))?;
            }
            if !seen.insert(key) {
                return Err(A::Error::custom("duplicate JSON object key"));
            }
            let child = object
                .get(key)
                .ok_or_else(|| A::Error::custom("unexpected JSON object key"))?;
            entries.next_value_seed(CheckValue::new(room, Some(child)))?;
        }
        entries.next_key_seed(RejectExtra(None))?;
        Ok(())
    }

    /// Validate a borrowed binary JSON value and optionally compare it
    /// against an existing tree, without materializing a second tree.
    pub(crate) struct CheckValue<'a> {
        room: u8,
        expected: Option<&'a Value>,
    }

    impl<'a> CheckValue<'a> {
        pub(crate) fn new(room: u8, expected: Option<&'a Value>) -> Self {
            Self { room, expected }
        }

        fn check<E: de::Error>(self, matches: impl FnOnce(&Value) -> bool) -> Result<(), E> {
            self.expected
                .is_none_or(matches)
                .then_some(())
                .ok_or_else(|| E::custom("JSON value does not match the queued occurrence"))
        }
    }

    impl<'de> de::DeserializeSeed<'de> for CheckValue<'_> {
        type Value = ();

        fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<(), D::Error> {
            de.deserialize_any(self)
        }
    }

    impl<'de> de::Visitor<'de> for CheckValue<'_> {
        type Value = ();

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON value within the nesting limit")
        }

        fn visit_bool<E: de::Error>(self, value: bool) -> Result<(), E> {
            self.check(|expected| expected.as_bool() == Some(value))
        }
        fn visit_i64<E: de::Error>(self, value: i64) -> Result<(), E> {
            self.check(|expected| expected.as_i64() == Some(value))
        }
        fn visit_u64<E: de::Error>(self, value: u64) -> Result<(), E> {
            self.check(|expected| expected.as_u64() == Some(value))
        }
        fn visit_unit<E: de::Error>(self) -> Result<(), E> {
            self.check(Value::is_null)
        }
        fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
            self.check(|expected| expected.as_str() == Some(value))
        }

        fn visit_f64<E: de::Error>(self, value: f64) -> Result<(), E> {
            if !value.is_finite() {
                return Err(E::custom("non-finite JSON number"));
            }
            self.check(|expected| {
                matches!(expected, Value::Number(number) if number.is_f64()
                    && number.as_f64().map(f64::to_bits) == Some(value.to_bits()))
            })
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
            let room = self
                .room
                .checked_sub(1)
                .ok_or_else(|| A::Error::custom("JSON nesting limit"))?;
            if let Some(expected) = self.expected {
                let array = expected
                    .as_array()
                    .ok_or_else(|| A::Error::custom("expected a JSON array"))?;
                if seq.size_hint().is_some_and(|len| len != array.len()) {
                    return Err(A::Error::custom("JSON array length does not match"));
                }
                for item in array {
                    seq.next_element_seed(CheckValue::new(room, Some(item)))?
                        .ok_or_else(|| A::Error::custom("short JSON array"))?;
                }
                seq.next_element_seed(RejectExtra(None))?;
            } else {
                while seq
                    .next_element_seed(CheckValue::new(room, None))?
                    .is_some()
                {}
            }
            Ok(())
        }

        fn visit_map<A: de::MapAccess<'de>>(self, mut entries: A) -> Result<(), A::Error> {
            let room = self
                .room
                .checked_sub(1)
                .ok_or_else(|| A::Error::custom("JSON nesting limit"))?;
            if let Some(expected) = self.expected {
                let object = expected
                    .as_object()
                    .ok_or_else(|| A::Error::custom("expected a JSON object"))?;
                if entries.size_hint().is_some_and(|len| len != object.len()) {
                    return Err(A::Error::custom("JSON object length does not match"));
                }
                // The queue and schedule normally serialize the same map in
                // the same order. Match keys and values in a single walk.
                for (index, (expected_key, child)) in object.iter().enumerate() {
                    let key: &str = entries
                        .next_key()?
                        .ok_or_else(|| A::Error::custom("short JSON object"))?;
                    if key != expected_key {
                        return compare_unordered(entries, object, room, index, key);
                    }
                    entries.next_value_seed(CheckValue::new(room, Some(child)))?;
                }
                entries.next_key_seed(RejectExtra(None))?;
            } else {
                let mut seen = UniqueKeys::default();
                while let Some(key) = entries.next_key::<&str>()? {
                    if !seen.insert(key) {
                        return Err(A::Error::custom("duplicate JSON object key"));
                    }
                    entries.next_value_seed(CheckValue::new(room, None))?;
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{binary, json_values_equal};

    #[test]
    fn messagepack_preserves_json_objects_but_rejects_lossy_values() {
        let value = serde_json::json!([{
            "$serde_json::private::RawValue": "null",
            "integer": u64::MAX,
            "offset": -0.0,
            "text": "日本語"
        }]);
        #[derive(Deserialize)]
        struct Payload(#[serde(deserialize_with = "deserialize_option")] Option<Vec<Value>>);

        let mut encoded = Vec::new();
        binary::append(&Some(value.as_array().unwrap()), &mut encoded, usize::MAX).unwrap();
        let Payload(body) = binary::decode(&encoded).unwrap();
        assert!(json_values_equal(&Value::Array(body.unwrap()), &value));

        // An array containing {"x": 1, "x": 2}.
        let duplicate = [0x91, 0x82, 0xa1, b'x', 1, 0xa1, b'x', 2];
        assert!(matches!(
            binary::decode::<Decoded<Value>>(&duplicate),
            Err(binary::Error::Invalid)
        ));
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            encoded.clear();
            binary::append(&[invalid], &mut encoded, usize::MAX).unwrap();
            assert!(matches!(
                binary::decode::<Decoded<Value>>(&encoded),
                Err(binary::Error::Invalid)
            ));
        }
    }

    #[test]
    fn messagepack_binary_tokens_cannot_stand_in_for_json_names_or_arrays() {
        // {"x": 1} with x encoded as a binary token rather than a string.
        let binary_key = [0x81, 0xc4, 1, b'x', 1];
        assert!(matches!(
            binary::decode::<Decoded<Value>>(&binary_key),
            Err(binary::Error::Invalid)
        ));
        assert!(matches!(
            binary::decode::<Decoded<BTreeMap<String, Value>>>(&binary_key),
            Err(binary::Error::Invalid)
        ));
        assert!(matches!(
            binary::decode::<Decoded<Vec<Value>>>(&[0xc4, 1, 1]),
            Err(binary::Error::Invalid)
        ));
    }

    #[test]
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn borrowed_validation_rejects_malformed_json_and_enforces_exact_depth() {
        let check = |bytes: &[u8], limit| {
            let mut wrapped = vec![0x91, 0x91];
            wrapped.extend_from_slice(bytes);
            let mut reader = binary::ArrayReader::new(&wrapped, 1)?;
            reader.next_tuple(1, |row| row.validate_json(limit, None))?;
            reader.finish()
        };
        let mut encoded = Vec::new();
        let value = serde_json::json!([{"value": -0.0, "unsigned": u64::MAX, "text": "日本語"}]);
        binary::append(&value, &mut encoded, 1024).unwrap();
        check(&encoded, 2).unwrap();
        assert!(check(&encoded, 1).is_err());
        for scalar in [0, 0x7f, 0xc0, 0xc2, 0xc3, 0xe0, 0xff] {
            check(&[scalar], 0).unwrap();
        }
        assert!(check(&[0xc1], 0).is_err());
        assert!(check(&[0x90], 0).is_err());

        let mut wide = vec![0x89];
        for key in b'a'..=b'i' {
            wide.extend_from_slice(&[0xa1, key, 1]);
        }
        check(&wide, 1).unwrap();
        wide.swap(2, 5);
        check(&wide, 1).unwrap();
        let last_key = wide.len() - 2;
        wide[last_key] = b'a';
        assert!(check(&wide, 1).is_err());

        for invalid in [
            &[0x91, 0x82, 0xa1, b'x', 1, 0xa1, b'x', 2][..],
            &[0x81, 0xc4, 1, b'x', 1],
            &[0xc4, 1, 1],
            &[0xa1, 0xff],
            &[0x91],
        ] {
            assert!(check(invalid, 2).is_err());
        }
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            encoded.clear();
            binary::append(&[invalid], &mut encoded, 1024).unwrap();
            assert!(check(&encoded, 2).is_err());
        }
    }

    #[test]
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn replay_of_a_nested_unordered_payload_respects_the_checkpoint_and_row_boundary() {
        // One tuple containing {"outer": {"b": 1, "a": 2}} and then 42.
        let bytes = [
            0x91, 0x92, 0x81, 0xa5, b'o', b'u', b't', b'e', b'r', 0x82, 0xa1, b'b', 1, 0xa1, b'a',
            2, 42,
        ];
        let mut rows = binary::ArrayReader::new(&bytes, 1).unwrap();
        let successor: u8 = rows
            .next_tuple(2, |row| {
                row.validate_json(2, None)?;
                row.required()
            })
            .unwrap();
        assert_eq!(successor, 42);
        rows.finish().unwrap();

        // The byte stride is larger than the input; only a rewind can
        // request a checkpoint. It must preserve the interruption error.
        let mut rows = binary::ArrayReader::new(&bytes, 1)
            .unwrap()
            .with_checkpoint(bytes.len(), || Err(binary::Error::Interrupted));
        assert!(matches!(
            rows.next_tuple(2, |row| row.validate_json(2, None)),
            Err(binary::Error::Interrupted)
        ));
    }

    #[test]
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn comparing_large_borrowed_values_preserves_the_following_field_and_checkpoint() {
        use serde::de::MapAccess as _;

        let text = "x".repeat(200_000);
        let variant = BTreeMap::from([("Internal", BTreeMap::from([("payload", &text)]))]);
        let mut queued = vec![0x91, 0x91];
        binary::append(&variant, &mut queued, usize::MAX).unwrap();
        let mut rows = binary::ArrayReader::new(&queued, 1).unwrap();
        let expected = rows
            .next_tuple(1, |row| {
                row.project_variant(
                    "Internal",
                    |fields| {
                        assert_eq!(fields.next_key::<&str>()?, Some("payload"));
                        fields.checked_json(0)
                    },
                    |(): ()| unreachable!(),
                )
            })
            .unwrap();
        rows.finish().unwrap();

        let mut retained = vec![0x91, 0x92];
        binary::append(&text, &mut retained, usize::MAX).unwrap();
        retained.push(42);
        let mut rows = binary::ArrayReader::new(&retained, 1).unwrap();
        let successor: u8 = rows
            .next_tuple(2, |row| {
                row.compare_json(expected)?;
                row.required()
            })
            .unwrap();
        assert_eq!(successor, 42);
        rows.finish().unwrap();
        let mut interrupted = binary::ArrayReader::new(&retained, 1)
            .unwrap()
            .with_checkpoint(128 * 1024, || Err(binary::Error::Interrupted));
        assert!(matches!(
            interrupted.next_tuple(2, |row| row.compare_json(expected)),
            Err(binary::Error::Interrupted)
        ));
    }

    #[test]
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn wire_comparison_preserves_number_types_signed_zero_and_object_identity() {
        let check = |bytes: &[u8], expected: &Value| {
            binary::decode_seed(bytes, CheckValue::new(4, Some(expected)))
        };
        // Unordered input still has the same JSON object identity.
        let unordered = [0x82, 0xa1, b'b', 1, 0xa1, b'a', 2];
        check(&unordered, &serde_json::json!({"a": 2, "b": 1})).unwrap();
        assert!(check(&unordered, &serde_json::json!({"a": 2, "b": 1, "c": null})).is_err());
        assert!(
            check(
                &[0x82, 0xa1, b'a', 2, 0xa1, b'a', 2],
                &serde_json::json!({"a": 2, "b": 1})
            )
            .is_err()
        );
        assert!(check(&[1], &serde_json::json!(1.0)).is_err());
        assert!(check(&[0x91, 1], &serde_json::json!([1, 2])).is_err());
        assert!(check(&[0x92, 1, 2], &serde_json::json!([1])).is_err());

        let mut encoded = Vec::new();
        binary::append(&-0.0_f64, &mut encoded, 64).unwrap();
        check(&encoded, &serde_json::json!(-0.0)).unwrap();
        assert!(check(&encoded, &serde_json::json!(0.0)).is_err());
    }

    #[test]
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn wire_objects_accept_reordered_suffixes_but_reject_duplicate_prefix_keys() {
        let keys = *b"abcdefghijkl";
        let expected = Value::Object(
            keys.into_iter()
                .map(|key| (char::from(key).to_string(), Value::from(key)))
                .collect(),
        );
        let wire = |keys: [u8; 12]| {
            let mut bytes = vec![0x8c];
            for key in keys {
                bytes.extend_from_slice(&[0xa1, key, key]);
            }
            bytes
        };
        let check = |bytes: &[u8]| binary::decode_seed(bytes, CheckValue::new(1, Some(&expected)));
        check(&wire(keys)).unwrap();

        let mut reordered = keys;
        reordered.swap(9, 11);
        check(&wire(reordered)).unwrap();
        let mut wrong_value = wire(reordered);
        *wrong_value.last_mut().unwrap() = 0xc0;
        assert!(check(&wrong_value).is_err());

        for misplaced in [b'a', b'l', b'x'] {
            let mut malformed = reordered;
            malformed[11] = misplaced;
            assert!(check(&wire(malformed)).is_err());
        }
    }
}
