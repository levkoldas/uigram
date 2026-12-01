use std::{
    cell::Cell,
    collections::{BTreeMap, TryReserveError, btree_map::Entry},
    io::{self, Write},
};

use serde_json::{Serializer, Value};
use sha2::{Digest, Sha256};

pub(crate) mod binary;
pub(crate) mod blob;
mod json_bytes;
pub(crate) mod json_value;
pub(crate) use json_bytes::JsonByteFormatter;

// Serde JSON's typed decoder starts with 128 levels and rejects the container
// that exhausts the budget. An archive record's payload is decoded on its own.
pub(crate) const MAX_JSON_DEPTH: u8 = 127;

// serde_json silently turns nonfinite numbers into null. Reject them at
// typed fields so neither a required number nor an optional Some is lost.
fn check_finite<E: serde::ser::Error>(value: f64) -> Result<(), E> {
    if value.is_finite() {
        Ok(())
    } else {
        Err(E::custom("nonfinite floating-point value"))
    }
}

pub(crate) fn serialize_finite<S: serde::Serializer>(
    value: &f64,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    check_finite(*value)?;
    serializer.serialize_f64(*value)
}

pub(crate) fn serialize_optional_finite<S: serde::Serializer>(
    value: &Option<f64>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match value {
        Some(value) => {
            check_finite(*value)?;
            serializer.serialize_some(value)
        }
        None => serializer.serialize_none(),
    }
}

pub(crate) fn hex_pair(byte: u8) -> [u8; 2] {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    [DIGITS[(byte >> 4) as usize], DIGITS[(byte & 15) as usize]]
}

/// Format lowercase hex into the final string, with one allocation for a digest.
pub(crate) fn prefixed_hex(prefix: &str, bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(prefix.len() + bytes.len() * 2);
    encoded.push_str(prefix);
    for &byte in bytes {
        let [high, low] = hex_pair(byte);
        encoded.push(char::from(high));
        encoded.push(char::from(low));
    }
    encoded
}

/// Compare canonical lowercase hex directly, without formatting a new string.
pub(crate) fn matches_hex(encoded: &str, bytes: &[u8]) -> bool {
    let (pairs, tail) = encoded.as_bytes().as_chunks::<2>();
    tail.is_empty()
        && pairs.len() == bytes.len()
        && pairs
            .iter()
            .zip(bytes)
            .all(|(&pair, &byte)| pair == hex_pair(byte))
}

/// Decode named JSON fields without accepting Serde's positional struct form.
#[cfg(feature = "archive")]
pub(crate) fn decode_object<'a, T: serde::Deserialize<'a>>(
    mut de: serde_json::Deserializer<impl serde_json::de::Read<'a>>,
) -> Result<T, serde_json::Error> {
    let value = crate::model::deserialize_tagged_map(&mut de)?;
    de.end()?;
    Ok(value)
}

/// Build a durable map without silently replacing the value of a repeated key.
pub(crate) fn deserialize_unique_map<'de, D, K, V>(de: D) -> Result<BTreeMap<K, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    K: Ord + serde::Deserialize<'de>,
    V: serde::Deserialize<'de>,
{
    deserialize_bounded_unique_map::<_, _, _, { usize::MAX }>(de)
}

pub(crate) fn deserialize_bounded_unique_map<'de, D, K, V, const LIMIT: usize>(
    de: D,
) -> Result<BTreeMap<K, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    K: Ord + serde::Deserialize<'de>,
    V: serde::Deserialize<'de>,
{
    deserialize_unique_map_with::<_, _, _, LIMIT>(
        de,
        std::marker::PhantomData::<K>,
        std::marker::PhantomData::<V>,
    )
}

fn deserialize_unique_map_with<'de, D, K, V, const LIMIT: usize>(
    de: D,
    key: K,
    value: V,
) -> Result<BTreeMap<K::Value, V::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
    K: Copy + serde::de::DeserializeSeed<'de>,
    K::Value: Ord,
    V: Copy + serde::de::DeserializeSeed<'de>,
{
    struct Unique<K, V, const LIMIT: usize> {
        key: K,
        value: V,
    }

    impl<'de, K, V, const LIMIT: usize> serde::de::Visitor<'de> for Unique<K, V, LIMIT>
    where
        K: Copy + serde::de::DeserializeSeed<'de>,
        K::Value: Ord,
        V: Copy + serde::de::DeserializeSeed<'de>,
    {
        type Value = BTreeMap<K::Value, V::Value>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a map with unique keys")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut entries: A,
        ) -> Result<Self::Value, A::Error> {
            if entries.size_hint().is_some_and(|len| len > LIMIT) {
                return Err(serde::de::Error::custom("map exceeded its item limit"));
            }
            let mut map = BTreeMap::new();
            while map.len() < LIMIT {
                let Some(key) = entries.next_key_seed(self.key)? else {
                    return Ok(map);
                };
                let Entry::Vacant(slot) = map.entry(key) else {
                    return Err(serde::de::Error::custom("duplicate durable map key"));
                };
                slot.insert(entries.next_value_seed(self.value)?);
            }
            entries.next_key_seed(RejectExtra(None))?;
            Ok(map)
        }
    }

    de.deserialize_map(Unique::<_, _, LIMIT> { key, value })
}

/// Reject an extra collection item without decoding it.
pub(crate) struct RejectExtra<'a>(pub(crate) Option<&'a mut bool>);

impl<'de> serde::de::DeserializeSeed<'de> for RejectExtra<'_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, _: D) -> Result<(), D::Error> {
        if let Some(excess) = self.0 {
            *excess = true;
        }
        Err(serde::de::Error::custom(
            "collection exceeded its item limit",
        ))
    }
}

/// Check serialized size without allocating a second copy of a large payload.
pub(crate) fn check_size(
    value: &impl serde::Serialize,
    limit: usize,
) -> Result<(), serde_json::Error> {
    serialized_size(value, limit).map(|_| ())
}

/// Measure the exact bounded JSON length without retaining the serialized bytes.
pub(crate) fn serialized_size(
    value: &impl serde::Serialize,
    limit: usize,
) -> Result<usize, serde_json::Error> {
    let size = SizeWriter::new(limit);
    value.serialize(&mut Serializer::with_formatter(
        &size,
        JsonByteFormatter::measuring(&size),
    ))?;
    Ok(limit - size.remaining())
}

/// Serialize once while enforcing the bound, including custom Serialize impls.
pub(crate) fn encode_bounded(
    value: &impl serde::Serialize,
    limit: usize,
) -> Result<Vec<u8>, serde_json::Error> {
    let mut output = Vec::new();
    append_bounded(value, &mut output, limit)?;
    Ok(output)
}

/// Append compact JSON within the limit, leaving the prefix intact on error.
pub(crate) fn append_bounded(
    value: &impl serde::Serialize,
    output: &mut Vec<u8>,
    limit: usize,
) -> Result<(), serde_json::Error> {
    let start = output.len();
    let result = write_json(value, BoundedBuffer::new(output, limit));
    if result.is_err() {
        output.truncate(start);
    }
    result
}

pub(crate) fn write_bounded(
    value: &impl serde::Serialize,
    output: &mut (impl Write + ?Sized),
    limit: usize,
) -> Result<(), serde_json::Error> {
    write_json(value, BoundedWriter::new(output, limit))
}

fn write_json(value: &impl serde::Serialize, output: impl Write) -> Result<(), serde_json::Error> {
    value.serialize(&mut Serializer::with_formatter(
        output,
        JsonByteFormatter::default(),
    ))
}

struct MatchBytes<'a>(Option<&'a [u8]>);

impl Write for MatchBytes<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.and_then(|remaining| remaining.strip_prefix(bytes));
        if self.0.is_none() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Compare formatted text without allocating a temporary string.
#[cfg(feature = "telegram")]
pub(crate) fn matches_format(value: std::fmt::Arguments<'_>, expected: &str) -> bool {
    let mut compare = MatchBytes(Some(expected.as_bytes()));
    compare.write_fmt(value).is_ok() && matches!(compare.0, Some([]))
}

/// Compare canonical JSON without allocating a second copy of it.
pub(crate) fn matches_json(
    value: &impl serde::Serialize,
    expected: &[u8],
) -> Result<bool, serde_json::Error> {
    let mut compare = MatchBytes(Some(expected));
    match write_json(value, &mut compare) {
        Ok(()) => Ok(matches!(compare.0, Some([]))),
        // Avoid serializing the rest of a large record after a mismatch.
        Err(error)
            if compare.0.is_none() && error.io_error_kind() == Some(io::ErrorKind::InvalidData) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

/// Compare JSON without serializing it. Keep signed zero distinct and do not
/// use the decoder's nesting limit as an equality rule for caller-built values.
pub(crate) fn json_values_equal(left: &Value, right: &Value) -> bool {
    type Pair<'a> = (&'a Value, &'a Value);
    type Pairs<I> = std::iter::Zip<I, I>;
    enum Children<'a> {
        Array(Pairs<std::slice::Iter<'a, Value>>),
        Object(Pairs<serde_json::map::Iter<'a>>),
    }
    impl<'a> Iterator for Children<'a> {
        type Item = Result<Pair<'a>, ()>;

        fn next(&mut self) -> Option<Self::Item> {
            match self {
                Self::Array(items) => items.next().map(Ok),
                Self::Object(fields) => fields
                    .next()
                    .map(|((ka, a), (kb, b))| (ka == kb).then_some((a, b)).ok_or(())),
            }
        }
    }

    fn same_leaf(left: &Value, right: &Value) -> bool {
        match (left, right) {
            (Value::Number(a), Value::Number(b)) => {
                a == b
                    && (!a.is_f64() || a.as_f64().map(f64::to_bits) == b.as_f64().map(f64::to_bits))
            }
            _ => left == right,
        }
    }

    fn node<'a>(a: &'a Value, b: &'a Value) -> Result<Option<Children<'a>>, ()> {
        match (a, b) {
            (Value::Array(a), Value::Array(b)) => (a.len() == b.len())
                .then(|| Some(Children::Array(a.iter().zip(b))))
                .ok_or(()),
            (Value::Object(a), Value::Object(b)) => (a.len() == b.len())
                .then(|| Some(Children::Object(a.iter().zip(b))))
                .ok_or(()),
            _ => same_leaf(a, b).then_some(None).ok_or(()),
        }
    }

    #[cold]
    fn compare_deep(children: Children<'_>) -> bool {
        // Keep one iterator per active container, not one entry per child.
        let mut stack = vec![children];
        while let Some(children) = stack.last_mut() {
            match children.next() {
                None => {
                    stack.pop();
                }
                Some(Ok((a, b))) => match node(a, b) {
                    Ok(Some(children)) => stack.push(children),
                    Ok(None) => {}
                    Err(()) => return false,
                },
                Some(Err(())) => return false,
            }
        }
        true
    }

    fn compare(left: &Value, right: &Value, room: u8) -> bool {
        // Persistable trees use direct iterator loops, without materializing frames.
        match (left, right) {
            (Value::Array(a), Value::Array(b)) => {
                a.len() == b.len()
                    && if room == 0 {
                        compare_deep(Children::Array(a.iter().zip(b)))
                    } else {
                        a.iter().zip(b).all(|(a, b)| compare(a, b, room - 1))
                    }
            }
            (Value::Object(a), Value::Object(b)) => {
                a.len() == b.len()
                    && if room == 0 {
                        compare_deep(Children::Object(a.iter().zip(b)))
                    } else {
                        a.iter()
                            .zip(b)
                            .all(|((ka, a), (kb, b))| ka == kb && compare(a, b, room - 1))
                    }
            }
            _ => same_leaf(left, right),
        }
    }
    std::ptr::eq(left, right) || compare(left, right, MAX_JSON_DEPTH)
}

/// Hash the bounded JSON representation without materializing its bytes.
pub(crate) fn json_digest(
    value: &impl serde::Serialize,
    limit: usize,
) -> Result<[u8; 32], serde_json::Error> {
    let mut writer = DigestWriter::default();
    write_bounded(value, &mut writer, limit)?;
    Ok(writer.finish())
}

#[derive(Default)]
pub(crate) struct DigestWriter(Sha256);

impl DigestWriter {
    pub(crate) fn finish(self) -> [u8; 32] {
        self.0.finalize().into()
    }
}

impl Write for DigestWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("serialized size limit exceeded")]
pub(crate) struct LimitExceeded;

fn remaining_after(remaining: usize, count: usize) -> io::Result<usize> {
    remaining
        .checked_sub(count)
        .ok_or_else(|| io::Error::new(io::ErrorKind::FileTooLarge, LimitExceeded))
}

pub(crate) struct SizeWriter(Cell<usize>);

impl SizeWriter {
    pub(crate) fn new(limit: usize) -> Self {
        Self(Cell::new(limit))
    }

    pub(crate) fn remaining(&self) -> usize {
        self.0.get()
    }

    fn consume(&self, bytes: usize) -> io::Result<()> {
        self.0.set(remaining_after(self.remaining(), bytes)?);
        Ok(())
    }
}

impl Write for &SizeWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.consume(bytes.len())?;
        Ok(bytes.len())
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.consume(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) struct BoundedWriter<W> {
    inner: W,
    remaining: usize,
}

impl<W> BoundedWriter<W> {
    pub(crate) fn new(inner: W, remaining: usize) -> Self {
        Self { inner, remaining }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.remaining
    }
}

impl<W: Write> Write for BoundedWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        remaining_after(self.remaining, bytes.len())?;
        let written = self.inner.write(bytes)?;
        self.remaining -= written;
        Ok(written)
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        // A failed write_all may have written a prefix without reporting its
        // length. Reserve the whole chunk so even retries cannot exceed the cap.
        self.remaining = remaining_after(self.remaining, bytes.len())?;
        self.inner.write_all(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Grow geometrically without requesting capacity beyond a checked byte limit.
pub(crate) fn reserve_buffer(
    buffer: &mut Vec<u8>,
    needed: usize,
    limit: usize,
) -> Result<(), TryReserveError> {
    debug_assert!(needed <= limit);
    if needed > buffer.capacity() {
        let capacity = needed.max(buffer.capacity().saturating_mul(2).max(8).min(limit));
        buffer.try_reserve_exact(capacity - buffer.len())?;
    }
    Ok(())
}

/// Unlike `BoundedWriter`, also caps new allocation requests for buffered output.
pub(crate) struct BoundedBuffer<'a> {
    bytes: &'a mut Vec<u8>,
    limit: usize,
}

impl<'a> BoundedBuffer<'a> {
    pub(crate) fn new(bytes: &'a mut Vec<u8>, appended_limit: usize) -> Self {
        let limit = bytes
            .len()
            .saturating_add(appended_limit)
            .min(isize::MAX as usize);
        Self { bytes, limit }
    }

    /// Reserve an append without changing the output length or its byte limit.
    pub(crate) fn reserve(&mut self, additional: usize) -> io::Result<()> {
        let len = self.bytes.len();
        if additional > self.limit - len {
            return Err(io::Error::new(io::ErrorKind::FileTooLarge, LimitExceeded));
        }
        reserve_buffer(self.bytes, len + additional, self.limit)
            .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))
    }
}

impl Write for BoundedBuffer<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.write_all(bytes)?;
        Ok(bytes.len())
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.reserve(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_equality_compares_beyond_the_storage_depth_limit() {
        fn nested(leaf: Value) -> Value {
            (0..MAX_JSON_DEPTH + 16).fold(leaf, |child, _| {
                Value::Object(serde_json::Map::from_iter([
                    ("descend".into(), Value::Array(vec![child, Value::Null])),
                    ("tail".into(), Value::Bool(true)),
                ]))
            })
        }

        let left = nested(serde_json::json!({"value": -0.0}));
        let equal = left.clone();
        assert!(json_values_equal(&left, &equal));
        let other_leaf = nested(serde_json::json!({"value": 0.0}));
        assert!(!json_values_equal(&left, &other_leaf));
        let other_key = nested(serde_json::json!({"other": -0.0}));
        assert!(!json_values_equal(&left, &other_key));
    }

    #[test]
    fn bounded_json_byte_arrays_match_at_chunk_boundaries_and_restore_failed_appends() {
        let raw: Vec<_> = (0..=u8::MAX).cycle().take(4100).collect();
        for len in [0, 1, 64, 65, 66, 256, 257, 258, raw.len()] {
            let value = (
                "payload",
                bytes::Bytes::copy_from_slice(&raw[..len]),
                "after",
            );
            let canonical = serde_json::to_vec(&value).unwrap();
            let limit = canonical.len();
            assert_eq!(serialized_size(&value, limit).unwrap(), limit);
            assert_eq!(
                serialized_size(&value, limit - 1)
                    .unwrap_err()
                    .io_error_kind(),
                Some(io::ErrorKind::FileTooLarge)
            );
            let mut output = b"prefix\n".to_vec();
            assert!(append_bounded(&value, &mut output, limit - 1).is_err());
            assert_eq!(output, b"prefix\n");
            append_bounded(&value, &mut output, limit).unwrap();
            assert_eq!(&output[7..], canonical);
            assert!(matches_json(&value, &canonical).unwrap());
            if len > 0 {
                let mut other = raw[..len].to_vec();
                other[len - 1] ^= 1;
                let different = ("payload", bytes::Bytes::from(other), "after");
                assert!(!matches_json(&different, &canonical).unwrap());
            }
        }
    }

    #[test]
    fn json_comparison_does_not_mask_a_serialization_error_after_a_mismatch() {
        use serde::ser::{Error as _, SerializeSeq};

        struct Item(Option<u8>);
        impl serde::Serialize for Item {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut seq = serializer.serialize_seq(Some(2))?;
                let prefix = seq.serialize_element("different");
                let required = self
                    .0
                    .ok_or_else(|| S::Error::custom("missing required item"))?;
                prefix?;
                seq.serialize_element(&required)?;
                seq.end()
            }
        }

        assert!(!matches_json(&Item(Some(1)), br#"["expected",1]"#).unwrap());
        let error = matches_json(&Item(None), br#"["expected",1]"#).unwrap_err();
        assert!(error.is_data());
        assert!(error.to_string().contains("missing required item"));
    }

    #[test]
    fn durable_messagepack_maps_reject_duplicates_without_requiring_key_order() {
        use serde::ser::SerializeMap;

        #[derive(serde::Deserialize)]
        struct Durable(#[serde(deserialize_with = "deserialize_unique_map")] BTreeMap<String, u8>);

        struct Entries([(&'static str, u8); 2]);
        impl serde::Serialize for Entries {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut map = serializer.serialize_map(Some(self.0.len()))?;
                for (key, value) in &self.0 {
                    map.serialize_entry(key, value)?;
                }
                map.end()
            }
        }

        let mut bytes = Vec::new();
        binary::append(&Entries([("z", 1), ("a", 2)]), &mut bytes, usize::MAX).unwrap();
        let decoded: Durable = binary::decode(&bytes).unwrap();
        assert_eq!(
            decoded.0,
            BTreeMap::from([("a".into(), 2), ("z".into(), 1)])
        );
        bytes.clear();
        binary::append(&Entries([("a", 1), ("a", 2)]), &mut bytes, usize::MAX).unwrap();
        assert!(matches!(
            binary::decode::<Durable>(&bytes),
            Err(binary::Error::Invalid)
        ));
    }
}
