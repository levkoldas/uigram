//! Exact JSON equality between two wire values, without building a JSON tree.
use std::{collections::HashMap, fmt};

use serde::{Deserialize as _, de::IgnoredAny};

use super::{ByteCheckpoint, DecodeCheckpoint, Decoder, Error, Marker::*, Unchecked, Visitor};

pub(super) const COMPARE_STRIDE: usize = 64 * 1024;

impl<C: DecodeCheckpoint> Decoder<'_, C> {
    /// The right-hand input is a complete, previously validated JSON value.
    /// Only the left-hand cursor can extend into following record fields.
    pub(super) fn compare_json_value(
        &mut self,
        right: &mut Decoder<'_, Unchecked>,
        room: u8,
    ) -> Result<(), Error> {
        let a = self.marker()?;
        let b = right.marker()?;
        match (a, b) {
            (FixArray(_) | Array16 | Array32, FixArray(_) | Array16 | Array32) => {
                let room = room.checked_sub(1).ok_or(Error::Nesting)?;
                let len = self.len(a)?;
                if len != right.len(b)? || len > self.input.len() {
                    return Err(Error::Invalid);
                }
                self.nested(|left| {
                    right.nested(|right| {
                        for _ in 0..len {
                            left.compare_json_value(right, room)?;
                        }
                        Ok(())
                    })
                })
            }
            (FixMap(_) | Map16 | Map32, FixMap(_) | Map16 | Map32) => {
                let room = room.checked_sub(1).ok_or(Error::Nesting)?;
                let len = self.len(a)?;
                if len != right.len(b)? || len > self.input.len() / 2 {
                    return Err(Error::Invalid);
                }
                self.nested(|left| right.nested(|right| left.compare_json_fields(right, len, room)))
            }
            _ => (self.visit_marker(a, ReadAtom)? == right.visit_marker(b, ReadAtom)?)
                .then_some(())
                .ok_or(Error::Invalid),
        }
    }

    fn compare_json_fields(
        &mut self,
        right: &mut Decoder<'_, Unchecked>,
        len: usize,
        room: u8,
    ) -> Result<(), Error> {
        for index in 0..len {
            let left_pair = self.input;
            let right_pair = right.input;
            let a = self.marker()?;
            let b = right.marker()?;
            if self.text(a)? != right.text(b)? {
                // Only revisit the unmatched suffix of this object.
                self.checkpoint.rewind(left_pair.len())?;
                self.input = left_pair;
                right.input = right_pair;
                return self.compare_reordered_fields(right, len - index, room);
            }
            self.compare_json_value(right, room)?;
        }
        Ok(())
    }

    #[cold]
    fn compare_reordered_fields(
        &mut self,
        right: &mut Decoder<'_, Unchecked>,
        len: usize,
        room: u8,
    ) -> Result<(), Error> {
        // The left cursor is parked while we find the spans of the right
        // values. Check that scan independently when it crosses a byte stride.
        let parked = self.input.len();
        let mut scan = Decoder {
            input: right.input,
            depth: right.depth,
            checkpoint: ByteCheckpoint::new(right.input.len(), COMPARE_STRIDE, || {
                self.checkpoint.rewind(parked)
            }),
        };
        let mut spans = HashMap::new();
        for _ in 0..len {
            let marker = scan.marker()?;
            let key = scan.text(marker)?;
            let value = scan.input;
            IgnoredAny::deserialize(&mut scan)?;
            spans.try_reserve(1).map_err(|_| Error::Allocation)?;
            spans.insert(key, &value[..value.len() - scan.input.len()]);
        }
        scan.checkpoint.check(scan.input.len())?;
        right.input = scan.input;
        for _ in 0..len {
            let marker = self.marker()?;
            // Taking a span ensures a duplicate left key cannot match twice.
            // Keys in the already matched prefix are absent from this index.
            let value = spans.remove(self.text(marker)?).ok_or(Error::Invalid)?;
            let mut child = Decoder {
                input: value,
                depth: right.depth,
                checkpoint: Unchecked,
            };
            self.compare_json_value(&mut child, room)?;
        }
        Ok(())
    }
}

#[derive(PartialEq, Eq)]
enum Atom<'a> {
    Null,
    Bool(bool),
    Integer(i128),
    Float(u64),
    Text(&'a str),
}

struct ReadAtom;

impl<'de> Visitor<'de> for ReadAtom {
    type Value = Atom<'de>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON scalar")
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(Atom::Null)
    }

    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> {
        Ok(Atom::Bool(value))
    }

    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
        Ok(Atom::Integer(value.into()))
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
        Ok(Atom::Integer(value.into()))
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
        value
            .is_finite()
            .then(|| Atom::Float(value.to_bits()))
            .ok_or_else(|| E::custom("non-finite JSON number"))
    }

    fn visit_borrowed_str<E: serde::de::Error>(self, value: &'de str) -> Result<Self::Value, E> {
        Ok(Atom::Text(value))
    }
}

#[cfg(test)]
mod tests {
    use super::{super::CheckedJson, *};

    fn checked(bytes: &[u8]) -> CheckedJson<'_> {
        let room = 4;
        let mut cursor = Decoder {
            input: bytes,
            depth: 0,
            checkpoint: Unchecked,
        };
        cursor.validate_json(room, None).unwrap();
        assert!(cursor.input.is_empty());
        CheckedJson { bytes, room }
    }

    #[test]
    fn equivalent_widths_and_nested_map_order_preserve_the_row_boundary() {
        for (left, right) in [
            (
                b"\x01".as_slice(),
                b"\xd3\x00\x00\x00\x00\x00\x00\x00\x01".as_slice(),
            ),
            (b"\xff", b"\xd1\xff\xff"),
            (
                b"\xca\x80\x00\x00\x00",
                b"\xcb\x80\x00\x00\x00\x00\x00\x00\x00",
            ),
            (b"\xa1x", b"\xd9\x01x"),
            (
                b"\x82\xa1a\x82\xa1x\x01\xa1y\x02\xa1b\x91\xc3",
                b"\x82\xd9\x01b\xdc\x00\x01\xc3\xa1a\x82\xa1y\xcc\x02\xa1x\xd0\x01",
            ),
        ] {
            for (actual, expected) in [(left, right), (right, left)] {
                let mut frame = actual.to_vec();
                frame.push(42);
                let mut cursor = Decoder {
                    input: &frame,
                    depth: 0,
                    checkpoint: Unchecked,
                };
                cursor.compare_json(checked(expected)).unwrap();
                assert_eq!(cursor.input, [42]);
            }
        }
    }

    #[test]
    fn differently_encoded_payloads_still_reject_invalid_or_distinct_values() {
        for (actual, expected) in [
            (b"\xc4\x01x".as_slice(), b"\xa1x".as_slice()),
            (b"\xa1\xff", b"\xa1x"),
            (b"\xca\x7f\x80\x00\x00", b"\x01"),
            (
                b"\xcb\x80\x00\x00\x00\x00\x00\x00\x00",
                b"\xca\x00\x00\x00\x00",
            ),
            (b"\xca\x3f\x80\x00\x00", b"\x01"),
            (b"\xcf\xff\xff\xff\xff\xff\xff\xff\xff", b"\xff"),
            (b"\xc3", b"\x01"),
            (b"\x92\x02\x01", b"\x92\x01\x02"),
            (
                b"\x83\xa1a\x01\xa1c\x03\xa1a\x01",
                b"\x83\xa1a\x01\xa1b\x02\xa1c\x03",
            ),
            (
                b"\x83\xa1a\x01\xa1c\x03\xa1c\x03",
                b"\x83\xa1a\x01\xa1b\x02\xa1c\x03",
            ),
            (
                b"\x83\xa1a\x01\xa1c\x03\xa1b\x09",
                b"\x83\xa1a\x01\xa1b\x02\xa1c\x03",
            ),
        ] {
            let mut cursor = Decoder {
                input: actual,
                depth: 0,
                checkpoint: Unchecked,
            };
            assert!(matches!(
                cursor.compare_json(checked(expected)),
                Err(Error::Invalid)
            ));
        }
    }

    #[test]
    fn right_hand_span_scan_observes_interruption_with_the_left_cursor_parked() {
        let mut large = vec![Array32.to_u8()];
        large.extend_from_slice(&(COMPARE_STRIDE as u32 * 3).to_be_bytes());
        large.resize(large.len() + COMPARE_STRIDE * 3, Null.to_u8());
        let mut expected = b"\x82\xa1a".to_vec();
        expected.extend_from_slice(&large);
        expected.extend_from_slice(b"\xa1z\x01");
        let mut actual = b"\x82\xa1z\x01\xa1a".to_vec();
        actual.extend_from_slice(&large);
        actual.push(42);

        let expected = checked(&expected);
        let mut cursor = Decoder {
            input: &actual,
            depth: 0,
            checkpoint: Unchecked,
        };
        cursor.compare_json(expected).unwrap();
        assert_eq!(cursor.input, [42]);

        // Disable left byte-stride callbacks. The first two calls enter
        // semantic comparison and index the reordered suffix, respectively.
        let mut calls = 0;
        let mut cursor = Decoder {
            input: &actual,
            depth: 0,
            checkpoint: ByteCheckpoint::new(actual.len(), usize::MAX, || {
                calls += 1;
                if calls == 3 {
                    Err(Error::Interrupted)
                } else {
                    Ok(())
                }
            }),
        };
        assert!(matches!(
            cursor.compare_json(expected),
            Err(Error::Interrupted)
        ));
    }
}
