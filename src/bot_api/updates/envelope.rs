//! Validate identity/cardinality without interpreting an update's payload.
use crate::bot_api::{FieldNames, WireText};
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use std::{borrow::Cow, fmt};

/// A validated Bot API update envelope borrowing its payload JSON. Payload
/// contents remain opaque; this view does not validate or authorize an event.
pub struct UpdateView<'a> {
    pub(super) id: i64,
    pub(super) field: Option<(Cow<'a, str>, &'a RawValue)>,
}

impl<'a> UpdateView<'a> {
    /// Check the outer object, a positive ID with room for the next offset,
    /// unique keys, and at most one non-null payload. The caller bounds the input.
    pub fn parse(bytes: &'a [u8]) -> Result<Self, super::UpdateError> {
        let text =
            std::str::from_utf8(bytes).map_err(|_| super::invalid("malformed update envelope"))?;
        Self::parse_text(text)
    }

    pub(in crate::bot_api) fn parse_text(text: &'a str) -> Result<Self, super::UpdateError> {
        serde_json::from_str(text).map_err(|_| super::invalid("malformed update envelope"))
    }

    pub(in crate::bot_api) const fn valid_id(id: i64) -> bool {
        id > 0 && id < i64::MAX
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    /// The decoded name (including unknown variants) and exact JSON value.
    pub fn payload(&self) -> Option<(&str, &'a RawValue)> {
        self.field.as_ref().map(|(name, raw)| (name.as_ref(), *raw))
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for UpdateView<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct UpdateVisitor;
        impl<'de> Visitor<'de> for UpdateVisitor {
            type Value = UpdateView<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an update object with one valid update_id and at most one payload")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut null_fields = FieldNames::default();
                let mut id = None;
                let mut field = None;
                while let Some(WireText(name)) = map.next_key()? {
                    if name == "update_id" {
                        if id.is_some() {
                            return Err(de::Error::duplicate_field("update_id"));
                        }
                        let value = map.next_value()?;
                        if !UpdateView::valid_id(value) {
                            return Err(de::Error::custom("update_id cannot be acknowledged"));
                        }
                        id = Some(value);
                        continue;
                    }
                    if field.as_ref().is_some_and(|(key, _)| key == &name) {
                        return Err(de::Error::custom("duplicate update envelope field"));
                    }
                    let value: &'de RawValue = map.next_value()?;
                    if value.get() == "null" {
                        if !null_fields.insert(name) {
                            return Err(de::Error::custom("duplicate update envelope field"));
                        }
                    } else {
                        if null_fields.contains(&name) {
                            return Err(de::Error::custom("duplicate update envelope field"));
                        }
                        if field.is_some() {
                            return Err(de::Error::custom("multiple update payloads"));
                        }
                        field = Some((name, value));
                    }
                }
                Ok(UpdateView {
                    id: id.ok_or_else(|| de::Error::missing_field("update_id"))?,
                    field,
                })
            }
        }
        deserializer.deserialize_map(UpdateVisitor)
    }
}
