//! Reject ambiguous object members before JSON becomes typed data.
use crate::bot_api::{FieldNames, WireText};
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, SeqAccess, Visitor},
};
use serde_json::{Map, Number, Value, map::Entry};
use std::{borrow::Cow, fmt, marker::PhantomData};

pub(in crate::bot_api) fn check_unique_fields(source: &str) -> Result<(), serde_json::Error> {
    serde_json::from_str::<UniqueFields>(source).map(|_| ())
}

pub(in crate::bot_api) fn check_unique_rows<const LIMIT: usize>(
    source: &[u8],
) -> Result<usize, serde_json::Error> {
    // The bounded vector's elements are zero-sized: check the full nesting
    // and row limit without retaining row payloads or allocating row slots.
    serde_json::from_slice::<crate::receipt::BoundedVec<UniqueFields, LIMIT>>(source)
        .map(|rows| rows.0.len())
}

/// Materialize a JSON value without a separate walk for duplicate detection.
pub(in crate::bot_api) fn project_value(source: &str) -> Result<Value, serde_json::Error> {
    serde_json::from_str::<Projection>(source).map(|value| value.0)
}

struct Projection(Value);

impl<'de> Deserialize<'de> for Projection {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Project).map(Self)
    }
}

struct Project;

impl<'de> Visitor<'de> for Project {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON with unique object members")
    }
    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }
    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Value, E> {
        Ok(Value::from(value))
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Value, E> {
        Ok(Value::from(value))
    }
    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Value, E> {
        serde_json::Number::from_f64(value)
            .map(Value::Number)
            .ok_or_else(|| E::custom("nonfinite JSON number"))
    }
    fn visit_str<E: de::Error>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut values: A) -> Result<Value, A::Error> {
        let mut projected = Vec::new();
        while let Some(Projection(value)) = values.next_element()? {
            projected.push(value);
        }
        Ok(Value::Array(projected))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> Result<Value, A::Error> {
        let mut projected = Map::new();
        while let Some(key) = fields.next_key::<WireKey>()? {
            match key {
                WireKey::Member(key) => {
                    if let Entry::Vacant(entry) = projected.entry(key.into_owned()) {
                        entry.insert(fields.next_value::<Projection>()?.0);
                    } else {
                        return Err(de::Error::custom("duplicate JSON object field"));
                    }
                }
                WireKey::Number => {
                    let number: String = fields.next_value()?;
                    return number.parse().map(Value::Number).map_err(de::Error::custom);
                }
            };
        }
        Ok(Value::Object(projected))
    }
}

enum WireKey<'a> {
    Member(Cow<'a, str>),
    Number,
}

impl<'de> Deserialize<'de> for WireKey<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Key;
        impl<'de> Visitor<'de> for Key {
            type Value = WireKey<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object member or arbitrary-precision number")
            }

            fn visit_some<D: Deserializer<'de>>(self, member: D) -> Result<WireKey<'de>, D::Error> {
                WireText::deserialize(member).map(|name| WireKey::Member(name.0))
            }

            fn visit_borrowed_str<E: de::Error>(self, _: &'de str) -> Result<WireKey<'de>, E> {
                Ok(WireKey::Number)
            }
        }

        // serde_json's real object keys honor deserialize_option. Its
        // synthetic arbitrary_precision number key forwards to deserialize_any
        // instead. Distinguish these without giving wire keys private meaning.
        deserializer.deserialize_option(Key)
    }
}

type UniqueFields = Checked<()>;

/// A selective projection with recursively unique object members. Projections
/// choose which fields to retain without skipping validation of other values.
pub(in crate::bot_api) struct Checked<T>(pub T);

pub(in crate::bot_api) trait Select<'de>: Default {
    const HAS_FIELDS: bool = false;

    fn scalar(_: Scalar<'de>) -> Self {
        Self::default()
    }

    fn text(_: &str) -> Self {
        Self::default()
    }

    fn number<E: de::Error>(_: String) -> Result<Self, E> {
        Ok(Self::default())
    }

    fn field<A: MapAccess<'de>>(&mut self, _: &str, fields: &mut A) -> Result<(), A::Error> {
        fields.next_value::<UniqueFields>().map(|_| ())
    }
}

impl Select<'_> for () {}

#[derive(Default)]
pub(in crate::bot_api) enum Scalar<'a> {
    #[default]
    Other,
    Bool(bool),
    Integer(i64),
    Text(Cow<'a, str>),
}

impl<'a> Scalar<'a> {
    pub(in crate::bot_api) fn integer(self) -> Option<i64> {
        match self {
            Self::Integer(value) => Some(value),
            _ => None,
        }
    }

    pub(in crate::bot_api) fn boolean(self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(value),
            _ => None,
        }
    }

    pub(in crate::bot_api) fn string(self) -> Option<Cow<'a, str>> {
        match self {
            Self::Text(value) => Some(value),
            _ => None,
        }
    }
}

impl<'a> Select<'a> for Scalar<'a> {
    fn scalar(value: Self) -> Self {
        value
    }

    fn text(value: &str) -> Self {
        Self::Text(Cow::Owned(value.to_owned()))
    }

    fn number<E: de::Error>(value: String) -> Result<Self, E> {
        // Match the integer interpretation of the full Value projection.
        let number: Number = value.parse().map_err(E::custom)?;
        Ok(number.as_i64().map_or(Self::Other, Self::Integer))
    }
}

impl<'de, T: Select<'de>> Deserialize<'de> for Checked<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FieldsVisitor<T>(PhantomData<T>);

        impl<'de, T: Select<'de>> Visitor<'de> for FieldsVisitor<T> {
            type Value = T;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("JSON with unique object members")
            }
            fn visit_bool<E: de::Error>(self, value: bool) -> Result<T, E> {
                Ok(T::scalar(Scalar::Bool(value)))
            }
            fn visit_i64<E: de::Error>(self, value: i64) -> Result<T, E> {
                Ok(T::scalar(Scalar::Integer(value)))
            }
            fn visit_u64<E: de::Error>(self, value: u64) -> Result<T, E> {
                Ok(T::scalar(
                    i64::try_from(value).map_or(Scalar::Other, Scalar::Integer),
                ))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<T, E> {
                Ok(T::default())
            }
            fn visit_borrowed_str<E: de::Error>(self, value: &'de str) -> Result<T, E> {
                Ok(T::scalar(Scalar::Text(Cow::Borrowed(value))))
            }
            fn visit_str<E: de::Error>(self, value: &str) -> Result<T, E> {
                Ok(T::text(value))
            }
            fn visit_unit<E: de::Error>(self) -> Result<T, E> {
                Ok(T::default())
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut values: A) -> Result<T, A::Error> {
                while values.next_element::<UniqueFields>()?.is_some() {}
                Ok(T::default())
            }
            fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> Result<T, A::Error> {
                let mut keys = FieldNames::default();
                let mut result = T::default();
                while let Some(key) = fields.next_key::<WireKey>()? {
                    let key = match key {
                        WireKey::Member(key) => key,
                        WireKey::Number => return T::number(fields.next_value()?),
                    };
                    let inserted = if T::HAS_FIELDS {
                        if keys.contains(&key) {
                            false
                        } else {
                            result.field(&key, &mut fields)?;
                            keys.insert(key)
                        }
                    } else if keys.insert(key) {
                        fields.next_value::<UniqueFields>()?;
                        true
                    } else {
                        false
                    };
                    if !inserted {
                        return Err(de::Error::custom("duplicate JSON object field"));
                    }
                }
                Ok(result)
            }
        }

        deserializer
            .deserialize_any(FieldsVisitor(PhantomData))
            .map(Self)
    }
}
