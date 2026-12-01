//! Incoming attribution is evidence, never a send, download or refresh address.
use crate::{
    event::{RawFormat, RawUpdate},
    model::ValidationError,
    receipt::Protocol,
};
use serde::{Deserialize, Serialize};

pub const MAX_BYTES: usize = 65536;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Origin {
    Native(Box<crate::reply::NativeOrigin>),
    BotApi(crate::reply::Origin),
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Received {
    pub protocol: Protocol,
    pub origin: Option<Origin>,
    /// HTTP's explicitly supplied automatic discussion-group forward flag.
    /// Native channel/source IDs do not establish this property.
    pub automatic: Option<bool>,
    /// One native MessageFwdHeader or the exact HTTP forward_origin object.
    /// Absent when HTTP supplies only the automatic-forward flag.
    pub raw: Option<RawUpdate>,
}

impl Received {
    pub fn validate(&self) -> Result<(), ValidationError> {
        let invalid = || ValidationError::Reply("invalid received forward attribution");
        if self.origin.is_some() != self.raw.is_some()
            || self.origin.is_none() && self.automatic.is_none()
            || self.protocol == Protocol::Native
                && (self.automatic.is_some() || self.origin.is_none())
        {
            return Err(invalid());
        }
        if let Some(raw) = &self.raw
            && (raw.bytes.is_empty()
                || raw.bytes.len() > MAX_BYTES
                || !matches!(
                    (&raw.format, self.protocol),
                    (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
                        | (RawFormat::BotApi, Protocol::BotApi)
                ))
        {
            return Err(invalid());
        }
        let bytes = match &self.origin {
            Some(Origin::Native(o)) if self.protocol == Protocol::Native && o.validate() => {
                [&o.name, &o.signature, &o.saved_name, &o.psa_type]
                    .into_iter()
                    .flatten()
                    .map(String::len)
                    .sum::<usize>()
            }
            Some(Origin::BotApi(o)) if self.protocol == Protocol::BotApi && o.validate() => match o
            {
                crate::reply::Origin::HiddenUser { name, .. } => name.len(),
                crate::reply::Origin::Chat { signature, .. }
                | crate::reply::Origin::Channel { signature, .. } => {
                    signature.as_ref().map_or(0, String::len)
                }
                crate::reply::Origin::Unknown { kind } => kind.len(),
                crate::reply::Origin::User { .. } => 0,
            },
            None => 0,
            _ => return Err(invalid()),
        };
        if bytes > MAX_BYTES {
            return Err(invalid());
        }
        Ok(())
    }
}
impl std::fmt::Debug for Received {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceivedForward")
            .field("protocol", &self.protocol)
            .field("has_origin", &self.origin.is_some())
            .field("automatic", &self.automatic)
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for Origin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ForwardOrigin([redacted])")
    }
}
