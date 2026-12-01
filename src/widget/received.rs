//! Received widget snapshots are observations, never proof of ownership or send intent.
use super::{Error, Id, content::MAX_HTML_BYTES, control::MAX_DATA_BYTES};
use crate::{receipt::Protocol, text::ReceivedEntities};
use serde::{Deserialize, Serialize};

/// Flags reported only by native message media. `can_query` describes this
/// viewer/message, not the immutable `allow_queries` creation parameter.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeMetadata {
    pub is_copy: bool,
    pub can_query: bool,
    pub background_query: bool,
    pub public_data_hash: Option<i64>,
}
impl std::fmt::Debug for NativeMetadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeWidgetMetadata")
            .field("is_copy", &self.is_copy)
            .field("can_query", &self.can_query)
            .field("background_query", &self.background_query)
            .finish_non_exhaustive()
    }
}

/// Exact outer-message content. HTTP omits native flags and hashes; absence is
/// unknown, not false. Automatic dimensions use `None` (native wire zero).
/// Received HTML is byte-bounded but is not recompressed against outgoing limits.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Received {
    pub protocol: Protocol,
    pub id: Option<Id>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub html: String,
    pub public_data: Option<String>,
    pub chat_data: Option<String>,
    pub native: Option<NativeMetadata>,
    pub caption: String,
    pub caption_entities: ReceivedEntities,
    pub caption_above: bool,
}
impl std::fmt::Debug for Received {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceivedWidget")
            .field("protocol", &self.protocol)
            .field("shared", &self.id.is_some())
            .field("native", &self.native)
            .finish_non_exhaustive()
    }
}
impl Received {
    pub fn validate(&self) -> Result<(), Error> {
        validate_body(
            self.protocol,
            self.id.as_ref(),
            [self.width, self.height],
            &self.html,
            self.public_data.as_deref(),
            self.chat_data.as_deref(),
            self.native.as_ref(),
        )?;
        if self.caption.len() > 65536 || self.caption_entities.validate(&self.caption).is_err() {
            return Err(Error);
        }
        let mut raw_bytes = 0usize;
        for raw in &self.caption_entities.unmapped {
            raw_bytes = raw_bytes.saturating_add(raw.bytes.len());
            let protocol = match raw.format {
                crate::event::RawFormat::Mtproto { .. } => Protocol::Native,
                crate::event::RawFormat::BotApi => Protocol::BotApi,
            };
            if raw_bytes > 65536 || protocol != self.protocol {
                return Err(Error);
            }
        }
        Ok(())
    }
}

/// Validate the shared media body without constructing a caption or owning any fields.
pub(crate) fn validate_body(
    protocol: Protocol,
    id: Option<&Id>,
    dimensions: [Option<i32>; 2],
    html: &str,
    public_data: Option<&str>,
    chat_data: Option<&str>,
    native: Option<&NativeMetadata>,
) -> Result<(), Error> {
    if html.is_empty()
        || html.len() > MAX_HTML_BYTES
        || html.contains('\0')
        || dimensions.into_iter().flatten().any(|v| v <= 0)
        || id.is_some_and(|v| v.validate().is_err() || v.protocol() != protocol)
        || [public_data, chat_data]
            .into_iter()
            .flatten()
            .any(|v| v.len() > MAX_DATA_BYTES || v.contains('\0'))
    {
        return Err(Error);
    }
    match (native, protocol) {
        (Some(native), Protocol::Native)
            if native.public_data_hash.is_some() == public_data.is_some() =>
        {
            Ok(())
        }
        (None, Protocol::BotApi) => Ok(()),
        _ => Err(Error),
    }
}
