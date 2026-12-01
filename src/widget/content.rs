//! Immutable HTML and mutable state for retained widget messages.
use super::Id;
use crate::{
    model::{BotId, Scope, Target, ValidationError},
    receipt::Protocol,
    text::Text,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub const MAX_HTML_BYTES: usize = 32_768;
pub const MAX_PACKED_BYTES: usize = 4_096;
fn invalid() -> ValidationError {
    ValidationError::Widget
}

/// Validated once on construction/deserialization, then cheaply shared. This
/// checks wire limits, not Telegram's runtime HTML/CSS/JavaScript sandbox profile.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Html(Arc<str>);
impl std::fmt::Debug for Html {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Html")
            .field("bytes", &self.0.len())
            .finish()
    }
}
impl Html {
    pub fn new(value: impl AsRef<str>) -> Result<Self, ValidationError> {
        Self::from_str(value.as_ref())
    }

    fn from_str(value: &str) -> Result<Self, ValidationError> {
        if value.is_empty() || value.len() > MAX_HTML_BYTES || value.contains('\0') {
            return Err(invalid());
        }
        // Fixed output capacity: incompressible input cannot grow an allocation.
        let mut output = [0; MAX_PACKED_BYTES + 1];
        let mut codec = flate2::Compress::new(flate2::Compression::best(), true);
        let status = codec
            .compress(value.as_bytes(), &mut output, flate2::FlushCompress::Finish)
            .map_err(|_| invalid())?;
        if status != flate2::Status::StreamEnd || codec.total_out() > MAX_PACKED_BYTES as u64 {
            return Err(invalid());
        }
        Ok(Self(value.into()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl<'de> Deserialize<'de> for Html {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct HtmlVisitor;

        impl<'de> serde::de::Visitor<'de> for HtmlVisitor {
            type Value = Html;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("widget HTML")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Html, E> {
                Html::from_str(value).map_err(E::custom)
            }
        }

        d.deserialize_str(HtmlVisitor)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Definition {
    pub html: Html,
    /// None maps to zero natively: automatic width/height. Positive anchors are
    /// preserved; Telegram clients clamp the displayed size independently.
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub allow_queries: bool,
    pub shared: bool,
}
impl Definition {
    pub fn new(html: Html) -> Self {
        Self {
            html,
            width: None,
            height: None,
            allow_queries: false,
            shared: false,
        }
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        if [self.width, self.height]
            .into_iter()
            .flatten()
            .any(|v| v <= 0)
        {
            Err(invalid())
        } else {
            Ok(())
        }
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Source {
    New {
        definition: Definition,
        public_data: Option<String>,
    },
    /// Identity and ownership come from a confirmed send, not from the HTML.
    Shared { bot: BotId, id: Id },
}
impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::New { .. } => "Source::New(..)",
            Self::Shared { .. } => "Source::Shared(..)",
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outgoing {
    pub source: Source,
    pub chat_data: Option<String>,
    pub caption: Text,
    pub caption_above: bool,
}
impl std::fmt::Debug for Outgoing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OutgoingWidget(..)")
    }
}
impl Outgoing {
    pub fn new(definition: Definition) -> Self {
        Self {
            source: Source::New {
                definition,
                public_data: None,
            },
            chat_data: None,
            caption: Text::default(),
            caption_above: false,
        }
    }
    pub fn shared(bot: BotId, id: Id) -> Self {
        Self {
            source: Source::Shared { bot, id },
            chat_data: None,
            caption: Text::default(),
            caption_above: false,
        }
    }
    pub fn public_data(&self) -> Option<&str> {
        match &self.source {
            Source::New { public_data, .. } => public_data.as_deref(),
            _ => None,
        }
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        match &self.source {
            Source::New { definition, .. } => definition.validate()?,
            Source::Shared { bot, id } => {
                if bot.0 <= 0 {
                    return Err(invalid());
                }
                id.validate().map_err(|_| invalid())?;
            }
        }
        for v in [self.public_data(), self.chat_data.as_deref()]
            .into_iter()
            .flatten()
        {
            if v.len() > super::control::MAX_DATA_BYTES || v.contains('\0') {
                return Err(invalid());
            }
        }
        self.caption.validate(1024, true)
    }
    pub fn validate_context(&self, scope: &Scope, ephemeral: bool) -> Result<(), ValidationError> {
        if ephemeral
            || !matches!(
                scope.target,
                Target::Chat {
                    business_connection: None,
                    direct_topic: None,
                    ..
                } | Target::Inline { .. }
            )
            || matches!(&self.source, Source::Shared { bot, .. } if *bot != scope.bot)
        {
            return Err(invalid());
        }
        Ok(())
    }
    pub fn validate_protocol(&self, protocol: Protocol) -> Result<(), ValidationError> {
        self.validate()?;
        if matches!(&self.source, Source::Shared { id, .. } if id.protocol() != protocol) {
            return Err(invalid());
        }
        Ok(())
    }
    pub fn same_definition(&self, other: &Self) -> bool {
        match (&self.source, &other.source) {
            (Source::New { definition: a, .. }, Source::New { definition: b, .. }) => a == b,
            (Source::Shared { bot: a, id: x }, Source::Shared { bot: b, id: y }) => {
                a == b && x == y
            }
            _ => false,
        }
    }
    /// A selected widget field clears on an empty string. Comparison against
    /// observed state uses the same effective values as that edit patch.
    pub(crate) fn edit_data(&self) -> (&str, &str) {
        (
            self.public_data().unwrap_or_default(),
            self.chat_data.as_deref().unwrap_or_default(),
        )
    }
    pub fn needs_id(&self) -> bool {
        !matches!(&self.source, Source::New { definition, .. } if !definition.shared)
    }
    /// Return the `(public_data, chat_data)` patch borrowed from this widget.
    /// `None` omits that field; a selected field with absent desired data yields
    /// `Some("")` to clear it. Shared copies allow chat-data edits only.
    pub fn state_patch(
        &self,
        kind: crate::plan::EditKind,
    ) -> Result<(Option<&str>, Option<&str>), crate::transport::TransportError> {
        use crate::plan::EditKind;
        let public = matches!(kind, EditKind::WidgetData | EditKind::WidgetPublicData);
        let chat = matches!(kind, EditKind::WidgetData | EditKind::WidgetChatData);
        if !public && !chat || public && matches!(self.source, Source::Shared { .. }) {
            return Err(super::control::invalid("invalid widget state edit kind"));
        }
        let (public_data, chat_data) = self.edit_data();
        Ok((public.then_some(public_data), chat.then_some(chat_data)))
    }
    pub fn confirm_id(
        &self,
        id: Option<&Id>,
        protocol: Option<Protocol>,
    ) -> Result<(), crate::transport::TransportError> {
        if self.needs_id() != id.is_some()
            || id.is_some_and(|id| {
                id.validate().is_err() || protocol.is_some_and(|p| p != id.protocol())
            })
            || matches!(&self.source, Source::Shared { id: expected, .. } if Some(expected) != id)
        {
            return Err(super::control::uncertain());
        }
        Ok(())
    }
}

/// Bounded zlib/gzip decoding, accepting exactly one complete stream. TDLib's
/// widget decoder recognizes both wrappers. Never decompress into an unbounded Vec.
#[cfg(feature = "telegram")]
pub(crate) fn unpack<'a>(
    payload: &[u8],
    out: &'a mut [u8; MAX_HTML_BYTES + 1],
) -> Result<&'a str, crate::transport::TransportError> {
    if payload.is_empty() || payload.len() > MAX_PACKED_BYTES {
        return Err(super::control::uncertain());
    }
    let mut codec = if payload.starts_with(&[0x1f, 0x8b]) {
        flate2::Decompress::new_gzip(15)
    } else {
        flate2::Decompress::new(true)
    };
    let status = codec
        .decompress(payload, out, flate2::FlushDecompress::Finish)
        .map_err(|_| super::control::uncertain())?;
    let n = codec.total_out() as usize;
    if status != flate2::Status::StreamEnd
        || codec.total_in() != payload.len() as u64
        || n == 0
        || n > MAX_HTML_BYTES
    {
        return Err(super::control::uncertain());
    }
    let text = std::str::from_utf8(&out[..n]).map_err(|_| super::control::uncertain())?;
    if text.contains('\0') {
        return Err(super::control::uncertain());
    }
    Ok(text)
}
