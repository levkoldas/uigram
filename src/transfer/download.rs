//! Native download selections, distinct from reusable message media.
use crate::{
    model::{BotId, MediaKind, MediaReference},
    transport::TransportError,
};
use serde::{Deserialize, Deserializer, Serialize};

pub const MAX_SELECTOR_BYTES: usize = 32;

fn invalid() -> TransportError {
    TransportError::Invalid("invalid native download target or renewal".into())
}
pub(crate) fn is_photo(kind: MediaKind) -> bool {
    matches!(kind, MediaKind::Photo | MediaKind::LivePhoto)
}
pub(crate) fn valid_selector(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_SELECTOR_BYTES
        && !value.chars().any(|c| c.is_control() || c.is_whitespace())
}

fn credentials_in_bounds(reference: &MediaReference) -> bool {
    reference.dc_id > 0 && reference.file_reference.len() <= MediaReference::MAX_REFERENCE_BYTES
}

pub(crate) fn valid_selection(
    bot: BotId,
    reference: &MediaReference,
    document_thumbnail: Option<&str>,
) -> bool {
    bot.0 > 0
        && reference.bot == bot
        && reference.id != 0
        && credentials_in_bounds(reference)
        && reference
            .origin
            .is_none_or(|(peer, id)| peer.bare_id() > 0 && id.0 > 0)
        && if is_photo(reference.kind) {
            document_thumbnail.is_none()
                && reference.photo_size.as_deref().is_some_and(valid_selector)
        } else {
            reference.photo_size.is_none() && document_thumbnail.is_none_or(valid_selector)
        }
}

/// An explicit file selection. It cannot be passed as an outgoing MediaSource.
/// A photo rendition uses its reference's `photo_size`; a document thumbnail
/// uses a separate selector.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct Native {
    reference: MediaReference,
    #[serde(skip_serializing_if = "Option::is_none")]
    document_thumbnail: Option<String>,
}
impl Native {
    /// Select the photo rendition in the reference or the entire document.
    pub fn file(reference: MediaReference) -> Result<Self, TransportError> {
        Self::selected(reference, None)
    }

    /// Select an observed document thumbnail or animated preview.
    pub fn thumbnail(reference: MediaReference, selector: String) -> Result<Self, TransportError> {
        Self::selected(reference, Some(selector))
    }

    fn selected(
        reference: MediaReference,
        document_thumbnail: Option<String>,
    ) -> Result<Self, TransportError> {
        if !valid_selection(reference.bot, &reference, document_thumbnail.as_deref()) {
            return Err(invalid());
        }
        Ok(Self {
            reference,
            document_thumbnail,
        })
    }
    pub fn reference(&self) -> &MediaReference {
        &self.reference
    }
    pub fn document_thumbnail(&self) -> Option<&str> {
        self.document_thumbnail.as_deref()
    }
    /// Check that this selection belongs to the bot making the request.
    pub fn validate(&self, bot: BotId) -> Result<(), TransportError> {
        if self.reference.bot == bot {
            Ok(())
        } else {
            Err(invalid())
        }
    }
    /// Replace wire credentials for the same bot, file and kind. A nonempty
    /// token is required, and the token, access hash or DC must change. Keep the
    /// selected part and original refresh source, even if the provider supplies
    /// a different rendition or message address. On error nothing changes.
    pub fn renew(&mut self, fresh: MediaReference) -> Result<(), TransportError> {
        if (fresh.bot, fresh.kind, fresh.id)
            != (self.reference.bot, self.reference.kind, self.reference.id)
            || !credentials_in_bounds(&fresh)
            || fresh.file_reference.is_empty()
            || fresh.same_file_credentials(&self.reference)
        {
            return Err(invalid());
        }
        self.reference.access_hash = fresh.access_hash;
        self.reference.file_reference = fresh.file_reference;
        self.reference.dc_id = fresh.dc_id;
        Ok(())
    }
}
impl<'de> Deserialize<'de> for Native {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename = "Native", deny_unknown_fields)]
        struct Wire {
            reference: MediaReference,
            #[serde(default)]
            document_thumbnail: Option<String>,
        }

        let wire = Wire::deserialize(deserializer)?;
        Self::selected(wire.reference, wire.document_thumbnail).map_err(serde::de::Error::custom)
    }
}
impl std::fmt::Debug for Native {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeDownload([redacted])")
    }
}
