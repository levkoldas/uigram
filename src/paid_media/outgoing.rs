use super::MAX_OUTGOING_ITEMS;
use crate::{model::*, receipt::Protocol, text::Text, transport::TransportError};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) enum ItemEvidence {
    Preview { video_duration: Option<u32> },
    Full(MediaKind),
}

/// One paid message with an ordered collection, a shared price and caption.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Outgoing {
    pub stars: u64,
    pub payload: Option<String>,
    pub media: Vec<Arc<Media>>,
    pub caption: Text,
    pub caption_above: bool,
}
impl std::fmt::Debug for Outgoing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PaidMedia")
            .field("items", &self.media.len())
            .finish_non_exhaustive()
    }
}
impl Outgoing {
    pub fn new(stars: u64, media: Vec<Arc<Media>>) -> Self {
        Self {
            stars,
            media,
            payload: None,
            caption: Text::default(),
            caption_above: false,
        }
    }
    pub fn same_terms(&self, other: &Self) -> bool {
        self.stars == other.stars && self.payload == other.payload && self.media == other.media
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.stars == 0
            || self.stars > i64::MAX as u64
            || !(1..=MAX_OUTGOING_ITEMS).contains(&self.media.len())
            || self.payload.as_ref().is_some_and(|p| p.len() > 128)
        {
            return Err(ValidationError::PaidMedia(
                "invalid price, item count or payload",
            ));
        }
        self.caption.validate(1024, true)?;
        for media in &self.media {
            if !matches!(
                media.kind,
                MediaKind::Photo | MediaKind::Video | MediaKind::LivePhoto
            ) || media.spoiler
                || media.performer.is_some()
                || media.title.is_some()
            {
                return Err(ValidationError::PaidMedia(
                    "paid media requires photos, live photos or videos without spoilers/audio tags",
                ));
            }
            media.validate_caption(&Text::default())?;
        }
        Ok(())
    }
    pub fn validate_protocol(&self, protocol: Protocol) -> Result<(), TransportError> {
        self.validate()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        if protocol == Protocol::BotApi && self.stars > 25000 {
            return Err(TransportError::Invalid(
                "HTTP paid-media price exceeds 25000 Stars".into(),
            ));
        }
        Ok(())
    }
    pub fn validate_context(&self, scope: &Scope, ephemeral: bool) -> Result<(), ValidationError> {
        let Target::Chat {
            peer,
            thread,
            business_connection,
            direct_topic,
            ..
        } = &scope.target
        else {
            return Err(ValidationError::PaidMedia(
                "paid media requires a chat destination",
            ));
        };
        if ephemeral
            || thread.is_some() && (matches!(peer, Peer::Group(_)) || direct_topic.is_some())
            || direct_topic.is_some() && !matches!(peer, Peer::Channel(_))
            || business_connection.is_some() && !matches!(peer, Peer::User(_))
        {
            return Err(ValidationError::PaidMedia(
                "invalid paid-media destination context",
            ));
        }
        Ok(())
    }
    #[cfg(any(feature = "telegram", feature = "bot-api"))]
    pub(crate) fn confirm_items<T>(
        &self,
        stars: Option<u64>,
        items: &[T],
        mut evidence: impl FnMut(usize, &Media, &T) -> Option<ItemEvidence>,
    ) -> Result<(), TransportError> {
        let uncertain = || {
            TransportError::Uncertain(
                "paid-media acknowledgement does not match the published terms".into(),
            )
        };
        if stars != Some(self.stars)
            || !(1..=i64::MAX as u64).contains(&self.stars)
            || !(1..=MAX_OUTGOING_ITEMS).contains(&items.len())
            || items.len() != self.media.len()
        {
            return Err(uncertain());
        }
        let mut locked = None;
        for (index, (expected, item)) in self.media.iter().zip(items).enumerate() {
            let preview = match evidence(index, expected, item) {
                Some(ItemEvidence::Preview { video_duration })
                    if matches!(
                        expected.kind,
                        MediaKind::Photo | MediaKind::Video | MediaKind::LivePhoto
                    ) && (expected.kind != MediaKind::Photo
                        || video_duration.unwrap_or_default() == 0) =>
                {
                    true
                }
                Some(ItemEvidence::Full(kind)) if kind == expected.kind => false,
                _ => return Err(uncertain()),
            };
            // Access applies to the entire bundle, not to individual slots.
            if locked.is_some_and(|previous| previous != preview) {
                return Err(uncertain());
            }
            locked = Some(preview);
        }
        Ok(())
    }
}

/// Stable positional slot in a paid message, shared by uploads and receipts.
pub fn slot(index: usize) -> String {
    format!("paid:{index}")
}
