//! Published invoice information; this is never evidence of payment or fulfillment.
use super::invalid;
use crate::{model::MessageId, transport::TransportError};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// Basic information displayed in a received invoice message. Provider tokens,
/// invoice payloads and payment charge IDs are not part of this summary.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Received {
    pub title: String,
    pub description: String,
    pub currency: String,
    pub total_amount: i64,
    pub start_parameter: String,
    /// HTTP does not expose these fields; absence does not mean false.
    pub native: Option<NativeReceived>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeReceived {
    pub shipping_address_requested: bool,
    pub test: bool,
    /// Telegram's receipt-message link, not a payment charge identifier.
    pub receipt_message: Option<MessageId>,
    pub photo: Option<ReceivedPhoto>,
    /// Deprecated invoice attachment retained for existing messages. Its presence
    /// or full-media variant does not prove that this application received payment.
    pub extended_media: Option<ExtendedMedia>,
}

impl NativeReceived {
    pub(crate) fn validate_receipt(
        receipt_message: Option<MessageId>,
    ) -> Result<(), TransportError> {
        if receipt_message.is_some_and(|id| id.0 <= 0) {
            return Err(invalid("invalid invoice receipt message"));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceivedPhoto {
    pub url: String,
    pub size: u32,
    pub mime_type: String,
    /// Absent for webDocumentNoProxy. Zero, when supplied, is preserved.
    pub access_hash: Option<i64>,
    /// Complete boxed WebDocument, including every document attribute.
    pub raw: NativeData,
}

impl ReceivedPhoto {
    pub(crate) fn validate_metadata(url: &str, mime_type: &str) -> Result<(), TransportError> {
        if !super::text(url, 4096) || !super::text(mime_type, 255) {
            return Err(invalid("invalid received invoice photo metadata"));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExtendedMedia {
    Preview {
        width: Option<u32>,
        height: Option<u32>,
        video_duration: Option<u32>,
        /// Complete boxed PhotoSize; preserves stripped/cached thumbnails.
        thumbnail: Option<NativeData>,
    },
    Media {
        /// Complete boxed MessageMedia. Decode with the recorded schema layer.
        media: NativeData,
    },
}

impl ExtendedMedia {
    pub(crate) fn validate_dimensions(
        width: Option<u32>,
        height: Option<u32>,
    ) -> Result<(), TransportError> {
        if width.is_some() != height.is_some() || width == Some(0) || height == Some(0) {
            return Err(invalid("invalid invoice preview dimensions"));
        }
        Ok(())
    }
}

/// A native invoice field serialized independently from the lossless envelope.
/// This is data for inspection, not an executable request or a sendable file ID.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeData {
    pub layer: u32,
    pub bytes: Bytes,
}
impl NativeData {
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.layer == 0 || !(4..=super::MAX_RESPONSE_BYTES).contains(&self.bytes.len()) {
            return Err(invalid("invalid native invoice field"));
        }
        Ok(())
    }
}

impl Received {
    /// Check resource and structural bounds without applying outgoing invoice
    /// authoring restrictions to previously published messages.
    pub fn validate(&self) -> Result<(), TransportError> {
        Self::validate_summary(
            &self.title,
            &self.description,
            &self.currency,
            self.total_amount,
            &self.start_parameter,
        )?;
        if let Some(native) = &self.native {
            NativeReceived::validate_receipt(native.receipt_message)?;
            if let Some(photo) = &native.photo {
                ReceivedPhoto::validate_metadata(&photo.url, &photo.mime_type)?;
                photo.raw.validate()?;
            }
            match &native.extended_media {
                Some(ExtendedMedia::Preview {
                    width,
                    height,
                    thumbnail,
                    ..
                }) => {
                    ExtendedMedia::validate_dimensions(*width, *height)?;
                    if let Some(thumbnail) = thumbnail {
                        thumbnail.validate()?;
                    }
                }
                Some(ExtendedMedia::Media { media }) => media.validate()?,
                None => {}
            }
        }
        Ok(())
    }

    pub(crate) fn validate_summary(
        title: &str,
        description: &str,
        currency: &str,
        total_amount: i64,
        start_parameter: &str,
    ) -> Result<(), TransportError> {
        crate::payment::money(currency, total_amount)?;
        if title.len() > 4096 || description.len() > 4096 || start_parameter.len() > 4096 {
            return Err(invalid("received invoice text exceeds resource limits"));
        }
        Ok(())
    }
}

macro_rules! redacted {
    ($($ty:ty),+ $(,)?) => {$ (
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), "([redacted])"))
            }
        }
    )+};
}
redacted!(
    Received,
    NativeReceived,
    ReceivedPhoto,
    ExtendedMedia,
    NativeData
);
