use crate::{
    invoice::{ExtendedMedia, NativeData, NativeReceived, Received, ReceivedPhoto},
    model::MessageId,
    telegram::io,
};
use grammers_client::tl::{self, Serializable};

fn raw(value: &impl Serializable) -> Option<NativeData> {
    let data = NativeData {
        layer: tl::LAYER as u32,
        bytes: io::encoded(value, crate::invoice::MAX_RESPONSE_BYTES).ok()?,
    };
    data.validate().ok()?;
    Some(data)
}

fn extended(value: &tl::enums::MessageExtendedMedia) -> Option<ExtendedMedia> {
    Some(match value {
        tl::enums::MessageExtendedMedia::Preview(v) => {
            let width = v.w.map(u32::try_from).transpose().ok()?;
            let height = v.h.map(u32::try_from).transpose().ok()?;
            let video_duration = v.video_duration.map(u32::try_from).transpose().ok()?;
            ExtendedMedia::validate_dimensions(width, height).ok()?;
            ExtendedMedia::Preview {
                width,
                height,
                video_duration,
                thumbnail: match &v.thumb {
                    Some(v) => Some(raw(v)?),
                    None => None,
                },
            }
        }
        tl::enums::MessageExtendedMedia::Media(v) => ExtendedMedia::Media {
            media: raw(&v.media)?,
        },
    })
}

pub(super) fn message(value: &tl::types::MessageMediaInvoice) -> Option<Received> {
    Received::validate_summary(
        &value.title,
        &value.description,
        &value.currency,
        value.total_amount,
        &value.start_param,
    )
    .ok()?;
    let receipt_message = value.receipt_msg_id.map(MessageId);
    NativeReceived::validate_receipt(receipt_message).ok()?;

    // Check borrowed photo metadata before encoding either attachment.
    let photo = if let Some(document) = &value.photo {
        let (url, size, mime_type, access_hash) = match document {
            tl::enums::WebDocument::Document(v) => {
                (&v.url, v.size, &v.mime_type, Some(v.access_hash))
            }
            tl::enums::WebDocument::NoProxy(v) => (&v.url, v.size, &v.mime_type, None),
        };
        ReceivedPhoto::validate_metadata(url, mime_type).ok()?;
        Some((
            document,
            url,
            u32::try_from(size).ok()?,
            mime_type,
            access_hash,
        ))
    } else {
        None
    };
    let extended_media = match &value.extended_media {
        Some(v) => Some(extended(v)?),
        None => None,
    };
    let photo = match photo {
        Some((document, url, size, mime_type, access_hash)) => {
            let raw = raw(document)?;
            Some(ReceivedPhoto {
                url: url.clone(),
                size,
                mime_type: mime_type.clone(),
                access_hash,
                raw,
            })
        }
        None => None,
    };

    Some(Received {
        title: value.title.clone(),
        description: value.description.clone(),
        currency: value.currency.clone(),
        total_amount: value.total_amount,
        start_parameter: value.start_param.clone(),
        native: Some(NativeReceived {
            shipping_address_requested: value.shipping_address_requested,
            test: value.test,
            receipt_message,
            photo,
            extended_media,
        }),
    })
}
