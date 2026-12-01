use super::peer;
use crate::{
    event::{RawFormat, RawUpdate},
    forwarding::received::{MAX_BYTES, Origin, Received},
    model::MessageId,
    receipt::Protocol,
    reply::NativeOrigin,
};
use grammers_client::tl;

pub(super) fn origin(value: &tl::enums::MessageFwdHeader) -> NativeOrigin {
    let tl::enums::MessageFwdHeader::Header(o) = value;
    NativeOrigin {
        date: i64::from(o.date),
        sender: o.from_id.as_ref().map(peer),
        name: o.from_name.clone(),
        channel_post: o.channel_post.map(MessageId),
        signature: o.post_author.clone(),
        imported: o.imported,
        saved_out: o.saved_out,
        saved_peer: o.saved_from_peer.as_ref().map(peer),
        saved_message: o.saved_from_msg_id.map(MessageId),
        saved_sender: o.saved_from_id.as_ref().map(peer),
        saved_name: o.saved_from_name.clone(),
        saved_date: o.saved_date.map(i64::from),
        psa_type: o.psa_type.clone(),
    }
}
pub(super) fn received(value: &tl::enums::MessageFwdHeader) -> Result<Box<Received>, ()> {
    let raw = RawUpdate {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: crate::telegram::io::encoded(value, MAX_BYTES).map_err(|_| ())?,
    };
    let received = Received {
        protocol: Protocol::Native,
        origin: Some(Origin::Native(Box::new(origin(value)))),
        automatic: None,
        raw: Some(raw),
    };
    received.validate().map_err(|_| ())?;
    Ok(Box::new(received))
}
