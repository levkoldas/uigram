use super::{UpdateError, invalid};
use crate::{
    event::{RawFormat, RawUpdate},
    forwarding::received::{MAX_BYTES, Origin, Received},
    receipt::Protocol,
};
use serde_json::{Value, value::RawValue};

pub(super) fn received(
    origin: Option<(&Value, &RawValue)>,
    automatic: Option<bool>,
) -> Result<Option<Box<Received>>, UpdateError> {
    if origin.is_none() && automatic.is_none() {
        return Ok(None);
    }
    let (origin, raw) = if let Some((value, raw)) = origin {
        if raw.get().len() > MAX_BYTES {
            return Err(invalid("forward origin exceeds size limit"));
        }
        (
            Some(Origin::BotApi(super::reply::origin(value)?)),
            Some(RawUpdate {
                format: RawFormat::BotApi,
                bytes: raw.get().as_bytes().to_vec().into(),
            }),
        )
    } else {
        (None, None)
    };
    let received = Received {
        protocol: Protocol::BotApi,
        origin,
        automatic,
        raw,
    };
    received
        .validate()
        .map_err(|_| invalid("invalid forward attribution"))?;
    Ok(Some(Box::new(received)))
}
