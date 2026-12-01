//! Keep exact invite evidence binary on disk and compact in portable JSON.
use super::super::{InviteCommand, InviteOutcome, InviteState, invites::MAX_INVITE_RESPONSE_BYTES};
use crate::{codec::blob, event::RawFormat, transport::RawResponse};
use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::Error as _};

pub(super) const MAX_ENCODED_BYTES: usize = MAX_INVITE_RESPONSE_BYTES.div_ceil(3) * 4;

#[derive(Serialize)]
struct Encoded<'a> {
    command: &'a InviteCommand,
    state: &'a InviteState,
    format: &'a RawFormat,
    #[serde(serialize_with = "blob::serialize")]
    wire: &'a [u8],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Decoded {
    command: InviteCommand,
    state: InviteState,
    format: RawFormat,
    #[serde(deserialize_with = "deserialize_wire")]
    wire: Bytes,
}

fn deserialize_wire<'de, D: Deserializer<'de>>(d: D) -> Result<Bytes, D::Error> {
    blob::deserialize_bounded::<MAX_INVITE_RESPONSE_BYTES, _>(d)
}

pub(super) fn serialize<S: Serializer>(
    value: &InviteOutcome,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    if value.raw.bytes.len() > MAX_INVITE_RESPONSE_BYTES {
        return Err(S::Error::custom("invite response exceeds journal bound"));
    }
    Encoded {
        command: &value.command,
        state: &value.state,
        format: &value.raw.format,
        wire: &value.raw.bytes,
    }
    .serialize(serializer)
}
pub(super) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Box<InviteOutcome>, D::Error> {
    let value = Decoded::deserialize(deserializer)?;
    Ok(Box::new(InviteOutcome {
        command: value.command,
        state: value.state,
        raw: RawResponse {
            format: value.format,
            bytes: value.wire,
        },
    }))
}
