use super::{SHA256_HEX_BYTES, Target, ValidationError};
use sha2::{Digest, Sha256};

const PREFIX: &str = "mt:ephemeral:";
pub(super) const MAX_ID_BYTES: usize = PREFIX.len() + SHA256_HEX_BYTES;
impl Target {
    /// Stable isolated storage/routing for a native callback with no peer.
    /// The opaque query ID is not a chat ID and never becomes a wire address.
    pub fn peerless_callback(query_id: i64) -> Self {
        Self::Callback {
            id: crate::codec::prefixed_hex(PREFIX, &Sha256::digest(query_id.to_be_bytes())),
        }
    }

    pub(crate) fn matches_peerless_callback(&self, query_id: i64) -> bool {
        query_id != 0
            && matches!(self, Self::Callback { id } if id.strip_prefix(PREFIX).is_some_and(|hex| {
                crate::codec::matches_hex(hex, &Sha256::digest(query_id.to_be_bytes()))
            }))
    }
}
pub(super) fn validate(id: &str) -> Result<(), ValidationError> {
    if id.strip_prefix(PREFIX).is_some_and(|v| {
        v.len() == SHA256_HEX_BYTES && v.bytes().all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f'))
    }) {
        Ok(())
    } else {
        Err(ValidationError::InvalidId)
    }
}
