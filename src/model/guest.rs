//! Guest query identities and their isolated reply targets.

use super::{MessageId, Peer, SHA256_HEX_BYTES, Target, ValidationError};
use crate::event::QueryId;
use sha2::{Digest, Sha256};

const NATIVE_PREFIX: &str = "mt:";
const HTTP_PREFIX: &str = "http:";
pub(super) const MAX_ID_BYTES: usize = HTTP_PREFIX.len() + SHA256_HEX_BYTES;

fn query_digest(query_id: &QueryId) -> Result<(&'static str, [u8; 32]), ValidationError> {
    match query_id {
        QueryId::Mtproto(id) if *id != 0 => {
            Ok((NATIVE_PREFIX, Sha256::digest(id.to_be_bytes()).into()))
        }
        QueryId::BotApi(id) if QueryId::valid_http(id) => {
            Ok((HTTP_PREFIX, Sha256::digest(id.as_bytes()).into()))
        }
        _ => Err(ValidationError::InvalidId),
    }
}

impl Target {
    /// Build a separate routing/storage context for one guest query. A guest
    /// peer ID is context, not permission to send to an ordinary bot chat.
    /// The digest keeps opaque query strings out of storage keys and bounds
    /// their size. The original query ID remains in the event and raw update.
    pub fn guest(
        peer: Peer,
        thread: Option<MessageId>,
        query_id: &QueryId,
    ) -> Result<Self, ValidationError> {
        validate_address(peer, thread)?;
        let (prefix, digest) = query_digest(query_id)?;
        let id = crate::codec::prefixed_hex(prefix, &digest);
        Ok(Self::Guest { id, peer, thread })
    }

    /// Compare the canonical digest of the query to this validated target.
    pub(crate) fn matches_guest_query(&self, query: &QueryId) -> Result<bool, ValidationError> {
        let Self::Guest { id, .. } = self else {
            return Ok(false);
        };
        let (prefix, digest) = query_digest(query)?;
        Ok(id
            .strip_prefix(prefix)
            .is_some_and(|hex| crate::codec::matches_hex(hex, &digest)))
    }
}

pub(super) fn validate(
    id: &str,
    peer: Peer,
    thread: Option<MessageId>,
) -> Result<(), ValidationError> {
    validate_id(id)?;
    validate_address(peer, thread)
}

pub(super) fn validate_id(id: &str) -> Result<(), ValidationError> {
    let valid_digest = id
        .strip_prefix(NATIVE_PREFIX)
        .or_else(|| id.strip_prefix(HTTP_PREFIX))
        .is_some_and(|digest| {
            digest.len() == SHA256_HEX_BYTES
                && digest
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        });
    if !valid_digest {
        return Err(ValidationError::InvalidId);
    }
    Ok(())
}

fn validate_address(peer: Peer, thread: Option<MessageId>) -> Result<(), ValidationError> {
    if peer.bare_id() <= 0 || thread.is_some_and(|id| id.0 <= 0) {
        return Err(ValidationError::InvalidId);
    }
    Ok(())
}
