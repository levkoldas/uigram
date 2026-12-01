//! Transient acknowledgements for data callbacks, separate from durable replies and game launches.

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use crate::{
    event::{Envelope, Event, QueryId, RawFormat},
    model::{BotId, RemoteMessage},
    receipt::Protocol,
    transport::TransportError,
};

/// Acknowledge a button press silently or show a brief, non-modal notification.
#[derive(Clone, Copy, Default)]
pub enum Answer<'a> {
    #[default]
    Silent,
    /// A notification of 1–200 Unicode characters, without NUL.
    Toast(&'a str),
}

/// Time-sensitive acknowledgement, not a durable operation receipt. Live adapters
/// isolate its bounded admission and flood cooldown from ordinary outbound work.
/// They make at most one attempt in three seconds, including admission, and
/// require a complete positive reply. Interruption after dispatch does not prove
/// the acknowledgement failed.
#[async_trait]
pub trait Acknowledger: Send + Sync {
    async fn acknowledge(
        &self,
        bot: BotId,
        query: &QueryId,
        answer: Answer<'_>,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError>;
}

pub(crate) struct DataCallback<'a> {
    pub query_id: &'a QueryId,
    #[cfg_attr(not(feature = "security"), allow(dead_code))]
    pub message: Option<&'a RemoteMessage>,
    #[cfg_attr(not(feature = "security"), allow(dead_code))]
    pub data: &'a [u8],
}

pub(crate) enum EvidenceError {
    NotDataCallback,
    InvalidContext,
}

pub(crate) fn data_callback(envelope: &Envelope) -> Result<DataCallback<'_>, EvidenceError> {
    let Event::Callback {
        query_id,
        message,
        data,
        game: None,
    } = &envelope.event
    else {
        return Err(EvidenceError::NotDataCallback);
    };
    envelope
        .validate_scope()
        .map_err(|_| EvidenceError::InvalidContext)?;
    let protocol = query_protocol(query_id).ok_or(EvidenceError::InvalidContext)?;
    if envelope.raw.as_ref().is_some_and(|raw| {
        !matches!(
            (protocol, &raw.format),
            (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                | (Protocol::BotApi, RawFormat::BotApi)
        )
    }) {
        return Err(EvidenceError::InvalidContext);
    }
    Ok(DataCallback {
        query_id,
        message: message.as_ref(),
        data,
    })
}

fn query_protocol(query: &QueryId) -> Option<Protocol> {
    if !query.is_valid() {
        return None;
    }
    Some(match query {
        QueryId::Mtproto(_) => Protocol::Native,
        QueryId::BotApi(_) => Protocol::BotApi,
    })
}

#[cfg(any(feature = "bot-api", feature = "telegram"))]
pub(crate) const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

pub(crate) fn validate_answer<'a>(
    bot: BotId,
    query: &QueryId,
    expected: Option<(BotId, Protocol)>,
    answer: Answer<'a>,
) -> Result<Option<&'a str>, TransportError> {
    let protocol = query_protocol(query);
    if bot.0 <= 0
        || protocol.is_none()
        || expected.is_some_and(|(owner, expected)| bot != owner || protocol != Some(expected))
    {
        return Err(TransportError::Invalid(
            "invalid callback query identity".into(),
        ));
    }
    match answer {
        Answer::Silent => Ok(None),
        Answer::Toast(text) => {
            let mut chars = text.chars();
            if !text.is_empty()
                && chars.by_ref().take(200).all(|c| c != '\0')
                && chars.next().is_none()
            {
                Ok(Some(text))
            } else {
                Err(TransportError::Invalid("invalid callback toast".into()))
            }
        }
    }
}

#[cfg(any(feature = "bot-api", feature = "telegram"))]
pub(crate) fn confirm(result: bool) -> Result<(), TransportError> {
    if result {
        Ok(())
    } else {
        Err(TransportError::Uncertain(
            "Telegram did not confirm callback acknowledgement".into(),
        ))
    }
}
