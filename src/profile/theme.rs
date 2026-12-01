//! Observations of link-sharing themes, separate from chat wallpapers and message styling.
use crate::{
    event::RawFormat,
    gift::Unique,
    model::{BotId, Peer},
    rate::RateController,
    reaction::CustomEmojiId,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BACKDROPS: usize = 4096;
pub const MAX_EMOJIS: usize = 6;
pub const MAX_TEXT_BYTES: usize = 64 * 1024;
pub(crate) fn invalid() -> TransportError {
    TransportError::Invalid("invalid share-theme query or observation".into())
}
fn raw_valid(raw: &RawResponse, protocol: Protocol, limit: usize) -> bool {
    !raw.bytes.is_empty()
        && raw.bytes.len() <= limit
        && matches!(
            (&raw.format, protocol),
            (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
                | (RawFormat::BotApi, Protocol::BotApi)
        )
}
pub(crate) fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => {
            TransportError::Retryable("share-theme read interrupted".into())
        }
        TransportError::NotFound | TransportError::NotModified => invalid(),
        other => other,
    }
}
/// Future HTTP objects retain their complete, bounded JSON object.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Unknown {
    pub kind: String,
    pub raw: RawResponse,
}
impl Unknown {
    fn validate(&self, protocol: Protocol, known: &[&str]) -> Result<(), TransportError> {
        if protocol != Protocol::BotApi
            || self.kind.is_empty()
            || self.kind.len() > 256
            || known.contains(&self.kind.as_str())
            || !raw_valid(&self.raw, protocol, MAX_TEXT_BYTES)
        {
            return Err(invalid());
        }
        #[derive(Deserialize)]
        struct WireKind<'a> {
            #[serde(rename = "type", borrow)]
            kind: std::borrow::Cow<'a, str>,
        }
        let mut json = serde_json::Deserializer::from_slice(&self.raw.bytes);
        let wire: WireKind<'_> =
            crate::model::deserialize_tagged_map(&mut json).map_err(|_| invalid())?;
        json.end().map_err(|_| invalid())?;
        if wire.kind != self.kind {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Emoji {
    Regular(String),
    Custom(CustomEmojiId),
    Unknown(Unknown),
}
impl Emoji {
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        match self {
            Self::Regular(v) if !v.is_empty() && v.len() <= 256 => Ok(()),
            Self::Custom(id) => crate::sticker::validate_emoji_id(id, protocol),
            Self::Unknown(v) => v.validate(protocol, &["emoji", "custom_emoji"]),
            _ => Err(invalid()),
        }
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub enum Theme {
    /// Explicit native default constructor; distinct from an omitted observation.
    Default,
    Emoji {
        /// Native absent vector and present empty vector remain distinct. HTTP always supplies a vector.
        emojis: Option<Vec<Emoji>>,
        /// Omitted means the server's default background. IDs are opaque signed integers.
        backdrop_id: Option<i32>,
    },
    UniqueGift(Box<Unique>),
    Unknown(Unknown),
}
impl Theme {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0 {
            return Err(invalid());
        }
        match self {
            Self::Default if protocol == Protocol::Native => Ok(()),
            Self::Emoji { emojis, .. } => {
                if protocol == Protocol::BotApi && emojis.is_none() {
                    return Err(invalid());
                }
                if let Some(emojis) = emojis {
                    if emojis.len() > MAX_EMOJIS {
                        return Err(invalid());
                    }
                    for emoji in emojis {
                        emoji.validate(protocol)?;
                    }
                }
                Ok(())
            }
            Self::UniqueGift(gift) => gift.validate(bot, protocol),
            Self::Unknown(v) => v.validate(protocol, &["emoji", "unique_gift"]),
            _ => Err(invalid()),
        }
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Colors {
    pub center: u32,
    pub edge: u32,
    pub pattern: u32,
    pub text: u32,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Backdrop {
    pub id: i32,
    pub name: String,
    pub colors: Colors,
}
impl Backdrop {
    pub fn validate(&self) -> Result<(), TransportError> {
        let c = &self.colors;
        if self.name.len() > MAX_TEXT_BYTES
            || [c.center, c.edge, c.pattern, c.text]
                .iter()
                .any(|v| *v > 0xffffff)
        {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    /// None requests a full list. Nonzero conditional hashes are native-only.
    Backdrops {
        hash: Option<i32>,
    },
    Profile {
        peer: Peer,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub bot: BotId,
    pub protocol: Protocol,
    pub request: Request,
}
impl Query {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0 || self.bot != bot || self.protocol != protocol {
            return Err(invalid());
        }
        match self.request {
            Request::Backdrops { hash: None } => Ok(()),
            Request::Backdrops { hash: Some(h) } if protocol == Protocol::Native && h != 0 => {
                Ok(())
            }
            Request::Profile {
                peer: Peer::User(1..) | Peer::Group(1..) | Peer::Channel(1..),
            } => Ok(()),
            _ => Err(invalid()),
        }
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub enum Data {
    Backdrops {
        hash: Option<i32>,
        backdrops: Vec<Backdrop>,
    },
    /// Only valid for a conditional native request. This contains no replacement catalog.
    NotModified,
    /// None means no theme was returned, not an inferred explicit default.
    Profile { theme: Option<Theme> },
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub query: Query,
    pub data: Data,
    /// Complete response, including ancillary peers and unprojected profile fields.
    pub raw: RawResponse,
}
impl Snapshot {
    pub fn validate(&self) -> Result<(), TransportError> {
        let q = &self.query;
        q.validate(q.bot, q.protocol)?;
        if !raw_valid(&self.raw, q.protocol, MAX_RESPONSE_BYTES) {
            return Err(invalid());
        }
        match (&q.request, &self.data) {
            (Request::Backdrops { .. }, Data::Backdrops { hash, backdrops }) => {
                if hash.is_some() != (q.protocol == Protocol::Native)
                    || backdrops.len() > MAX_BACKDROPS
                {
                    return Err(invalid());
                }
                let mut ids = std::collections::BTreeSet::new();
                for backdrop in backdrops {
                    backdrop.validate()?;
                    if !ids.insert(backdrop.id) {
                        return Err(invalid());
                    }
                }
            }
            (Request::Backdrops { hash: Some(_) }, Data::NotModified)
                if q.protocol == Protocol::Native => {}
            (Request::Profile { .. }, Data::Profile { theme }) => {
                if let Some(theme) = theme {
                    theme.validate(q.bot, q.protocol)?;
                }
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}
#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    async fn query_share_theme(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError>;
}

/// Deadline-bound reads with shared flood cooldown, cancellation and no retries.
pub struct Reader {
    transport: Arc<dyn Transport>,
    rate: Arc<RateController>,
    timeout: Duration,
}
impl Reader {
    pub fn new(
        transport: Arc<dyn Transport>,
        rate: Arc<RateController>,
        timeout: Duration,
    ) -> Result<Self, TransportError> {
        if transport.bot().0 <= 0
            || timeout.is_zero()
            || tokio::time::Instant::now().checked_add(timeout).is_none()
        {
            return Err(invalid());
        }
        Ok(Self {
            transport,
            rate,
            timeout,
        })
    }
    pub async fn read(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError> {
        query.validate(self.transport.bot(), self.transport.protocol())?;
        let snapshot = self
            .rate
            .read_with_cooldown(
                query.bot,
                self.timeout,
                cancel,
                "share-theme read",
                async |child| {
                    self.transport
                        .query_share_theme(query, child)
                        .await
                        .map_err(read_error)
                },
            )
            .await?;
        snapshot.validate()?;
        if snapshot.query != *query {
            return Err(invalid());
        }
        Ok(snapshot)
    }
}
crate::stars::redacted!(
    Unknown, Emoji, Theme, Colors, Backdrop, Request, Query, Data, Snapshot
);
