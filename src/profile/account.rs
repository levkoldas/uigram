//! Query-bound observations of the account profile visible to the current bot.
use super::photo::{Photo, downloadable_http_file};
use crate::{
    event::RawFormat,
    model::{BotApiFile, BotId, MediaKind, MessageId, Peer, UserId},
    receipt::Protocol,
    sticker::Sticker,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_TEXT_BYTES: usize = 64 * 1024;
pub const MAX_INTERVALS: usize = 256;
pub const MAX_USERNAMES: usize = 64;
pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => {
            TransportError::Retryable("account-profile read interrupted".into())
        }
        TransportError::NotFound | TransportError::NotModified => {
            invalid("account-profile read returned no usable identity")
        }
        other => other,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub bot: BotId,
    pub protocol: Protocol,
    pub user: UserId,
}
impl Query {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0
            || self.bot != bot
            || self.protocol != protocol
            || self.user.0 <= 0
            || (protocol == Protocol::BotApi && Peer::User(self.user.0).bot_api_id().is_none())
        {
            return Err(invalid("invalid account-profile query identity"));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Username {
    pub name: String,
    /// HTTP active_usernames has no editable/deletable/expired observations.
    pub editable: Option<bool>,
    pub active: bool,
    pub deletable: Option<bool>,
    pub expired: Option<bool>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeIdentity {
    pub deleted: bool,
    pub minimal: bool,
    pub bot: bool,
    pub verified: bool,
    pub restricted: bool,
    pub scam: bool,
    pub fake: bool,
    pub premium: bool,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub user: UserId,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub username: Option<String>,
    pub usernames: Option<Vec<Username>>,
    pub native: Option<NativeIdentity>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Birthday {
    pub day: u8,
    pub month: u8,
    /// Missing year is retained; no age is inferred.
    pub year: Option<u32>,
}
impl Birthday {
    pub fn validate(&self) -> Result<(), TransportError> {
        let leap = self
            .year
            .is_none_or(|y| y % 4 == 0 && (y % 100 != 0 || y % 400 == 0));
        let days = match self.month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 if leap => 29,
            2 => 28,
            _ => 0,
        };
        if self.day == 0
            || self.day > days
            || self.year.is_some_and(|y| y == 0 || y > i32::MAX as u32)
        {
            return Err(invalid("invalid observed birthday"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Interval {
    /// Monday-based minute, inclusive upper bound 10080.
    pub opening_minute: u16,
    /// Can extend into the following Monday (upper bound 11520).
    pub closing_minute: u16,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpeningHours {
    pub time_zone: String,
    /// Wire order and duplicate/overlapping intervals are preserved.
    pub intervals: Vec<Interval>,
    /// A native server observation, not calculated from the local clock.
    pub open_now: Option<bool>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Coordinates {
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub latitude: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub longitude: f64,
    #[serde(serialize_with = "crate::codec::serialize_optional_finite")]
    pub accuracy_radius: Option<f64>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Location {
    pub address: String,
    pub coordinates: Option<Coordinates>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum IntroSticker {
    /// Native documentEmpty. This is not a reusable file reference.
    Unavailable {
        id: i64,
    },
    Sticker(Box<Sticker>),
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intro {
    pub title: Option<String>,
    pub description: Option<String>,
    pub sticker: Option<IntroSticker>,
}
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Business {
    pub intro: Option<Intro>,
    pub location: Option<Location>,
    pub opening_hours: Option<OpeningHours>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Photos {
    /// Roles are distinct. Their absence is not evidence of a missing private photo.
    Native {
        personal: Option<Box<Photo>>,
        profile: Option<Box<Photo>>,
        fallback: Option<Box<Photo>>,
    },
    Http {
        photo: Option<HttpPhoto>,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Chat-photo IDs permit downloads only, and expire when the photo changes.
pub struct HttpPhoto {
    pub small: BotApiFile,
    pub big: BotApiFile,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersonalChannel {
    /// Positive native channel ID, normalized from the HTTP dialog ID when necessary.
    pub id: i64,
    pub title: Option<String>,
    pub username: Option<String>,
    /// Native last-message observation; absent for HTTP.
    pub last_message: Option<MessageId>,
}

/// A bounded HTTP read of the personal channel currently linked by a user.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersonalChatQuery {
    pub bot: BotId,
    pub user: UserId,
    /// Maximum count, 1 through 20, not a pagination cursor.
    pub limit: u8,
}

impl PersonalChatQuery {
    #[cfg(feature = "bot-api")]
    pub(crate) fn validate(self, bot: BotId) -> Result<(), TransportError> {
        Query {
            bot: self.bot,
            protocol: Protocol::BotApi,
            user: self.user,
        }
        .validate(bot, Protocol::BotApi)?;
        if !(1..=20).contains(&self.limit) {
            return Err(invalid("personal-chat message limit must be 1..=20"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersonalChatMessage {
    pub id: MessageId,
    pub date: u64,
}

/// Snapshot of the exact HTTP response. This observation is not inbox input,
/// does not prove membership and does not authorize messaging the channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersonalChatMessages {
    pub query: PersonalChatQuery,
    /// Positive native channel ID; absent when the response list is empty.
    pub channel: Option<i64>,
    pub messages: Vec<PersonalChatMessage>,
    pub raw: RawResponse,
}
/// Ratings may be negative. These are exact integer observations, not balances.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rating {
    pub level: i32,
    pub rating: i64,
    pub current_level_rating: i64,
    pub next_level_rating: Option<i64>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingRating {
    pub rating: Rating,
    pub date: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedGifts {
    pub unlimited: bool,
    pub limited: bool,
    pub unique: bool,
    pub premium_subscription: bool,
    pub from_channels: bool,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stars {
    pub rating: Option<Rating>,
    pub pending_rating: Option<PendingRating>,
    pub paid_message_stars: Option<u64>,
    pub displayed_gift_count: Option<u32>,
    /// None means the response did not expose acceptance settings.
    pub accepted_gifts: Option<AcceptedGifts>,
    pub display_gifts_button: Option<bool>,
}

/// Flags observed by this caller. They are not authorization for future mutations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeDetails {
    pub blocked: bool,
    pub phone_calls_available: bool,
    pub phone_calls_private: bool,
    pub video_calls_available: bool,
    pub voice_messages_forbidden: bool,
    pub can_pin_message: bool,
    pub has_scheduled: bool,
    pub translations_disabled: bool,
    pub stories_pinned_available: bool,
    pub blocked_my_stories_from: bool,
    pub wallpaper_overridden: bool,
    pub contact_require_premium: bool,
    pub read_dates_private: bool,
    pub sponsored_enabled: bool,
    pub can_view_revenue: bool,
    pub bot_can_manage_emoji_status: bool,
    pub noforwards_my_enabled: bool,
    pub noforwards_peer_enabled: bool,
    pub unofficial_security_risk: bool,
    pub common_chats_count: u32,
    pub pinned_message: Option<MessageId>,
    pub auto_delete_seconds: Option<u32>,
    pub bot_manager: Option<UserId>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpDetails {
    pub has_private_forwards: Option<bool>,
    pub has_restricted_voice_and_video_messages: Option<bool>,
    pub has_protected_content: Option<bool>,
    pub auto_delete_seconds: Option<u32>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Details {
    Native(NativeDetails),
    Http(HttpDetails),
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub query: Query,
    /// Native full_user.id binds the query even if no matching non-empty User is
    /// included in the ancillary vector. Other users never supply this identity.
    pub identity: Option<Identity>,
    pub about: Option<String>,
    pub birthday: Option<Birthday>,
    pub business: Business,
    pub photos: Photos,
    pub personal_channel: Option<PersonalChannel>,
    pub stars: Stars,
    /// Theme of the link-sharing screen; omission does not imply an explicit default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share_theme: Option<super::theme::Theme>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wallet_card: Option<crate::wallet::Card>,
    /// Colors and status from the queried account, never an unrelated ancillary user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub appearance: Option<super::appearance::Appearance>,
    /// First displayed audio, not a complete list or a visibility guarantee.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_audio: Option<super::audio::Audio>,
    pub details: Details,
    /// Exact HTTP envelope or original canonical native `users.UserFull`.
    /// Includes settings, bot info, notifications and fields not normalized here.
    pub raw: RawResponse,
}
fn text(s: &Option<String>) -> bool {
    s.as_ref().is_none_or(|s| s.len() <= MAX_TEXT_BYTES)
}
impl Snapshot {
    pub fn validate(&self) -> Result<(), TransportError> {
        let q = &self.query;
        q.validate(q.bot, q.protocol)?;
        if let Some(audio) = &self.first_audio {
            audio.validate(q.bot, q.protocol)?;
        }
        if let Some(appearance) = &self.appearance {
            if self.identity.is_none() {
                return Err(invalid("account appearance lacks its user identity"));
            }
            appearance.validate(q.protocol)?;
        }
        if let Some(card) = &self.wallet_card {
            card.validate_for(q.bot, q.protocol)?;
        }
        if let Some(theme) = &self.share_theme {
            theme.validate(q.bot, q.protocol)?;
        }
        let valid_raw = match (&self.raw.format, q.protocol) {
            (RawFormat::Mtproto { layer }, Protocol::Native) => *layer > 0,
            (RawFormat::BotApi, Protocol::BotApi) => true,
            _ => false,
        };
        if !valid_raw
            || self.raw.bytes.is_empty()
            || self.raw.bytes.len() > MAX_RESPONSE_BYTES
            || !text(&self.about)
        {
            return Err(invalid(
                "invalid account-profile response bounds or protocol",
            ));
        }
        if let Some(i) = &self.identity {
            if i.user != q.user
                || !text(&i.first_name)
                || !text(&i.last_name)
                || !text(&i.username)
                || (i.native.is_some() != (q.protocol == Protocol::Native))
                || i.usernames.as_ref().is_some_and(|v| {
                    v.len() > MAX_USERNAMES
                        || v.iter().any(|u| {
                            u.name.is_empty()
                                || u.name.len() > 4096
                                || (q.protocol == Protocol::BotApi
                                    && (!u.active
                                        || u.editable.is_some()
                                        || u.deletable.is_some()
                                        || u.expired.is_some()))
                                || (q.protocol == Protocol::Native
                                    && (u.editable.is_none()
                                        || u.deletable.is_none()
                                        || u.expired.is_none()))
                        })
                })
            {
                return Err(invalid("invalid account-profile identity"));
            }
        } else if q.protocol == Protocol::BotApi {
            return Err(invalid("HTTP profile lacks its private-chat identity"));
        }
        if let Some(b) = &self.birthday {
            b.validate()?;
        }
        if let Some(i) = &self.business.intro {
            if !text(&i.title) || !text(&i.description) {
                return Err(invalid("oversized business intro"));
            }
            match &i.sticker {
                Some(IntroSticker::Unavailable { .. }) if q.protocol != Protocol::Native => {
                    return Err(invalid("native intro sticker in HTTP profile"));
                }
                Some(IntroSticker::Sticker(v)) => v.validate(q.bot, q.protocol)?,
                _ => {}
            }
        }
        if let Some(l) = &self.business.location
            && (l.address.len() > MAX_TEXT_BYTES
                || l.coordinates.as_ref().is_some_and(|c| {
                    !c.latitude.is_finite()
                        || !(-90.0..=90.0).contains(&c.latitude)
                        || !c.longitude.is_finite()
                        || !(-180.0..=180.0).contains(&c.longitude)
                        || c.accuracy_radius.is_some_and(|v| !v.is_finite() || v < 0.0)
                }))
        {
            return Err(invalid("invalid business location"));
        }
        if let Some(h) = &self.business.opening_hours
            && (h.time_zone.is_empty()
                || h.time_zone.len() > 256
                || h.intervals.len() > MAX_INTERVALS
                || (h.open_now.is_some() != (q.protocol == Protocol::Native))
                || h.intervals.iter().any(|i| {
                    i.opening_minute > 10080
                        || i.closing_minute > 11520
                        || (q.protocol == Protocol::Native && i.closing_minute == 0)
                        || i.closing_minute < i.opening_minute
                }))
        {
            return Err(invalid("invalid business opening hours"));
        }
        match (&self.photos, q.protocol) {
            (
                Photos::Native {
                    personal,
                    profile,
                    fallback,
                },
                Protocol::Native,
            ) => {
                for p in [personal, profile, fallback].into_iter().flatten() {
                    match p.as_ref() {
                        Photo::Unavailable { .. } => {}
                        Photo::Native(p) if p.validate(q.bot) => {}
                        _ => return Err(invalid("invalid account profile photo")),
                    }
                }
            }
            (Photos::Http { photo: Some(photo) }, Protocol::BotApi) => {
                if !downloadable_http_file(&photo.small, q.bot, MediaKind::Photo)
                    || !downloadable_http_file(&photo.big, q.bot, MediaKind::Photo)
                {
                    return Err(invalid("invalid account profile photo"));
                }
            }
            (Photos::Http { photo: None }, Protocol::BotApi) => {}
            _ => return Err(invalid("profile photos use another protocol")),
        }
        if let Some(c) = &self.personal_channel
            && (c.id <= 0
                || !text(&c.title)
                || !text(&c.username)
                || c.last_message.is_some_and(|m| m.0 < 0)
                || (q.protocol == Protocol::Native && c.last_message.is_none())
                || (q.protocol == Protocol::BotApi && c.last_message.is_some()))
        {
            return Err(invalid("invalid personal channel"));
        }
        if self
            .stars
            .paid_message_stars
            .is_some_and(|s| s > i64::MAX as u64)
            || self
                .stars
                .displayed_gift_count
                .is_some_and(|n| n > i32::MAX as u32)
            || self
                .stars
                .pending_rating
                .as_ref()
                .is_some_and(|p| p.date > i32::MAX as u64)
        {
            return Err(invalid("invalid profile Stars observation"));
        }
        match (&self.details, q.protocol) {
            (Details::Native(d), Protocol::Native)
                if d.common_chats_count <= i32::MAX as u32
                    && d.pinned_message.is_none_or(|m| m.0 > 0)
                    && d.auto_delete_seconds.is_none_or(|s| s <= i32::MAX as u32)
                    && d.bot_manager.is_none_or(|u| u.0 > 0)
                    && self.stars.display_gifts_button.is_some() => {}
            (Details::Http(_), Protocol::BotApi)
                if self.stars.accepted_gifts.is_some()
                    && self.stars.pending_rating.is_none()
                    && self.stars.displayed_gift_count.is_none()
                    && self.stars.display_gifts_button.is_none() => {}
            _ => return Err(invalid("invalid protocol-specific profile details")),
        }
        Ok(())
    }
}

// Profile text, dates and coordinates are personal data. Debug exposes shape only.
macro_rules! redacted_debug {
    ($($ty:ty),* $(,)?) => { $(impl std::fmt::Debug for $ty {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct(stringify!($ty)).finish_non_exhaustive()
        }
    })* };
}
redacted_debug!(
    Username,
    Identity,
    Birthday,
    OpeningHours,
    Coordinates,
    Location,
    Intro,
    Business,
    PersonalChannel
);
impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountProfile")
            .field("query", &self.query)
            .field("has_identity", &self.identity.is_some())
            .finish_non_exhaustive()
    }
}
#[async_trait::async_trait]
pub trait ReadTransport: Send + Sync {
    /// One ordinary read under current visibility. No business connection wrapper,
    /// lifecycle event, state mutation, hidden-field lookup or automatic retry.
    async fn account_profile(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError>;
}
