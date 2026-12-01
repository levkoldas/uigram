//! HTTP account-profile observations from exact private-user getChat reads.
use super::{ApiError, Client};
use crate::{
    event::RawFormat,
    model::{BotApiFile, BotId, MediaKind, MessageId, Peer, UserId},
    profile::{
        account::{self, *},
        appearance::{self, Appearance, EmojiStatus, Palette},
    },
    reaction::CustomEmojiId,
    receipt::{BoundedSequence, HttpObject, Protocol, http_some, http_success},
    transport::{RawResponse, TransportError},
};
use frankenstein::methods::GetUserPersonalChatMessagesParams;
use serde::{
    Deserialize, Deserializer,
    de::{self, DeserializeSeed, SeqAccess, Visitor},
};
use serde_json::{Value, json, value::RawValue};
use std::fmt;
use tokio_util::sync::CancellationToken;

const PROFILE_METHOD: &str = "getChat";
const PERSONAL_CHAT_METHOD: &str = "getUserPersonalChatMessages";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    [PROFILE_METHOD, PERSONAL_CHAT_METHOD]
        .iter()
        .any(|candidate| method.eq_ignore_ascii_case(candidate))
        .then_some(MAX_RESPONSE_BYTES)
}

fn read_error(error: ApiError) -> TransportError {
    match error {
        ApiError::MethodResponseTooLarge { .. } => invalid("oversized HTTP account observation"),
        other => account::read_error(other.transport_error()),
    }
}

pub fn request(bot: BotId, query: &Query) -> Result<(&'static str, Value), TransportError> {
    query.validate(bot, Protocol::BotApi)?;
    Ok((PROFILE_METHOD, json!({"chat_id":query.user.0})))
}
#[derive(Deserialize)]
struct WireProfile<'a> {
    accent_color_id: Option<u32>,
    background_custom_emoji_id: Option<String>,
    profile_accent_color_id: Option<u32>,
    profile_background_custom_emoji_id: Option<String>,
    emoji_status_custom_emoji_id: Option<String>,
    emoji_status_expiration_date: Option<u64>,
    #[serde(default, deserialize_with = "http_some")]
    first_profile_audio: Option<HttpObject<super::profile_audio::WireAudio>>,
    id: i64,
    #[serde(rename = "type")]
    kind: ChatKind,
    first_name: Option<String>,
    last_name: Option<String>,
    username: Option<String>,
    #[serde(default, deserialize_with = "usernames")]
    active_usernames: Option<Vec<Username>>,
    bio: Option<String>,
    #[serde(default, borrow, deserialize_with = "http_some")]
    share_theme: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "http_some")]
    ton_wallet_card: Option<&'a RawValue>,
    #[serde(default, deserialize_with = "http_some")]
    birthdate: Option<HttpObject<WireBirthday>>,
    #[serde(default, deserialize_with = "http_some")]
    photo: Option<HttpObject<WirePhoto>>,
    #[serde(default, borrow, deserialize_with = "http_some")]
    business_intro: Option<HttpObject<WireIntro<'a>>>,
    #[serde(default, deserialize_with = "http_some")]
    business_location: Option<HttpObject<WireLocation>>,
    #[serde(default, deserialize_with = "http_some")]
    business_opening_hours: Option<HttpObject<WireHours>>,
    #[serde(default, deserialize_with = "http_some")]
    personal_chat: Option<HttpObject<WireChat>>,
    #[serde(default, deserialize_with = "http_some")]
    rating: Option<HttpObject<WireRating>>,
    paid_message_star_count: Option<u64>,
    accepted_gift_types: HttpObject<WireGifts>,
    has_private_forwards: Option<bool>,
    has_restricted_voice_and_video_messages: Option<bool>,
    has_protected_content: Option<bool>,
    message_auto_delete_time: Option<u32>,
}
#[derive(Deserialize)]
struct WireBirthday {
    day: u8,
    month: u8,
    year: Option<u32>,
}
#[derive(Deserialize)]
struct WireInterval {
    opening_minute: u16,
    closing_minute: u16,
}
#[derive(Deserialize)]
struct WireRating {
    level: i32,
    rating: i64,
    current_level_rating: i64,
    next_level_rating: Option<i64>,
}
#[derive(Deserialize)]
struct WirePhoto {
    small_file_id: String,
    small_file_unique_id: String,
    big_file_id: String,
    big_file_unique_id: String,
}
#[derive(Deserialize)]
struct WireIntro<'a> {
    title: Option<String>,
    message: Option<String>,
    #[serde(default, borrow, deserialize_with = "http_some")]
    sticker: Option<&'a RawValue>,
}
#[derive(Deserialize)]
struct WireLocation {
    address: String,
    #[serde(default, deserialize_with = "http_some")]
    location: Option<HttpObject<WireCoordinates>>,
}
#[derive(Deserialize)]
struct WireCoordinates {
    latitude: f64,
    longitude: f64,
    horizontal_accuracy: Option<f64>,
}
#[derive(Deserialize)]
struct WireHours {
    time_zone_name: String,
    #[serde(deserialize_with = "intervals")]
    opening_hours: Vec<Interval>,
}
#[derive(Deserialize)]
struct WireChat {
    id: i64,
    #[serde(rename = "type")]
    kind: ChatKind,
    title: Option<String>,
    username: Option<String>,
}
#[derive(Deserialize)]
struct WireGifts {
    unlimited_gifts: bool,
    limited_gifts: bool,
    unique_gifts: bool,
    premium_subscription: bool,
    gifts_from_channels: bool,
}

#[derive(PartialEq)]
enum ChatKind {
    Private,
    Channel,
}

impl<'de> Deserialize<'de> for ChatKind {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Kind;
        impl Visitor<'_> for Kind {
            type Value = ChatKind;

            fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
                out.write_str("a private or channel chat type string")
            }

            fn visit_str<E: de::Error>(self, kind: &str) -> Result<ChatKind, E> {
                match kind {
                    "private" => Ok(ChatKind::Private),
                    "channel" => Ok(ChatKind::Channel),
                    _ => Err(E::unknown_variant(kind, &["private", "channel"])),
                }
            }
        }
        de.deserialize_str(Kind)
    }
}

fn usernames<'de, D: Deserializer<'de>>(de: D) -> Result<Option<Vec<Username>>, D::Error> {
    BoundedSequence::new(MAX_USERNAMES, |name: String| Username {
        name,
        active: true,
        editable: None,
        deletable: None,
        expired: None,
    })
    .deserialize(de)
    .map(Some)
}

fn intervals<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<Interval>, D::Error> {
    BoundedSequence::new(MAX_INTERVALS, |HttpObject(v): HttpObject<WireInterval>| {
        Interval {
            opening_minute: v.opening_minute,
            closing_minute: v.closing_minute,
        }
    })
    .deserialize(de)
}

fn palette(id: Option<u32>, background: Option<String>) -> Option<Palette> {
    if id.is_none() && background.is_none() {
        return None;
    }
    Some(Palette::Standard {
        id,
        background_emoji: background.map(CustomEmojiId::BotApi),
    })
}

pub fn response(query: &Query, bytes: bytes::Bytes) -> Result<Snapshot, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    response_with_result(query, bytes, None)
}

fn response_with_result(
    query: &Query,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
) -> Result<Snapshot, TransportError> {
    if bytes.is_empty() || bytes.len() > MAX_RESPONSE_BYTES {
        return Err(invalid("empty or oversized HTTP account profile"));
    }
    let bad = || invalid("invalid HTTP account-profile response");
    let HttpObject(v): HttpObject<WireProfile<'_>> = match result {
        Some(result) => serde_json::from_slice(&bytes[result]).map_err(|_| bad())?,
        None => http_success(&bytes).ok_or_else(bad)?,
    };
    if v.id != query.user.0 || v.kind != ChatKind::Private {
        return Err(invalid(
            "HTTP account profile returned another identity or chat type",
        ));
    }
    let personal_channel = v
        .personal_chat
        .map(|HttpObject(c)| {
            if c.kind != ChatKind::Channel {
                return Err(invalid("personal chat is not a channel"));
            }
            let Peer::Channel(id) = super::updates::peer_from_chat(c.id, "channel")
                .map_err(|_| invalid("invalid personal channel ID"))?
            else {
                return Err(invalid("invalid personal channel peer"));
            };
            Ok(PersonalChannel {
                id,
                title: c.title,
                username: c.username,
                last_message: None,
            })
        })
        .transpose()?;
    let intro = v
        .business_intro
        .map(|HttpObject(v)| {
            Ok::<_, TransportError>(Intro {
                title: v.title,
                description: v.message,
                sticker: v
                    .sticker
                    .map(|s| {
                        super::sticker::profile_sticker(query.bot, s)
                            .map(|s| IntroSticker::Sticker(Box::new(s)))
                            .map_err(|_| invalid("invalid HTTP business intro sticker"))
                    })
                    .transpose()?,
            })
        })
        .transpose()?;
    let file = |id, unique| BotApiFile {
        bot: query.bot,
        kind: MediaKind::Photo,
        file_id: id,
        file_unique_id: Some(unique),
    };
    let emoji_status = match (
        v.emoji_status_custom_emoji_id,
        v.emoji_status_expiration_date,
    ) {
        (None, None) => None,
        (Some(id), until) => Some(EmojiStatus::Emoji {
            emoji: CustomEmojiId::BotApi(id),
            until,
        }),
        (None, Some(_)) => return Err(appearance::invalid()),
    };
    let appearance = Appearance {
        name_color: palette(v.accent_color_id, v.background_custom_emoji_id),
        profile_color: palette(
            v.profile_accent_color_id,
            v.profile_background_custom_emoji_id,
        ),
        emoji_status,
    };
    let HttpObject(gifts) = v.accepted_gift_types;
    let snapshot = Snapshot {
        appearance: appearance.observed(),
        first_audio: v
            .first_profile_audio
            .map(|HttpObject(v)| v.observation(query.bot)),
        wallet_card: v
            .ton_wallet_card
            .map(|v| super::wallet::card_from_raw(query.bot, v))
            .transpose()?,
        query: query.clone(),
        share_theme: v
            .share_theme
            .map(|v| super::profile_theme::project_raw_theme(query.bot, v))
            .transpose()?,
        identity: Some(Identity {
            user: UserId(v.id),
            first_name: v.first_name,
            last_name: v.last_name,
            username: v.username,
            usernames: v.active_usernames,
            native: None,
        }),
        about: v.bio,
        birthday: v.birthdate.map(|HttpObject(b)| Birthday {
            day: b.day,
            month: b.month,
            year: b.year,
        }),
        business: Business {
            intro,
            location: v.business_location.map(|HttpObject(v)| Location {
                address: v.address,
                coordinates: v.location.map(|HttpObject(c)| Coordinates {
                    latitude: c.latitude,
                    longitude: c.longitude,
                    accuracy_radius: c.horizontal_accuracy,
                }),
            }),
            opening_hours: v.business_opening_hours.map(|HttpObject(v)| OpeningHours {
                time_zone: v.time_zone_name,
                intervals: v.opening_hours,
                open_now: None,
            }),
        },
        photos: Photos::Http {
            photo: v.photo.map(|HttpObject(v)| HttpPhoto {
                small: file(v.small_file_id, v.small_file_unique_id),
                big: file(v.big_file_id, v.big_file_unique_id),
            }),
        },
        personal_channel,
        stars: Stars {
            rating: v.rating.map(|HttpObject(r)| Rating {
                level: r.level,
                rating: r.rating,
                current_level_rating: r.current_level_rating,
                next_level_rating: r.next_level_rating,
            }),
            paid_message_stars: v.paid_message_star_count,
            accepted_gifts: Some(AcceptedGifts {
                unlimited: gifts.unlimited_gifts,
                limited: gifts.limited_gifts,
                unique: gifts.unique_gifts,
                premium_subscription: gifts.premium_subscription,
                from_channels: gifts.gifts_from_channels,
            }),
            ..Default::default()
        },
        details: Details::Http(HttpDetails {
            has_private_forwards: v.has_private_forwards,
            has_restricted_voice_and_video_messages: v.has_restricted_voice_and_video_messages,
            has_protected_content: v.has_protected_content,
            auto_delete_seconds: v.message_auto_delete_time,
        }),
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    };
    snapshot.validate()?;
    Ok(snapshot)
}
#[async_trait::async_trait]
impl ReadTransport for Client {
    async fn account_profile(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError> {
        let (method, params) = request(self.bot(), query)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(method, &params)
            .await
            .map_err(read_error)?;
        response_with_result(query, bytes, Some(result))
    }
}

impl Client {
    /// Read recent posts from the user's current personal channel without
    /// assuming that a previous `getChat` observation is still current.
    pub async fn personal_chat_messages(
        &self,
        query: PersonalChatQuery,
        cancel: &CancellationToken,
    ) -> Result<PersonalChatMessages, TransportError> {
        query.validate(self.bot())?;
        let params = GetUserPersonalChatMessagesParams {
            user_id: query.user.0 as u64,
            limit: query.limit,
        };
        let (body, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(PERSONAL_CHAT_METHOD, &params)
            .await
            .map_err(read_error)?;
        if body.len() > MAX_RESPONSE_BYTES {
            return Err(invalid("invalid personal-chat message response"));
        }
        let (channel, messages) = personal_chat_result(&body[result], query.limit)?;
        Ok(PersonalChatMessages {
            query,
            channel,
            messages,
            raw: RawResponse {
                format: RawFormat::BotApi,
                bytes: body,
            },
        })
    }
}

fn personal_chat_result(
    bytes: &[u8],
    limit: u8,
) -> Result<(Option<i64>, Vec<PersonalChatMessage>), TransportError> {
    #[derive(Deserialize)]
    struct Message {
        message_id: i32,
        date: u64,
        chat: HttpObject<Chat>,
    }
    #[derive(Deserialize)]
    struct Chat {
        id: i64,
        #[serde(rename = "type")]
        kind: ChatKind,
    }
    struct Posts(u8);
    impl<'de> Visitor<'de> for Posts {
        type Value = (Option<i64>, Vec<PersonalChatMessage>);

        fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
            out.write_str("an array of personal-channel messages")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut messages: Vec<PersonalChatMessage> = Vec::new();
            let mut channel = None;
            for _ in 0..self.0 {
                let Some(HttpObject(item)) = seq.next_element::<HttpObject<Message>>()? else {
                    return Ok((channel, messages));
                };
                let HttpObject(chat) = item.chat;
                let Ok(Peer::Channel(id)) = super::updates::peer_from_chat(chat.id, "channel")
                else {
                    return Err(de::Error::custom("invalid personal channel identity"));
                };
                let message_id = MessageId(item.message_id);
                if chat.kind != ChatKind::Channel
                    || channel.is_some_and(|previous| previous != id)
                    || item.message_id <= 0
                    || item.date == 0
                    || messages.iter().any(|previous| previous.id == message_id)
                {
                    return Err(de::Error::custom(
                        "invalid or inconsistent personal channel post",
                    ));
                }
                channel = Some(id);
                messages.push(PersonalChatMessage {
                    id: message_id,
                    date: item.date,
                });
            }
            let _ = seq.next_element_seed(crate::codec::RejectExtra(None))?;
            Ok((channel, messages))
        }
    }

    let bad = |_| invalid("invalid personal-chat message response");
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let posts = deserializer.deserialize_seq(Posts(limit)).map_err(bad)?;
    deserializer.end().map_err(bad)?;
    Ok(posts)
}
