//! Native account-profile reads, independent of business mutation permissions.
use super::{GrammersTransport, io, mapping, profile_photo};
use crate::{
    event::RawFormat,
    model::{BotId, MessageId, Peer, UserId},
    profile::account::{self, *},
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl::{self, Identifiable};
use tokio_util::sync::CancellationToken;

pub fn request(
    bot: BotId,
    query: &Query,
    owner: tl::enums::InputPeer,
) -> Result<tl::functions::users::GetFullUser, TransportError> {
    query.validate(bot, Protocol::Native)?;
    Ok(tl::functions::users::GetFullUser {
        id: mapping::input_user(owner, query.user)?,
    })
}
fn number<T: TryFrom<i32>>(value: i32) -> Result<T, TransportError> {
    value
        .try_into()
        .map_err(|_| invalid("account-profile integer outside range"))
}
fn identity(user: tl::types::User) -> Result<Identity, TransportError> {
    if user
        .usernames
        .as_ref()
        .is_some_and(|v| v.len() > MAX_USERNAMES)
    {
        return Err(invalid("too many account usernames"));
    }
    Ok(Identity {
        user: UserId(user.id),
        first_name: user.first_name,
        last_name: user.last_name,
        username: user.username,
        usernames: user.usernames.map(|v| {
            v.into_iter()
                .map(|v| {
                    let tl::enums::Username::Username(v) = v;
                    Username {
                        name: v.username,
                        editable: Some(v.editable),
                        active: v.active,
                        deletable: Some(v.deletable),
                        expired: Some(v.expired),
                    }
                })
                .collect()
        }),
        native: Some(NativeIdentity {
            deleted: user.deleted,
            minimal: user.min,
            bot: user.bot,
            verified: user.verified,
            restricted: user.restricted,
            scam: user.scam,
            fake: user.fake,
            premium: user.premium,
        }),
    })
}
fn business(bot: BotId, v: &tl::types::UserFull) -> Result<Business, TransportError> {
    let intro = v
        .business_intro
        .as_ref()
        .map(|v| {
            let tl::enums::BusinessIntro::Intro(v) = v;
            let sticker = v
                .sticker
                .as_ref()
                .map(|v| match v {
                    tl::enums::Document::Empty(v) => Ok(IntroSticker::Unavailable { id: v.id }),
                    _ => super::sticker::sticker(bot, v)
                        .map(|s| IntroSticker::Sticker(Box::new(s)))
                        .map_err(|_| invalid("invalid native business intro sticker")),
                })
                .transpose()?;
            Ok::<_, TransportError>(Intro {
                title: Some(v.title.clone()),
                description: Some(v.description.clone()),
                sticker,
            })
        })
        .transpose()?;
    let location = v.business_location.as_ref().map(|v| {
        let tl::enums::BusinessLocation::Location(v) = v;
        Location {
            address: v.address.clone(),
            coordinates: v.geo_point.as_ref().and_then(|p| match p {
                tl::enums::GeoPoint::Empty => None,
                tl::enums::GeoPoint::Point(p) => Some(Coordinates {
                    latitude: p.lat,
                    longitude: p.long,
                    accuracy_radius: p.accuracy_radius.map(f64::from),
                }),
            }),
        }
    });
    let opening_hours = v
        .business_work_hours
        .as_ref()
        .map(|v| {
            let tl::enums::BusinessWorkHours::Hours(v) = v;
            if v.weekly_open.len() > MAX_INTERVALS {
                return Err(invalid("too many business opening intervals"));
            }
            Ok(OpeningHours {
                time_zone: v.timezone_id.clone(),
                open_now: Some(v.open_now),
                intervals: v
                    .weekly_open
                    .iter()
                    .map(|v| {
                        let tl::enums::BusinessWeeklyOpen::Open(v) = v;
                        Ok(Interval {
                            opening_minute: number(v.start_minute)?,
                            closing_minute: number(v.end_minute)?,
                        })
                    })
                    .collect::<Result<_, TransportError>>()?,
            })
        })
        .transpose()?;
    Ok(Business {
        intro,
        location,
        opening_hours,
    })
}
fn rating(v: &tl::enums::StarsRating) -> Rating {
    let tl::enums::StarsRating::Rating(v) = v;
    Rating {
        level: v.level,
        rating: v.stars,
        current_level_rating: v.current_level_stars,
        next_level_rating: v.next_level_stars,
    }
}
fn response_limit() -> TransportError {
    invalid("account-profile response exceeds resource bound")
}

fn peer_error(error: io::FullPeerError) -> TransportError {
    match error {
        io::FullPeerError::Framing => invalid("malformed or noncanonical account-profile response"),
        io::FullPeerError::Count => invalid("account-profile response has oversized peer vectors"),
    }
}

/// Project a complete canonical `users.userFull` result and retain the wire bytes.
pub fn response(query: &Query, bytes: bytes::Bytes) -> Result<Snapshot, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(response_limit());
    }
    let (tl::enums::UserFull::Full(v), mut peers) =
        io::FullPeerRows::decode(&bytes, tl::types::users::UserFull::CONSTRUCTOR_ID)
            .map_err(peer_error)?;
    if v.id != query.user.0 {
        return Err(invalid("account-profile response has wrong identity"));
    }
    let mut personal_channel = match (v.personal_channel_id, v.personal_channel_message) {
        (None, None) => None,
        (Some(id), Some(message)) => Some(PersonalChannel {
            id,
            last_message: Some(MessageId(message)),
            title: None,
            username: None,
        }),
        _ => return Err(invalid("incomplete personal-channel observation")),
    };
    for chat in peers.chats().map_err(peer_error)? {
        let chat = chat.map_err(peer_error)?;
        if let Some(channel) = &mut personal_channel {
            let (id, title, username) = match chat {
                tl::enums::Chat::Channel(c) => (c.id, c.title, c.username),
                tl::enums::Chat::ChannelForbidden(c) => (c.id, c.title, None),
                _ => continue,
            };
            if id == channel.id {
                if channel.title.is_some() {
                    return Err(invalid("duplicate personal-channel identity"));
                }
                channel.title = Some(title);
                channel.username = username;
            }
        }
    }
    let mut matching = None;
    for user in peers.users().map_err(peer_error)? {
        let user = user.map_err(peer_error)?;
        let id = match &user {
            tl::enums::User::User(v) => v.id,
            tl::enums::User::Empty(v) if v.id == 0 => continue,
            tl::enums::User::Empty(v) => v.id,
        };
        if id <= 0 {
            return Err(invalid("invalid ancillary user identity"));
        }
        if id == query.user.0 {
            if matching.is_some() {
                return Err(invalid("duplicate account-profile identity"));
            }
            matching = Some(match user {
                tl::enums::User::User(user) => {
                    let appearance = super::profile_appearance::appearance(&user)?;
                    (Some(identity(user)?), appearance)
                }
                tl::enums::User::Empty(_) => (None, None),
            });
        }
    }
    peers.finish().map_err(peer_error)?;
    let (identity, appearance) = matching.unwrap_or_default();
    let birthday = v
        .birthday
        .as_ref()
        .map(|b| {
            let tl::enums::Birthday::Birthday(b) = b;
            Ok::<_, TransportError>(Birthday {
                day: number(b.day)?,
                month: number(b.month)?,
                year: b.year.map(number).transpose()?,
            })
        })
        .transpose()?;
    let pending_rating = match (&v.stars_my_pending_rating, v.stars_my_pending_rating_date) {
        (None, None) => None,
        (Some(r), Some(date)) => Some(PendingRating {
            rating: rating(r),
            date: u64::from(number::<u32>(date)?),
        }),
        _ => return Err(invalid("incomplete pending Stars rating")),
    };
    let photo = |p: &Option<tl::enums::Photo>| {
        p.as_ref()
            .map(|p| profile_photo::photo(query.bot, p).map(Box::new))
            .transpose()
    };
    let snapshot = Snapshot {
        wallet_card: v
            .wallet_card
            .as_ref()
            .map(|v| super::wallet::card(query.bot, v))
            .transpose()?,
        query: query.clone(),
        share_theme: v
            .share_theme
            .as_ref()
            .map(|v| super::profile_theme::theme(query.bot, v))
            .transpose()?,
        identity,
        appearance,
        first_audio: v
            .saved_music
            .as_ref()
            .map(|v| super::profile_audio::audio(query.bot, v))
            .transpose()?,
        business: business(query.bot, &v)?,
        about: v.about,
        birthday,
        photos: Photos::Native {
            personal: photo(&v.personal_photo)?,
            profile: photo(&v.profile_photo)?,
            fallback: photo(&v.fallback_photo)?,
        },
        personal_channel,
        stars: Stars {
            rating: v.stars_rating.as_ref().map(rating),
            pending_rating,
            paid_message_stars: v
                .send_paid_messages_stars
                .map(|v| u64::try_from(v).map_err(|_| invalid("negative paid-message price")))
                .transpose()?,
            displayed_gift_count: v.stargifts_count.map(number).transpose()?,
            accepted_gifts: v.disallowed_gifts.as_ref().map(|v| {
                let tl::enums::DisallowedGiftsSettings::Settings(v) = v;
                AcceptedGifts {
                    unlimited: !v.disallow_unlimited_stargifts,
                    limited: !v.disallow_limited_stargifts,
                    unique: !v.disallow_unique_stargifts,
                    premium_subscription: !v.disallow_premium_gifts,
                    from_channels: !v.disallow_stargifts_from_channels,
                }
            }),
            display_gifts_button: Some(v.display_gifts_button),
        },
        details: Details::Native(NativeDetails {
            blocked: v.blocked,
            phone_calls_available: v.phone_calls_available,
            phone_calls_private: v.phone_calls_private,
            video_calls_available: v.video_calls_available,
            voice_messages_forbidden: v.voice_messages_forbidden,
            can_pin_message: v.can_pin_message,
            has_scheduled: v.has_scheduled,
            translations_disabled: v.translations_disabled,
            stories_pinned_available: v.stories_pinned_available,
            blocked_my_stories_from: v.blocked_my_stories_from,
            wallpaper_overridden: v.wallpaper_overridden,
            contact_require_premium: v.contact_require_premium,
            read_dates_private: v.read_dates_private,
            sponsored_enabled: v.sponsored_enabled,
            can_view_revenue: v.can_view_revenue,
            bot_can_manage_emoji_status: v.bot_can_manage_emoji_status,
            noforwards_my_enabled: v.noforwards_my_enabled,
            noforwards_peer_enabled: v.noforwards_peer_enabled,
            unofficial_security_risk: v.unofficial_security_risk,
            common_chats_count: number(v.common_chats_count)?,
            pinned_message: v.pinned_msg_id.map(MessageId),
            auto_delete_seconds: v.ttl_period.map(number).transpose()?,
            bot_manager: v.bot_manager_id.map(UserId),
        }),
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    };
    snapshot.validate()?;
    Ok(snapshot)
}

#[async_trait::async_trait]
impl ReadTransport for GrammersTransport {
    async fn account_profile(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError> {
        query.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| invalid("adapter closed"))
            },
            cancel,
        )
        .await?;
        let owner = io::read(
            async { self.resolver.resolve(Peer::User(query.user.0)).await },
            cancel,
        )
        .await
        .map_err(account::read_error)?;
        let request = request(self.bot, query, owner)?;
        let bytes = io::read(
            io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &request, None),
            cancel,
        )
        .await
        .map_err(account::read_error)?
        .ok_or_else(response_limit)?;
        response(query, bytes)
    }
}
