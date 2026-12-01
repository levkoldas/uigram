use crate::{
    event::{RawFormat, RawUpdate},
    keyboard::received::*,
    model::UserId,
    receipt::Protocol,
};
use grammers_client::tl;

fn raw(value: &impl tl::Serializable, limit: usize) -> Result<RawUpdate, ()> {
    Ok(RawUpdate {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes: crate::telegram::io::encoded(value, limit).map_err(|_| ())?,
    })
}
fn style(value: &Option<tl::enums::KeyboardButtonStyle>) -> (Option<Style>, Option<String>) {
    match value {
        Some(tl::enums::KeyboardButtonStyle::Style(v)) => (
            Some(Style::Native {
                primary: v.bg_primary,
                danger: v.bg_danger,
                success: v.bg_success,
            }),
            v.icon.map(|id| id.to_string()),
        ),
        None => (None, None),
    }
}
pub(super) fn received(value: &tl::enums::ReplyMarkup) -> Result<Box<Received>, ()> {
    use tl::enums::ReplyMarkup as M;
    let raw = raw(value, MAX_BYTES)?;
    let markup = match value {
        M::ReplyInlineMarkup(v) => {
            bounds(
                v.rows.len(),
                v.rows.iter().map(|r| {
                    let tl::enums::KeyboardInlineButtonRow::Row(r) = r;
                    r.buttons.len()
                }),
            )?;
            Markup::Inline {
                force_reply: Some(v.force_reply),
                rows: v
                    .rows
                    .iter()
                    .map(|r| {
                        let tl::enums::KeyboardInlineButtonRow::Row(r) = r;
                        r.buttons
                            .iter()
                            .map(|b| {
                                let tl::enums::KeyboardInlineButton::Button(b) = b;
                                let (style, icon) = style(&b.style);
                                Ok(Button {
                                    text: b.text.clone(),
                                    style,
                                    icon,
                                    action: inline(&b.r#type)?,
                                })
                            })
                            .collect::<Result<_, ()>>()
                    })
                    .collect::<Result<_, ()>>()?,
            }
        }
        M::ReplyKeyboardMarkup(v) => {
            bounds(
                v.rows.len(),
                v.rows.iter().map(|r| {
                    let tl::enums::KeyboardButtonRow::Row(r) = r;
                    r.buttons.len()
                }),
            )?;
            Markup::Reply {
                resize: v.resize,
                single_use: v.single_use,
                selective: v.selective,
                persistent: v.persistent,
                force_reply: v.force_reply,
                placeholder: v.placeholder.clone(),
                rows: v
                    .rows
                    .iter()
                    .map(|r| {
                        let tl::enums::KeyboardButtonRow::Row(r) = r;
                        r.buttons
                            .iter()
                            .map(|b| {
                                let tl::enums::KeyboardButton::Button(b) = b;
                                let (style, icon) = style(&b.style);
                                Ok(Button {
                                    text: b.text.clone(),
                                    style,
                                    icon,
                                    action: reply(&b.r#type)?,
                                })
                            })
                            .collect::<Result<_, ()>>()
                    })
                    .collect::<Result<_, ()>>()?,
            }
        }
        M::ReplyKeyboardHide(v) => Markup::Remove {
            selective: v.selective,
        },
        M::ReplyKeyboardForceReply(v) => Markup::ForceReply {
            single_use: v.single_use,
            selective: v.selective,
            placeholder: v.placeholder.clone(),
        },
    };
    let result = Received {
        protocol: Protocol::Native,
        markup,
        raw,
    };
    result.validate().map_err(|_| ())?;
    Ok(Box::new(result))
}
fn bounds(rows: usize, mut sizes: impl Iterator<Item = usize>) -> Result<(), ()> {
    if rows > crate::keyboard::MAX_ROWS
        || sizes
            .try_fold(0usize, usize::checked_add)
            .is_none_or(|n| n > crate::keyboard::MAX_BUTTONS)
    {
        return Err(());
    }
    Ok(())
}
// Check projected payload size before copying; callers still check the
// aggregate observation and keep the enclosing TL as wire evidence.
fn bounded<T: AsRef<[u8]> + ToOwned + ?Sized>(value: &T) -> Result<T::Owned, ()> {
    if value.as_ref().len() > MAX_VALUE_BYTES {
        return Err(());
    }
    Ok(value.to_owned())
}

fn string(value: &str) -> Result<String, ()> {
    bounded(value)
}

pub(super) fn inline(value: &tl::enums::InlineButtonType) -> Result<Action, ()> {
    use tl::enums::InlineButtonType as B;
    Ok(match value {
        B::Url(v) => Action::Url(string(&v.url)?),
        B::UrlAuth(v) => Action::NativeLogin {
            url: string(&v.url)?,
            forward_text: v.fwd_text.as_deref().map(string).transpose()?,
            button_id: v.button_id,
        },
        B::WebView(v) => Action::WebApp(string(&v.url)?),
        B::Callback(v) => Action::Callback {
            data: bounded(v.data.as_slice())?.into(),
            requires_password: Some(v.requires_password),
        },
        B::Game => Action::Game,
        B::Buy => Action::Pay,
        B::UserProfile(v) => Action::UserProfile(UserId(v.user_id)),
        B::Copy(v) => Action::CopyText(string(&v.copy_text)?),
        B::Disabled => Action::Disabled,
        B::SwitchInline(v) => {
            if v.peer_types
                .as_ref()
                .is_some_and(|p| p.len() > MAX_INLINE_PEER_CHOICES)
            {
                return Err(());
            }
            Action::SwitchInline {
                query: string(&v.query)?,
                current_chat: v.same_peer,
                peers: v.peer_types.as_ref().map(|ps| {
                    ps.iter()
                        .map(|p| match p {
                            tl::enums::InlineQueryPeerType::SameBotPm => PeerChoice::SameBotPrivate,
                            tl::enums::InlineQueryPeerType::Pm => PeerChoice::User,
                            tl::enums::InlineQueryPeerType::BotPm => PeerChoice::Bot,
                            tl::enums::InlineQueryPeerType::Chat => PeerChoice::Group,
                            tl::enums::InlineQueryPeerType::Megagroup => PeerChoice::Supergroup,
                            tl::enums::InlineQueryPeerType::Broadcast => PeerChoice::Channel,
                        })
                        .collect()
                }),
            }
        }
        B::InputInlineButtonTypeUrlAuth(_) | B::InputInlineButtonTypeUserProfile(_) => {
            Action::Unknown(raw(value, MAX_VALUE_BYTES)?)
        }
    })
}
fn reply(value: &tl::enums::ButtonType) -> Result<Action, ()> {
    use super::administration::admin;
    use tl::enums::ButtonType as B;
    Ok(match value {
        B::Default => Action::Text,
        B::RequestPhone => Action::Contact,
        B::RequestGeoLocation => Action::Location,
        B::RequestPoll(v) => Action::Poll { quiz: v.quiz },
        B::SimpleWebView(v) => Action::WebApp(v.url.clone()),
        B::InputButtonTypeRequestPeer(_) => Action::Unknown(raw(value, MAX_VALUE_BYTES)?),
        B::RequestPeer(v) => Action::RequestPeer {
            button_id: v.button_id,
            max_quantity: v.max_quantity,
            kind: Box::new(match &v.peer_type {
                tl::enums::RequestPeerType::User(v) => RequestedPeer::User {
                    bot: v.bot,
                    premium: v.premium,
                },
                tl::enums::RequestPeerType::Chat(v) => RequestedPeer::Chat {
                    creator: v.creator,
                    bot_participant: v.bot_participant,
                    has_username: v.has_username,
                    forum: v.forum,
                    user_rights: v.user_admin_rights.as_ref().map(admin),
                    bot_rights: v.bot_admin_rights.as_ref().map(admin),
                },
                tl::enums::RequestPeerType::Broadcast(v) => RequestedPeer::Channel {
                    creator: v.creator,
                    has_username: v.has_username,
                    user_rights: v.user_admin_rights.as_ref().map(admin),
                    bot_rights: v.bot_admin_rights.as_ref().map(admin),
                },
                tl::enums::RequestPeerType::CreateBot(v) => RequestedPeer::CreateBot {
                    managed: v.bot_managed,
                    suggested_name: v.suggested_name.clone(),
                    suggested_username: v.suggested_username.clone(),
                },
            }),
        },
    })
}
