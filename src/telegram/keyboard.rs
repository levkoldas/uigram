use crate::{keyboard::*, model::MAX_BOT_ALIAS_BYTES, transport::TransportError};
use grammers_client::tl;
use std::collections::BTreeMap;

mod login;
pub(super) use login::Logins;

/// ASCII-case-insensitive key for an already validated bot alias.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct LoginName([u8; MAX_BOT_ALIAS_BYTES]);

impl LoginName {
    fn new(username: &str) -> Self {
        // Spaces cannot occur in an alias and preserve its lexical order.
        let mut bytes = [b' '; MAX_BOT_ALIAS_BYTES];
        let name = &mut bytes[..username.len()];
        name.copy_from_slice(username.as_bytes());
        name.make_ascii_lowercase();
        Self(bytes)
    }

    fn as_str(&self) -> &str {
        str::from_utf8(self.0.trim_ascii_end()).expect("validated bot alias is ASCII")
    }
}

pub(super) fn validate(keyboard: &Keyboard) -> Result<(), TransportError> {
    keyboard
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    if matches!(keyboard, Keyboard::Inline { rows, force_reply: true } if rows.is_empty()) {
        return Err(TransportError::Invalid(
            "inline force reply requires at least one button".into(),
        ));
    }
    if let Keyboard::Reply(reply) = keyboard
        && reply.rows.iter().flatten().any(|b| {
            matches!(&b.action,
            ReplyAction::Chat(chat) if chat.chat_is_channel && chat.bot_is_member)
        })
    {
        return Err(TransportError::Unsupported(
            "native channel selection cannot require bot membership at this schema layer".into(),
        ));
    }
    Ok(())
}

pub(super) fn markup(
    keyboard: &Keyboard,
) -> Result<Option<tl::enums::ReplyMarkup>, TransportError> {
    validate(keyboard)?;
    markup_with_logins(keyboard, &BTreeMap::new())
}

fn markup_with_logins(
    keyboard: &Keyboard,
    logins: &BTreeMap<LoginName, tl::types::InputUser>,
) -> Result<Option<tl::enums::ReplyMarkup>, TransportError> {
    if keyboard.is_empty() {
        return Ok(None);
    }
    Ok(Some(match keyboard {
        Keyboard::Inline { rows, force_reply } => tl::types::ReplyInlineMarkup {
            force_reply: *force_reply,
            rows: rows
                .iter()
                .map(|row| {
                    Ok(tl::types::KeyboardInlineButtonRow {
                        buttons: row
                            .iter()
                            .map(|button| {
                                Ok(tl::types::KeyboardInlineButton {
                                    style: style(button.style, button.icon),
                                    text: button.label.clone(),
                                    r#type: inline_action(&button.action, logins)?,
                                }
                                .into())
                            })
                            .collect::<Result<_, TransportError>>()?,
                    }
                    .into())
                })
                .collect::<Result<_, TransportError>>()?,
        }
        .into(),
        Keyboard::Reply(reply) => tl::types::ReplyKeyboardMarkup {
            resize: reply.resize,
            single_use: reply.one_time,
            selective: reply.selective,
            persistent: reply.persistent,
            force_reply: reply.force_reply,
            placeholder: reply.placeholder.clone(),
            rows: reply
                .rows
                .iter()
                .map(|row| {
                    Ok(tl::types::KeyboardButtonRow {
                        buttons: row
                            .iter()
                            .map(|button| {
                                Ok(tl::types::KeyboardButton {
                                    style: style(button.style, button.icon),
                                    text: button.label.clone(),
                                    r#type: reply_action(&button.action)?,
                                }
                                .into())
                            })
                            .collect::<Result<_, TransportError>>()?,
                    }
                    .into())
                })
                .collect::<Result<_, TransportError>>()?,
        }
        .into(),
        Keyboard::Remove { selective } => tl::types::ReplyKeyboardHide {
            selective: *selective,
        }
        .into(),
        Keyboard::ForceReply {
            selective,
            placeholder,
        } => tl::types::ReplyKeyboardForceReply {
            single_use: true,
            selective: *selective,
            placeholder: placeholder.clone(),
        }
        .into(),
    }))
}

fn style(style: Option<ButtonStyle>, icon: Option<i64>) -> Option<tl::enums::KeyboardButtonStyle> {
    (style.is_some() || icon.is_some()).then(|| {
        let flags = style_flags(style);
        tl::types::KeyboardButtonStyle {
            bg_primary: flags.bg_primary,
            bg_success: flags.bg_success,
            bg_danger: flags.bg_danger,
            icon,
        }
        .into()
    })
}

pub(super) fn style_flags(style: Option<ButtonStyle>) -> tl::types::RichButtonStyle {
    tl::types::RichButtonStyle {
        bg_primary: style == Some(ButtonStyle::Primary),
        bg_success: style == Some(ButtonStyle::Success),
        bg_danger: style == Some(ButtonStyle::Danger),
        link: style == Some(ButtonStyle::Link),
    }
}

fn inline_action(
    action: &ButtonAction,
    logins: &BTreeMap<LoginName, tl::types::InputUser>,
) -> Result<tl::enums::InlineButtonType, TransportError> {
    Ok(match action {
        ButtonAction::Callback(data) => tl::types::InlineButtonTypeCallback {
            requires_password: false,
            data: data.to_vec(),
        }
        .into(),
        ButtonAction::Url(url) => tl::types::InlineButtonTypeUrl { url: url.clone() }.into(),
        ButtonAction::WebApp(url) => tl::types::InlineButtonTypeWebView { url: url.clone() }.into(),
        ButtonAction::SwitchInline {
            query,
            current_chat,
        } => tl::types::InlineButtonTypeSwitchInline {
            same_peer: *current_chat,
            query: query.clone(),
            peer_types: None,
        }
        .into(),
        ButtonAction::ChooseInline {
            query,
            users,
            bots,
            groups,
            channels,
        } => {
            use tl::enums::InlineQueryPeerType as Peer;
            let mut peers = Vec::new();
            if *users {
                peers.push(Peer::Pm);
            }
            if *bots {
                peers.push(Peer::BotPm);
            }
            if *groups {
                peers.extend([Peer::Chat, Peer::Megagroup]);
            }
            if *channels {
                peers.push(Peer::Broadcast);
            }
            tl::types::InlineButtonTypeSwitchInline {
                same_peer: false,
                query: query.clone(),
                peer_types: Some(peers),
            }
            .into()
        }
        ButtonAction::Login(login) => {
            let bot = login
                .bot_username
                .as_deref()
                .map(|username| {
                    logins
                        .get(&LoginName::new(username))
                        .cloned()
                        .map(Into::into)
                        .ok_or_else(|| {
                            TransportError::Unsupported(
                                "explicit login bot must be resolved before constructing native markup; use GrammersTransport".into(),
                            )
                        })
                })
                .transpose()?;
            tl::types::InputInlineButtonTypeUrlAuth {
                request_write_access: login.request_write_access,
                fwd_text: login.forward_text.clone(),
                url: login.url.clone(),
                bot,
            }
            .into()
        }
        ButtonAction::CopyText(text) => tl::types::InlineButtonTypeCopy {
            copy_text: text.clone(),
        }
        .into(),
        ButtonAction::Pay => tl::enums::InlineButtonType::Buy,
        ButtonAction::Game => tl::enums::InlineButtonType::Game,
        ButtonAction::Disabled => tl::enums::InlineButtonType::Disabled,
    })
}

fn reply_action(action: &ReplyAction) -> Result<tl::enums::ButtonType, TransportError> {
    Ok(match action {
        ReplyAction::Text => tl::enums::ButtonType::Default,
        ReplyAction::Contact => tl::enums::ButtonType::RequestPhone,
        ReplyAction::Location => tl::enums::ButtonType::RequestGeoLocation,
        ReplyAction::Poll(kind) => tl::types::ButtonTypeRequestPoll {
            quiz: kind.map(|kind| kind == PollType::Quiz),
        }
        .into(),
        ReplyAction::WebApp(url) => tl::types::ButtonTypeSimpleWebView { url: url.clone() }.into(),
        ReplyAction::Users(users) => tl::types::InputButtonTypeRequestPeer {
            name_requested: users.request_name,
            username_requested: users.request_username,
            photo_requested: users.request_photo,
            button_id: users.request_id,
            peer_type: tl::types::RequestPeerTypeUser {
                bot: users.user_is_bot,
                premium: users.user_is_premium,
            }
            .into(),
            max_quantity: i32::from(users.max_quantity),
        }
        .into(),
        ReplyAction::Chat(chat) => {
            let peer_type = if chat.chat_is_channel {
                if chat.bot_is_member {
                    return Err(TransportError::Unsupported("native channel selection cannot require bot membership at this schema layer".into()));
                }
                tl::types::RequestPeerTypeBroadcast {
                    creator: chat.chat_is_created,
                    has_username: chat.chat_has_username,
                    user_admin_rights: chat.user_administrator_rights.as_ref().map(rights),
                    bot_admin_rights: chat.bot_administrator_rights.as_ref().map(rights),
                }
                .into()
            } else {
                tl::types::RequestPeerTypeChat {
                    creator: chat.chat_is_created,
                    bot_participant: chat.bot_is_member,
                    has_username: chat.chat_has_username,
                    forum: chat.chat_is_forum,
                    user_admin_rights: chat.user_administrator_rights.as_ref().map(rights),
                    bot_admin_rights: chat.bot_administrator_rights.as_ref().map(rights),
                }
                .into()
            };
            tl::types::InputButtonTypeRequestPeer {
                name_requested: chat.request_title,
                username_requested: chat.request_username,
                photo_requested: chat.request_photo,
                button_id: chat.request_id,
                peer_type,
                max_quantity: 1,
            }
            .into()
        }
        ReplyAction::ManagedBot(bot) => tl::types::InputButtonTypeRequestPeer {
            name_requested: false,
            username_requested: false,
            photo_requested: false,
            button_id: bot.request_id,
            peer_type: tl::types::RequestPeerTypeCreateBot {
                bot_managed: true,
                suggested_name: bot.suggested_name.clone(),
                suggested_username: bot.suggested_username.clone(),
            }
            .into(),
            max_quantity: 1,
        }
        .into(),
    })
}

fn rights(r: &AdministratorRights) -> tl::enums::ChatAdminRights {
    tl::types::ChatAdminRights {
        change_info: r.can_change_info,
        post_messages: r.can_post_messages,
        edit_messages: r.can_edit_messages,
        delete_messages: r.can_delete_messages,
        ban_users: r.can_restrict_members,
        invite_users: r.can_invite_users,
        pin_messages: r.can_pin_messages,
        add_admins: r.can_promote_members,
        anonymous: r.is_anonymous,
        manage_call: r.can_manage_video_chats,
        other: r.can_manage_chat,
        manage_topics: r.can_manage_topics,
        post_stories: r.can_post_stories,
        edit_stories: r.can_edit_stories,
        delete_stories: r.can_delete_stories,
        manage_direct_messages: r.can_manage_direct_messages,
        manage_ranks: r.can_manage_tags,
        manage_linked_peers: false,
        manage_welcome_messages: r.can_send_welcome_messages,
    }
    .into()
}
