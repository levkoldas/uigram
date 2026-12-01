//! Published native business controls, bound to the current owner and designated DC.
use super::{GrammersTransport, business, io, mapping};
use crate::{
    business::{
        Account,
        control::{
            self, Action, Activity, ActivityKind, ActivityTransport, Command, GiftSettings,
            Outcome, Right,
        },
    },
    event::RawFormat,
    model::{BotId, Peer},
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

type Wrapped<R> = tl::functions::InvokeWithBusinessConnection<R>;
pub enum Request {
    Profile(Wrapped<tl::functions::account::UpdateProfile>),
    Username(Wrapped<tl::functions::account::UpdateUsername>),
    GiftSettings(Wrapped<tl::functions::account::SetGlobalPrivacySettings>),
    Read(Wrapped<tl::functions::messages::ReadHistory>),
    Pinned(Wrapped<tl::functions::messages::UpdatePinnedMessage>),
}
pub fn authorize(
    account: &Account,
    right: Right,
    connection: &tl::types::BotBusinessConnection,
) -> Result<(), TransportError> {
    control::validate_account(account, Protocol::Native)?;
    business::validate(connection)?;
    if connection.connection_id != account.connection.as_str()
        || connection.user_id != account.owner.0
    {
        return Err(control::invalid(
            "business connection belongs to another account",
        ));
    }
    let allowed = right == Right::Server
        || connection.rights.as_ref().is_some_and(|r| {
            let tl::enums::BusinessBotRights::Rights(r) = r;
            match right {
                Right::Name => r.edit_name,
                Right::Bio => r.edit_bio,
                Right::Username => r.edit_username,
                Right::GiftSettings => r.change_gift_settings,
                Right::ProfilePhoto => r.edit_profile_photo,
                Right::Read => r.read_messages,
                Right::Server => true,
            }
        });
    if connection.disabled || !allowed {
        return Err(TransportError::Forbidden(
            "business control access denied".into(),
        ));
    }
    Ok(())
}
fn wrap<R>(account: &Account, query: R) -> Wrapped<R> {
    Wrapped {
        connection_id: account.connection.as_str().into(),
        query,
    }
}
pub fn gift_settings(settings: &GiftSettings) -> tl::enums::GlobalPrivacySettings {
    tl::types::GlobalPrivacySettings {
        archive_and_mute_new_noncontact_peers: false,
        keep_archived_unmuted: false,
        keep_archived_folders: false,
        hide_read_marks: false,
        new_noncontact_peers_require_premium: false,
        display_gifts_button: settings.show_button,
        noncontact_peers_paid_stars: None,
        disallowed_gifts: Some(
            tl::types::DisallowedGiftsSettings {
                disallow_unlimited_stargifts: !settings.unlimited,
                disallow_limited_stargifts: !settings.limited,
                disallow_unique_stargifts: !settings.unique,
                disallow_premium_gifts: !settings.premium_subscription,
                disallow_stargifts_from_channels: !settings.from_channels,
            }
            .into(),
        ),
    }
    .into()
}
pub fn command_request(
    bot: BotId,
    command: &Command,
    connection: &tl::types::BotBusinessConnection,
    peer: Option<tl::enums::InputPeer>,
) -> Result<(i32, Request), TransportError> {
    command.validate(bot, Protocol::Native)?;
    authorize(&command.account, command.action.right(), connection)?;
    if let Some(recipient) = command.action.recipient() {
        if !peer
            .as_ref()
            .is_some_and(|p| mapping::matches_peer(p, Peer::User(recipient.0)))
        {
            return Err(control::invalid(
                "business control resolved another recipient",
            ));
        }
    } else if peer.is_some() {
        return Err(control::invalid(
            "profile control has an unrelated recipient",
        ));
    }
    let account = &command.account;
    let request = match &command.action {
        Action::Name { first, last } => Request::Profile(wrap(
            account,
            tl::functions::account::UpdateProfile {
                first_name: Some(first.clone()),
                last_name: Some(last.clone()),
                about: None,
            },
        )),
        Action::Bio { text } => Request::Profile(wrap(
            account,
            tl::functions::account::UpdateProfile {
                first_name: None,
                last_name: None,
                about: Some(text.clone()),
            },
        )),
        Action::Username { username } => Request::Username(wrap(
            account,
            tl::functions::account::UpdateUsername {
                username: username.clone(),
            },
        )),
        Action::GiftSettings(settings) => Request::GiftSettings(wrap(
            account,
            tl::functions::account::SetGlobalPrivacySettings {
                settings: gift_settings(settings),
            },
        )),
        Action::Read { through, .. } => Request::Read(wrap(
            account,
            tl::functions::messages::ReadHistory {
                peer: peer.expect("validated"),
                max_id: through.0,
            },
        )),
        Action::SetPinned {
            message, pinned, ..
        } => Request::Pinned(wrap(
            account,
            tl::functions::messages::UpdatePinnedMessage {
                silent: true,
                unpin: !*pinned,
                pm_oneside: false,
                peer: peer.expect("validated"),
                id: message.0,
            },
        )),
    };
    Ok((connection.dc_id, request))
}
fn matches_gifts(expected: &GiftSettings, actual: &tl::enums::GlobalPrivacySettings) -> bool {
    let tl::enums::GlobalPrivacySettings::Settings(actual) = actual;
    if actual.display_gifts_button != expected.show_button {
        return false;
    }
    let Some(tl::enums::DisallowedGiftsSettings::Settings(g)) = &actual.disallowed_gifts else {
        return expected.unlimited
            && expected.limited
            && expected.unique
            && expected.premium_subscription
            && expected.from_channels;
    };
    g.disallow_unlimited_stargifts != expected.unlimited
        && g.disallow_limited_stargifts != expected.limited
        && g.disallow_unique_stargifts != expected.unique
        && g.disallow_premium_gifts != expected.premium_subscription
        && g.disallow_stargifts_from_channels != expected.from_channels
}
fn matches_profile(command: &Command, value: &tl::enums::User) -> bool {
    let tl::enums::User::User(user) = value else {
        return false;
    };
    if user.id != command.account.owner.0 || user.deleted || user.min {
        return false;
    }
    match &command.action {
        Action::Name { first, last } => {
            user.first_name.as_ref() == Some(first)
                && user.last_name.as_deref().unwrap_or_default() == last.as_str()
        }
        Action::Bio { .. } => true, // The bio is not in the returned User.
        Action::Username { username } => {
            let Some(usernames) = &user.usernames else {
                return user
                    .username
                    .as_deref()
                    .unwrap_or_default()
                    .eq_ignore_ascii_case(username);
            };
            // The primary username may be a collectible alias, not the editable one.
            let mut editable = usernames.iter().filter_map(|entry| {
                let tl::enums::Username::Username(entry) = entry;
                entry.editable.then_some(entry)
            });
            match editable.next() {
                None => {
                    username.is_empty()
                        && user.username.as_deref().is_none_or(|primary| {
                            usernames.iter().any(|entry| {
                                let tl::enums::Username::Username(entry) = entry;
                                entry.active
                                    && !entry.expired
                                    && entry.username.eq_ignore_ascii_case(primary)
                            })
                        })
                }
                Some(entry) => {
                    !username.is_empty()
                        && entry.active
                        && !entry.expired
                        && !entry.deletable
                        && entry.username.eq_ignore_ascii_case(username)
                        && editable.next().is_none()
                }
            }
        }
        _ => false,
    }
}

fn matches_read(value: &tl::enums::messages::AffectedMessages) -> bool {
    let tl::enums::messages::AffectedMessages::Messages(value) = value;
    value.pts >= 0 && value.pts_count >= 0
}

fn matches_pin(command: &Command, value: &tl::enums::Updates) -> bool {
    let Action::SetPinned {
        recipient,
        message,
        pinned,
    } = command.action
    else {
        return false;
    };
    use tl::enums::{Message, MessageAction, MessageReplyHeader, Update};
    let recipient = Peer::User(recipient.0);
    let owner = Peer::User(command.account.owner.0);
    let mut matched = false;
    for update in super::updates_ref(value) {
        let (actual_peer, target, agrees) = match update {
            Update::PinnedMessages(v) => (
                super::updates::peer(&v.peer),
                v.messages.contains(&message.0),
                v.pinned == pinned
                    && v.pts >= 0
                    && v.pts_count >= 0
                    && v.messages.iter().all(|id| *id > 0),
            ),
            _ => {
                let (message_echo, connection, edited) = match update {
                    Update::NewMessage(v) => (&v.message, None, false),
                    Update::EditMessage(v) => (&v.message, None, true),
                    Update::BotNewBusinessMessage(v) => {
                        (&v.message, Some(v.connection_id.as_str()), false)
                    }
                    Update::BotEditBusinessMessage(v) => {
                        (&v.message, Some(v.connection_id.as_str()), true)
                    }
                    _ => continue,
                };
                let bound = connection.is_none_or(|id| id == command.account.connection.as_str());
                match message_echo {
                    Message::Message(v) if edited => (
                        super::updates::peer(&v.peer_id),
                        v.id == message.0,
                        bound
                            && v.pinned == pinned
                            && v.from_id.as_ref().is_none_or(|sender| {
                                super::updates::peer(sender)
                                    == if v.out { owner } else { recipient }
                            }),
                    ),
                    Message::Service(v) if matches!(v.action, MessageAction::PinMessage) => {
                        let Some(MessageReplyHeader::Header(reply)) = &v.reply_to else {
                            continue;
                        };
                        let Some(id) = reply.reply_to_msg_id else {
                            continue;
                        };
                        (
                            super::updates::peer(&v.peer_id),
                            id == message.0,
                            bound
                                && pinned
                                && !reply.forum_topic
                                && reply
                                    .reply_to_peer_id
                                    .as_ref()
                                    .is_none_or(|peer| super::updates::peer(peer) == recipient)
                                && v.from_id
                                    .as_ref()
                                    .is_none_or(|sender| super::updates::peer(sender) == owner),
                        )
                    }
                    _ => continue,
                }
            }
        };
        if actual_peer == recipient && target {
            if !agrees {
                return false;
            }
            matched = true;
        }
    }
    matched
}

fn decode_acknowledgement<T: tl::Deserializable + tl::Serializable>(
    bytes: &[u8],
) -> Result<T, TransportError> {
    io::decode_canonical(bytes).map_err(|_| control::uncertain())
}

pub(crate) fn validate_acknowledgement(
    command: &Command,
    bytes: &[u8],
) -> Result<(), TransportError> {
    if bytes.len() > control::MAX_RESPONSE_BYTES {
        return Err(control::uncertain());
    }
    let valid = match &command.action {
        Action::Name { .. } | Action::Bio { .. } | Action::Username { .. } => {
            matches_profile(command, &decode_acknowledgement(bytes)?)
        }
        Action::GiftSettings(settings) => matches_gifts(settings, &decode_acknowledgement(bytes)?),
        Action::Read { .. } => matches_read(&decode_acknowledgement(bytes)?),
        Action::SetPinned { .. } => matches_pin(command, &decode_acknowledgement(bytes)?),
    };
    if !valid {
        return Err(control::uncertain());
    }
    Ok(())
}

/// Validate the complete native acknowledgement and retain its original wire bytes.
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    validate_acknowledgement(command, &bytes)?;
    Ok(Outcome {
        command: command.clone(),
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    })
}
pub fn activity_request(
    bot: BotId,
    request: &Activity,
    connection: &tl::types::BotBusinessConnection,
    peer: tl::enums::InputPeer,
) -> Result<(i32, Wrapped<tl::functions::messages::SetTyping>), TransportError> {
    request.validate(bot, Protocol::Native)?;
    authorize(&request.account, Right::Server, connection)?;
    if !mapping::matches_peer(&peer, Peer::User(request.recipient.0)) {
        return Err(control::invalid(
            "business activity resolved another recipient",
        ));
    }
    let progress = i32::from(request.progress.unwrap_or(0));
    use tl::enums::SendMessageAction as A;
    let action = match request.kind {
        ActivityKind::Typing => A::SendMessageTypingAction,
        ActivityKind::UploadPhoto => tl::types::SendMessageUploadPhotoAction { progress }.into(),
        ActivityKind::RecordVideo => A::SendMessageRecordVideoAction,
        ActivityKind::UploadVideo => tl::types::SendMessageUploadVideoAction { progress }.into(),
        ActivityKind::RecordVoice => A::SendMessageRecordAudioAction,
        ActivityKind::UploadVoice => tl::types::SendMessageUploadAudioAction { progress }.into(),
        ActivityKind::UploadDocument => {
            tl::types::SendMessageUploadDocumentAction { progress }.into()
        }
        ActivityKind::ChooseSticker => A::SendMessageChooseStickerAction,
        ActivityKind::FindLocation => A::SendMessageGeoLocationAction,
        ActivityKind::RecordVideoNote => A::SendMessageRecordRoundAction,
        ActivityKind::UploadVideoNote => {
            tl::types::SendMessageUploadRoundAction { progress }.into()
        }
        ActivityKind::Cancel => A::SendMessageCancelAction,
        ActivityKind::ChooseContact => A::SendMessageChooseContactAction,
    };
    Ok((
        connection.dc_id,
        wrap(
            &request.account,
            tl::functions::messages::SetTyping {
                peer,
                top_msg_id: None,
                action,
            },
        ),
    ))
}
async fn connection(
    transport: &GrammersTransport,
    account: &Account,
    right: Right,
    cancel: &CancellationToken,
) -> Result<business::Snapshot, TransportError> {
    let value = io::read(transport.business.get(account.connection.as_str()), cancel)
        .await
        .map_err(control::read_error)?;
    authorize(account, right, &value)?;
    Ok(value)
}
#[async_trait::async_trait]
impl Transport<Command> for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| control::invalid("business control admission closed"))
            },
            cancel,
        )
        .await?;
        let current = connection(self, &command.account, command.action.right(), cancel).await?;
        let (current, peer) = if let Some(recipient) = command.action.recipient() {
            let peer = io::resolve(self.resolver.as_ref(), Peer::User(recipient.0), cancel).await?;
            // Resolving the recipient yields; a revocation may have arrived meanwhile.
            let current =
                connection(self, &command.account, command.action.right(), cancel).await?;
            (current, Some(peer))
        } else {
            (current, None)
        };
        let (dc, request) = command_request(self.bot, command, &current, peer)?;
        macro_rules! invoke {
            ($query:expr) => {
                io::invoke_wire_with_error::<{ control::MAX_RESPONSE_BYTES }, _>(
                    &self.client,
                    &$query,
                    Some(dc),
                    |error| self.business.dispatch_error(&current, error),
                )
                .await
            };
        }
        let bytes = io::mutate(
            async {
                match request {
                    Request::Profile(q) => invoke!(q),
                    Request::Username(q) => invoke!(q),
                    Request::GiftSettings(q) => invoke!(q),
                    Request::Read(q) => invoke!(q),
                    Request::Pinned(q) => invoke!(q),
                }
            },
            cancel,
        )
        .await?
        .ok_or_else(control::uncertain)?;
        command_response(command, bytes)
    }
}
#[async_trait::async_trait]
impl ActivityTransport for GrammersTransport {
    async fn activity(
        &self,
        request: &Activity,
        cancel: &CancellationToken,
    ) -> Result<RawResponse, TransportError> {
        request.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| control::invalid("business activity admission closed"))
            },
            cancel,
        )
        .await?;
        connection(self, &request.account, Right::Server, cancel).await?;
        let peer = io::resolve(
            self.resolver.as_ref(),
            Peer::User(request.recipient.0),
            cancel,
        )
        .await?;
        let current = connection(self, &request.account, Right::Server, cancel).await?;
        let (dc, query) = activity_request(self.bot, request, &current, peer)?;
        let acknowledged = io::mutate(
            io::invoke_exact(&self.client, &query, Some(dc), |error| {
                self.business.dispatch_error(&current, error)
            }),
            cancel,
        )
        .await?;
        if !acknowledged {
            return Err(control::uncertain());
        }
        Ok(RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes: io::encoded(&acknowledged, control::MAX_RESPONSE_BYTES)
                .map_err(|_| control::uncertain())?,
        })
    }
}
