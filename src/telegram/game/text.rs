//! Custom game text through the published native schema, including business routing.
use crate::{
    game::{
        self,
        text::{Command, Confirmation, Outcome},
    },
    model::{BotId, RemoteMessage, Target},
    operation::Transport,
    receipt::Protocol,
    telegram::{GrammersTransport, business, io, mapping, receipts, topic},
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

pub enum Request {
    Chat(tl::functions::messages::EditMessage),
    Business {
        dc: i32,
        owner: i64,
        request: tl::functions::InvokeWithBusinessConnection<tl::functions::messages::EditMessage>,
    },
    Inline {
        dc: i32,
        request: tl::functions::messages::EditInlineBotMessage,
    },
}
/// Resolved mention users and login buttons come from the adapter's existing
/// resolvers. The destination and launch-button position are checked again here.
pub fn request(
    bot: BotId,
    command: &Command,
    peer: Option<tl::enums::InputPeer>,
    entities: Vec<tl::enums::MessageEntity>,
    keyboard: tl::enums::ReplyMarkup,
) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::Native)?;
    business::validate_scope(&command.scope)?;
    command
        .text
        .validate_dates_at(crate::text::unix_now())
        .map_err(|e| game::invalid(&e.to_string()))?;
    if entities.len() != command.text.entities.len() {
        return Err(game::invalid(
            "resolved game formatting has a different entity count",
        ));
    }
    let tl::enums::ReplyMarkup::ReplyInlineMarkup(markup) = &keyboard else {
        return Err(game::invalid("game text requires an inline keyboard"));
    };
    let Some(tl::enums::KeyboardInlineButtonRow::Row(row)) = markup.rows.first() else {
        return Err(game::invalid("game text requires a launch row"));
    };
    let Some(tl::enums::KeyboardInlineButton::Button(button)) = row.buttons.first() else {
        return Err(game::invalid("game text requires a launch button"));
    };
    if !matches!(button.r#type, tl::enums::InlineButtonType::Game) {
        return Err(game::invalid(
            "resolved game keyboard must start with a launch button",
        ));
    }
    Ok(match (&command.scope.target, &command.remote) {
        (Target::Chat { peer: expected, .. }, RemoteMessage::Chat(id)) => {
            let peer = peer
                .filter(|peer| mapping::matches_peer(peer, *expected))
                .ok_or_else(|| game::invalid("game text resolved a different peer"))?;
            Request::Chat(tl::functions::messages::EditMessage {
                no_webpage: true,
                invert_media: false,
                peer,
                id: id.0,
                message: Some(command.text.plain.clone()),
                media: None,
                reply_markup: Some(keyboard),
                entities: Some(entities),
                schedule_date: None,
                schedule_repeat_period: None,
                quick_reply_shortcut_id: None,
                rich_message: None,
            })
        }
        (Target::Inline { id }, RemoteMessage::Inline(_)) => {
            if peer.is_some() {
                return Err(game::invalid("inline game edit cannot specify a chat"));
            }
            let (id, dc) = super::inline_id(id)?;
            Request::Inline {
                dc,
                request: tl::functions::messages::EditInlineBotMessage {
                    no_webpage: true,
                    invert_media: false,
                    id,
                    message: Some(command.text.plain.clone()),
                    media: None,
                    reply_markup: Some(keyboard),
                    entities: Some(entities),
                    rich_message: None,
                },
            }
        }
        _ => return Err(game::invalid("invalid game text target")),
    })
}

pub fn chat_response(
    command: &Command,
    bytes: bytes::Bytes,
    business_owner: Option<i64>,
) -> Result<Outcome, TransportError> {
    command.validate(command.scope.bot, Protocol::Native)?;
    let business = business::id(&command.scope).is_some();
    if business_owner.is_some() != business || business_owner.is_some_and(|id| id <= 0) {
        return Err(game::uncertain());
    }
    if bytes.len() > game::MAX_RESPONSE_BYTES {
        return Err(game::uncertain());
    }
    let response = io::decode_canonical(&bytes).map_err(|_| game::uncertain())?;
    chat_evidence(command, &response, business_owner)?;
    Ok(updated(command, super::raw(bytes)))
}

pub(crate) fn validate_chat_receipt(command: &Command, raw: &[u8]) -> Result<(), TransportError> {
    let response = io::decode_canonical(raw).map_err(|_| game::uncertain())?;
    // The authorized owner is resolved live. The durable command binds the
    // business connection and bot, not the session's cached connection owner.
    chat_evidence(command, &response, None)
}

fn chat_evidence(
    command: &Command,
    response: &tl::enums::Updates,
    business_owner: Option<i64>,
) -> Result<(), TransportError> {
    let (
        Target::Chat {
            peer,
            business_connection,
            ..
        },
        RemoteMessage::Chat(id),
    ) = (&command.scope.target, &command.remote)
    else {
        return Err(game::invalid("chat confirmation for non-chat game text"));
    };
    let updates = crate::telegram::updates_ref(response);
    let business = business_connection.is_some();
    if business && updates.len() != 1 {
        return Err(game::uncertain());
    }
    let mut found = None;
    for update in updates {
        let Some((message, _)) = receipts::chat_update_message(&command.scope, update) else {
            continue;
        };
        if message.id != id.0 {
            continue;
        }
        if !business {
            if !message.out
                || message.via_business_bot_id.is_some()
                || message.guestchat_via_from.is_some()
                || crate::telegram::updates::peer(&message.peer_id) != *peer
            {
                continue;
            }
            if !topic::matches(&command.scope, message) {
                return Err(game::uncertain());
            }
        }
        if found.replace(message).is_some() {
            return Err(game::uncertain());
        }
    }
    let message = found.ok_or_else(game::uncertain)?;
    if let Some(owner) = business_owner
        && message.from_id.as_ref().is_some_and(
            |from| !matches!(from, tl::enums::Peer::User(user) if user.user_id == owner),
        )
    {
        return Err(game::uncertain());
    }
    let Some(tl::enums::MessageMedia::Game(media)) = &message.media else {
        return Err(game::uncertain());
    };
    let tl::enums::Game::Game(game) = &media.game;
    if game.id == 0
        || game.short_name != command.game.short_name
        || message.message != command.text.plain
    {
        return Err(game::uncertain());
    }
    Ok(())
}
pub fn inline_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.scope.bot, Protocol::Native)?;
    if !matches!(command.remote, RemoteMessage::Inline(_)) {
        return Err(game::uncertain());
    }
    let raw = super::raw(bytes);
    Outcome::validate_response(command, &raw)?;
    Ok(updated(command, raw))
}

fn updated(command: &Command, raw: RawResponse) -> Outcome {
    Outcome {
        command: command.clone(),
        confirmation: Confirmation::Updated { raw },
    }
}

impl GrammersTransport {
    /// Prepare the complete request, including business permissions and DC, without
    /// editing any message. Peer, mention and login-button lookups may read Telegram.
    pub async fn game_text_request(&self, command: &Command) -> Result<Request, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        command
            .text
            .validate_dates_at(crate::text::unix_now())
            .map_err(|e| game::invalid(&e.to_string()))?;
        let original = self
            .business_check(&command.scope, business::Need::Reply)
            .await?;
        let peer = match &command.scope.target {
            Target::Chat { .. } => Some(self.peer(&command.scope).await?),
            _ => None,
        };
        let entities = self.entities(&command.text).await?;
        let keyboard = self
            .logins
            .markup(&command.keyboard)
            .await?
            .ok_or_else(|| game::invalid("game text requires an inline keyboard"))?;
        let request = request(self.bot, command, peer, entities, keyboard)?;
        // Resolution can yield while permission, account or DC updates arrive.
        let connection = self
            .business_check(&command.scope, business::Need::Reply)
            .await?;
        if original.as_ref().map(|c| (&c.connection_id, c.user_id))
            != connection.as_ref().map(|c| (&c.connection_id, c.user_id))
        {
            return Err(game::invalid(
                "business account changed during game text preparation",
            ));
        }
        match (request, connection) {
            (Request::Chat(request), Some(connection)) => Ok(Request::Business {
                dc: connection.dc_id,
                owner: connection.user_id,
                request: tl::functions::InvokeWithBusinessConnection {
                    connection_id: connection.connection_id.clone(),
                    query: request,
                },
            }),
            (request, None) => Ok(request),
            _ => Err(game::invalid("business connection on a non-chat game edit")),
        }
    }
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
                    .map_err(|_| game::invalid("adapter closed"))
            },
            cancel,
        )
        .await?;
        let request = io::read(self.game_text_request(command), cancel)
            .await
            .map_err(|e| match e {
                TransportError::NotFound | TransportError::NotModified => {
                    game::invalid("game text preparation lookup failed")
                }
                other => other,
            })?;
        let response = match request {
            Request::Chat(request) => io::mutate(
                io::invoke_wire::<{ game::MAX_RESPONSE_BYTES }, _>(&self.client, &request, None),
                cancel,
            )
            .await
            .and_then(|bytes| chat_response(command, bytes.ok_or_else(game::uncertain)?, None)),
            Request::Business { dc, owner, request } => io::mutate(
                io::invoke_wire::<{ game::MAX_RESPONSE_BYTES }, _>(
                    &self.client,
                    &request,
                    Some(dc),
                ),
                cancel,
            )
            .await
            .and_then(|bytes| {
                chat_response(command, bytes.ok_or_else(game::uncertain)?, Some(owner))
            }),
            Request::Inline { dc, request } => io::mutate(
                io::invoke_wire::<4, _>(&self.client, &request, Some(dc)),
                cancel,
            )
            .await
            .and_then(|bytes| inline_response(command, bytes.ok_or_else(game::uncertain)?)),
        };
        match response {
            Err(TransportError::NotModified) => game::text::unchanged(command),
            other => other,
        }
    }
}
