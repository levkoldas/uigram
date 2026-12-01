//! Native callback replies use InputUserEmpty and omit the destination peer.
use super::{
    GrammersTransport,
    ephemeral::{self, SendPayload},
    io, mapping, receipts, rich,
};
use crate::{
    callback_reply::{self, Command, Delivery, MAX_RESPONSE_BYTES, Outcome, Query},
    event::RawFormat,
    model::*,
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

fn validate(
    bot: BotId,
    command: &Command,
    lower_rich: bool,
) -> Result<Option<rich::Validated<'_>>, TransportError> {
    command.validate(bot, Protocol::Native)?;
    command.validate_dispatch_dates()?;
    super::keyboard::validate(&command.message.keyboard)?;
    match &command.message.content {
        Content::Rich(content) if lower_rich => {
            rich::inspect(&command.query.scope, content, rich::Context::CallbackReply).map(Some)
        }
        Content::Rich(content) => {
            rich::validate_in_context(
                &command.query.scope,
                content,
                rich::Context::CallbackReply,
                None,
            )?;
            Ok(None)
        }
        Content::Media { media, .. } => {
            super::media::validate(bot, media)?;
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// Map a prepared rich callback reply without treating its original inline
/// source as an inline edit. New uploads are allowed; resolved identities bind
/// each attachment and mention to the actual content.
pub fn rich_input(
    command: &Command,
    references: &std::collections::BTreeMap<String, MediaReference>,
    users: &std::collections::BTreeMap<UserId, tl::enums::InputUser>,
) -> Result<tl::enums::InputRichMessage, TransportError> {
    validate(command.query.scope.bot, command, true)?
        .ok_or_else(|| callback_reply::invalid("expected rich callback reply"))?
        .input(references, users)
}
pub fn command_request(
    bot: BotId,
    command: &Command,
    payload: SendPayload,
) -> Result<tl::functions::ephemeral::SendMessage, TransportError> {
    validate(bot, command, false)?;
    let preview = ephemeral::preview(&command.message.content)?;
    build_request(command, payload, preview)
}

fn build_request(
    command: &Command,
    payload: SendPayload,
    preview: Option<tl::enums::InputMedia>,
) -> Result<tl::functions::ephemeral::SendMessage, TransportError> {
    let is_rich = matches!(command.message.content, Content::Rich(_));
    let is_text = matches!(command.message.content, Content::Text { .. });
    if payload.rich.is_some() != is_rich
        || payload.media.is_some() != (!is_text && !is_rich)
        || (is_rich && !payload.entities.is_empty())
    {
        return Err(callback_reply::invalid(
            "callback reply payload does not match content",
        ));
    }
    let (text, _, invert_media) = mapping::text_and_flags(&command.message.content);
    Ok(tl::functions::ephemeral::SendMessage {
        invert_media,
        welcome: false,
        anchor: command.replace_callback_message,
        noforwards: command.message.options.protect_content,
        peer: None,
        receiver_id: tl::enums::InputUser::Empty,
        query_id: command.query.id.as_mtproto(),
        message: text.map(|text| text.plain.clone()).unwrap_or_default(),
        entities: (!is_rich).then_some(payload.entities),
        media: if is_text { preview } else { payload.media },
        reply_markup: mapping::keyboard(&command.message.keyboard)?,
        rich_message: payload.rich,
        random_id: command.id.random_id(),
        reply_to: None,
    })
}
fn response<'a>(
    query: &Query,
    result: &'a tl::enums::Updates,
) -> Result<(Delivery, &'a tl::types::EphemeralMessage), TransportError> {
    let mut messages = super::updates_ref(result).iter().filter_map(|update| {
        let tl::enums::Update::NewEphemeralMessage(update) = update else {
            return None;
        };
        let tl::enums::EphemeralMessage::Message(message) = &update.message;
        Some(message)
    });
    let message = messages.next().ok_or_else(callback_reply::uncertain)?;
    if messages.next().is_some()
        || !message.out
        || message.welcome_template
        || message.receiver_id != query.actor.0
        || !matches!(&message.from_id, tl::enums::Peer::User(u) if u.user_id == query.scope.bot.0)
    {
        return Err(callback_reply::uncertain());
    }
    let peer = super::updates::peer(
        message
            .peer_id
            .as_ref()
            .ok_or_else(callback_reply::uncertain)?,
    );
    let delivery = Delivery::new(
        peer,
        message.top_msg_id.map(MessageId),
        MessageId(message.id),
        UserId(message.receiver_id),
    )?;
    Ok((delivery, message))
}

pub(crate) fn response_delivery(query: &Query, bytes: &[u8]) -> Result<Delivery, TransportError> {
    let result = io::decode_canonical(bytes).map_err(|_| callback_reply::uncertain())?;
    response(query, &result).map(|(delivery, _)| delivery)
}

/// Validate a bounded canonical `ephemeral.sendMessage` reply and retain it.
pub fn command_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.query.scope.bot, Protocol::Native)?;
    decode_response(command, bytes)
}

fn decode_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(callback_reply::uncertain());
    }
    let result = io::decode_canonical(&bytes).map_err(|_| callback_reply::uncertain())?;
    let (
        Delivery {
            destination,
            remote,
        },
        message,
    ) = response(&command.query, &result)?;
    let raw = RawResponse {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes,
    };
    let media = message.media.as_ref().map_or_else(Vec::new, |raw| {
        // An ephemeral remote cannot supply an ordinary source-message origin.
        receipts::extract_media(&command.query.scope, &remote, &command.message.content, raw)
    });
    let mut outcome = Outcome {
        command: command.clone(),
        destination,
        remote,
        media,
        raw,
    };
    outcome.bound_media();
    outcome.validate_media()?;
    Ok(outcome)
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
        let rich = validate(self.bot, command, true)?;
        let preview = ephemeral::preview(&command.message.content)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| callback_reply::invalid("callback reply transport closed"))
            },
            cancel,
        )
        .await?;
        let scope = &command.query.scope;
        let mut progress = self.upload_batch(Some(command.id));
        let mut uploaded = std::collections::BTreeMap::new();
        let payload = io::read(
            async {
                Ok(if let Some(rich) = rich {
                    let (input, references) = rich.prepare(self, &mut progress).await?;
                    uploaded = references;
                    SendPayload {
                        rich: Some(input),
                        ..Default::default()
                    }
                } else if let Content::Text { text, .. } = &command.message.content {
                    SendPayload {
                        entities: self.entities(text).await?,
                        ..Default::default()
                    }
                } else {
                    let content = &command.message.content;
                    let entities = match mapping::text_and_flags(content).0 {
                        Some(text) => self.entities(text).await?,
                        None => Vec::new(),
                    };
                    SendPayload {
                        entities,
                        media: Some(
                            self.input_media(scope, content, &mut progress, Default::default())
                                .await?,
                        ),
                        rich: None,
                    }
                })
            },
            cancel,
        )
        .await?;
        command.validate_dispatch_dates()?;
        let request = build_request(command, payload, preview)?;
        let bytes = io::mutate(
            self.references.execute(
                self.bot,
                super::references::media_sources(command.message.content.media_items()),
                request,
                self.reference_source.as_ref(),
                super::references::ScopedWire::<MAX_RESPONSE_BYTES>(self, scope),
            ),
            cancel,
        )
        .await?
        .ok_or_else(callback_reply::uncertain)?;
        let mut outcome = decode_response(command, bytes)?;
        if !uploaded.is_empty() {
            outcome
                .media
                .extend(receipts::rich(scope, &outcome.remote, uploaded));
            outcome.bound_media();
            outcome.validate_media()?;
        }
        progress.succeeded();
        Ok(outcome)
    }
}
