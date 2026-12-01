//! Bot profile operations over the published Grammers layer.
use super::{GrammersTransport, io};
use crate::{
    event::RawFormat,
    model::BotId,
    operation::Transport,
    profile::bot::{
        self, Command, Fields, MAX_RESPONSE_BYTES, Observation, Outcome, Query, Read, ReadTransport,
    },
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

pub fn command_request(
    bot: BotId,
    command: &Command,
) -> Result<tl::functions::bots::SetBotInfo, TransportError> {
    command.validate(bot, Protocol::Native)?;
    Ok(tl::functions::bots::SetBotInfo {
        bot: None,
        lang_code: command.locale.language_code.clone(),
        name: command.patch.name.clone(),
        about: command.patch.short_description.clone(),
        description: command.patch.description.clone(),
    })
}

pub fn query_request(
    bot: BotId,
    query: &Query,
) -> Result<tl::functions::bots::GetBotInfo, TransportError> {
    validate_query(bot, query)?;
    Ok(tl::functions::bots::GetBotInfo {
        bot: None,
        lang_code: query.locale.language_code.clone(),
    })
}

fn validate_query(bot: BotId, query: &Query) -> Result<(), TransportError> {
    query.locale.validate(bot)?;
    if query.read != Read::NativeAll {
        return Err(TransportError::Invalid(
            "bot profile read protocol differs".into(),
        ));
    }
    Ok(())
}

/// Project a complete canonical `bots.botInfo` result and retain its wire bytes.
pub fn query_response(query: &Query, bytes: bytes::Bytes) -> Result<Observation, TransportError> {
    validate_query(query.locale.bot, query)?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(response_limit());
    }
    let tl::enums::bots::BotInfo::Info(info) = io::decode_canonical(&bytes).map_err(|_| {
        TransportError::Retryable("native read failed without a usable response".into())
    })?;
    Ok(Observation {
        query: query.clone(),
        fields: Fields {
            name: Some(info.name),
            short_description: Some(info.about),
            description: Some(info.description),
        },
        raw: raw(bytes),
    })
}

fn response_limit() -> TransportError {
    TransportError::Invalid("native response exceeds resource bound".into())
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
        let request = command_request(self.bot, command)?;
        let _permit = io::read(self.profile_permit(), cancel).await?;
        let accepted = io::mutate_exact(&self.client, &request, cancel).await?;
        if !accepted {
            return Err(bot::uncertain());
        }
        Ok(Outcome {
            command: command.clone(),
            raw: raw(io::encoded(&accepted, MAX_RESPONSE_BYTES)?),
        })
    }
}

#[async_trait::async_trait]
impl ReadTransport for GrammersTransport {
    async fn bot_profile(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Observation, TransportError> {
        let request = query_request(self.bot, query)?;
        let _permit = io::read(self.profile_permit(), cancel).await?;
        let response = io::read(
            io::invoke_wire::<MAX_RESPONSE_BYTES, _>(&self.client, &request, None),
            cancel,
        )
        .await?;
        query_response(query, response.ok_or_else(response_limit)?)
    }
}

impl GrammersTransport {
    async fn profile_permit(&self) -> Result<tokio::sync::SemaphorePermit<'_>, TransportError> {
        self.permits
            .acquire()
            .await
            .map_err(|_| TransportError::Invalid("native bot profile transport is closed".into()))
    }
}

fn raw(bytes: bytes::Bytes) -> RawResponse {
    RawResponse {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes,
    }
}
