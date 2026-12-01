//! Published Grammers managed-bot methods. All mutations use the manager session.
use super::{GrammersTransport, io, mapping};
use crate::{
    event::RawFormat,
    managed::{
        self, AccessPolicy, AccessSettings, Action, Command, Confirmation, Outcome, Query,
        ReadTransport, Token,
    },
    model::{BotId, Peer, UserId},
    operation::Transport,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

// bots.exportedBotToken#3c60b621 token:string = bots.ExportedBotToken
const EXPORTED_BOT_TOKEN: [u8; 4] = 0x3c60_b621u32.to_le_bytes();
// Boxed constructor, long string header, and payload rounded up for TL padding.
const TOKEN_WIRE_LIMIT: usize = 4 + (4 + managed::MAX_TOKEN_BYTES).next_multiple_of(4);

fn token_wire_value(bytes: &[u8]) -> Option<&str> {
    let (token, rest) = crate::receipt::split_tl_bytes(bytes.strip_prefix(&EXPORTED_BOT_TOKEN)?)?;
    if !rest.is_empty() || token.len() > managed::MAX_TOKEN_BYTES {
        return None;
    }
    std::str::from_utf8(token).ok()
}

pub fn token_request(
    manager: BotId,
    query: &Query,
    peer: tl::enums::InputPeer,
    revoke: bool,
) -> Result<tl::functions::bots::ExportBotToken, TransportError> {
    query.validate(manager, Protocol::Native)?;
    Ok(tl::functions::bots::ExportBotToken {
        bot: mapping::input_user(peer, UserId(query.managed.0))?,
        revoke,
    })
}
pub fn access_request(
    manager: BotId,
    query: &Query,
    peer: tl::enums::InputPeer,
) -> Result<tl::functions::bots::GetAccessSettings, TransportError> {
    query.validate(manager, Protocol::Native)?;
    Ok(tl::functions::bots::GetAccessSettings {
        bot: mapping::input_user(peer, UserId(query.managed.0))?,
    })
}
pub fn set_access_request(
    manager: BotId,
    command: &Command,
    peer: tl::enums::InputPeer,
    users: Vec<tl::enums::InputPeer>,
) -> Result<tl::functions::bots::EditAccessSettings, TransportError> {
    command.validate(manager, Protocol::Native)?;
    let Action::SetAccess(policy) = &command.action else {
        return Err(managed::invalid("expected access policy command"));
    };
    if users.len() != policy.additional_users().len() {
        return Err(managed::invalid("managed access user resolution mismatch"));
    }
    let bot = mapping::input_user(peer, UserId(command.query.managed.0))?;
    let add_users = users
        .into_iter()
        .zip(policy.additional_users())
        .map(|(peer, user)| mapping::input_user(peer, *user))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(edit_access(bot, policy, add_users))
}

fn edit_access(
    bot: tl::enums::InputUser,
    policy: &AccessPolicy,
    add_users: Vec<tl::enums::InputUser>,
) -> tl::functions::bots::EditAccessSettings {
    tl::functions::bots::EditAccessSettings {
        bot,
        restricted: policy.restricted(),
        // Retain Some([]) when restricting to the owner alone.
        add_users: policy.restricted().then_some(add_users),
    }
}
pub fn token_response(
    query: &Query,
    response: tl::enums::bots::ExportedBotToken,
) -> Result<Token, TransportError> {
    query.validate(query.manager, Protocol::Native)?;
    let tl::enums::bots::ExportedBotToken::Token(value) = response;
    Token::new(query.managed, value.token).map_err(|_| managed::uncertain())
}
pub fn rotation_response(
    command: &Command,
    response: tl::enums::bots::ExportedBotToken,
) -> Result<Outcome, TransportError> {
    command.validate(command.query.manager, Protocol::Native)?;
    if !matches!(command.action, Action::RotateToken) {
        return Err(managed::invalid("expected token rotation command"));
    }
    let tl::enums::bots::ExportedBotToken::Token(value) = response;
    rotation_from_value(command, &value.token)
}

fn rotation_from_value(command: &Command, value: &str) -> Result<Outcome, TransportError> {
    let fingerprint = Token::fingerprint_response(command.query.managed, value)?;
    let outcome = Outcome {
        command: command.clone(),
        confirmation: Confirmation::TokenRotated { fingerprint },
    };
    outcome.validate()?;
    Ok(outcome)
}
pub fn access_response(
    query: &Query,
    response: &tl::enums::bots::AccessSettings,
) -> Result<AccessSettings, TransportError> {
    query.validate(query.manager, Protocol::Native)?;
    let projection = access_projection(response)?;
    let bytes =
        io::encoded(response, managed::MAX_RESPONSE_BYTES).map_err(|_| managed::uncertain())?;
    Ok(access_observation(query, projection, bytes))
}

fn access_observation(
    query: &Query,
    (restricted, additional_users): (bool, Vec<UserId>),
    bytes: bytes::Bytes,
) -> AccessSettings {
    AccessSettings {
        query: *query,
        restricted,
        additional_users,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    }
}

fn access_projection(
    response: &tl::enums::bots::AccessSettings,
) -> Result<(bool, Vec<UserId>), TransportError> {
    let tl::enums::bots::AccessSettings::Settings(value) = response;
    let users = value.add_users.as_deref().unwrap_or_default();
    if users.len() > managed::MAX_ACCESS_USERS {
        return Err(managed::uncertain());
    }
    let additional_users: Vec<_> = users
        .iter()
        .map(|user| {
            UserId(match user {
                tl::enums::User::User(user) => user.id,
                tl::enums::User::Empty(user) => user.id,
            })
        })
        .collect();
    if !managed::users_valid(&additional_users) {
        return Err(managed::uncertain());
    }
    Ok((value.restricted, additional_users))
}

fn access_wire_projection(bytes: &[u8]) -> Result<(bool, Vec<UserId>), TransportError> {
    if bytes.len() > managed::MAX_RESPONSE_BYTES {
        return Err(managed::uncertain());
    }
    let response = io::decode_canonical(bytes).map_err(|_| managed::uncertain())?;
    access_projection(&response)
}

pub(crate) fn access_raw_projection(
    layer: u32,
    bytes: &[u8],
) -> Result<(bool, Vec<UserId>), TransportError> {
    if layer != tl::LAYER as u32 {
        return Err(TransportError::Unsupported(
            "stored native access evidence uses a different TL layer".into(),
        ));
    }
    access_wire_projection(bytes)
        .map_err(|_| managed::invalid("invalid managed-bot access observation"))
}
pub fn access_confirmation(command: &Command, accepted: bool) -> Result<Outcome, TransportError> {
    command.validate(command.query.manager, Protocol::Native)?;
    if !accepted || !matches!(command.action, Action::SetAccess(_)) {
        return Err(managed::uncertain());
    }
    let outcome = Outcome {
        command: command.clone(),
        confirmation: Confirmation::AccessSet {
            raw: RawResponse {
                format: RawFormat::Mtproto {
                    layer: tl::LAYER as u32,
                },
                bytes: bytes::Bytes::from_static(&managed::NATIVE_ACCESS_ACK),
            },
        },
    };
    outcome.validate()?;
    Ok(outcome)
}
impl GrammersTransport {
    async fn managed_user(
        &self,
        user: UserId,
        cancel: &CancellationToken,
    ) -> Result<tl::enums::InputUser, TransportError> {
        let peer = io::resolve(self.resolver.as_ref(), Peer::User(user.0), cancel)
            .await
            .map_err(|error| managed::clean_error(error, true))?;
        mapping::input_user(peer, user)
    }
    async fn managed_permit(
        &self,
        cancel: &CancellationToken,
    ) -> Result<tokio::sync::SemaphorePermit<'_>, TransportError> {
        io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| managed::invalid("adapter closed"))
            },
            cancel,
        )
        .await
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
        let _permit = self.managed_permit(cancel).await?;
        let bot = self
            .managed_user(UserId(command.query.managed.0), cancel)
            .await?;
        match &command.action {
            Action::RotateToken => {
                let request = tl::functions::bots::ExportBotToken { bot, revoke: true };
                let response = io::mutate(
                    io::invoke_wire::<TOKEN_WIRE_LIMIT, _>(&self.client, &request, None),
                    cancel,
                )
                .await
                .map_err(|e| managed::clean_error(e, false))?;
                let value = response
                    .as_deref()
                    .and_then(token_wire_value)
                    .ok_or_else(managed::uncertain)?;
                rotation_from_value(command, value)
            }
            Action::SetAccess(policy) => {
                let mut users = Vec::with_capacity(policy.additional_users().len());
                for user in policy.additional_users() {
                    users.push(self.managed_user(*user, cancel).await?);
                }
                let request = edit_access(bot, policy, users);
                let response = io::mutate(
                    io::invoke_wire::<{ managed::NATIVE_ACCESS_ACK.len() }, _>(
                        &self.client,
                        &request,
                        None,
                    ),
                    cancel,
                )
                .await
                .map_err(|e| managed::clean_error(e, false))?;
                access_confirmation(
                    command,
                    response.as_deref() == Some(managed::NATIVE_ACCESS_ACK.as_slice()),
                )
            }
        }
    }
}
#[async_trait::async_trait]
impl ReadTransport for GrammersTransport {
    async fn managed_token(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Token, TransportError> {
        query.validate(self.bot, Protocol::Native)?;
        let _permit = self.managed_permit(cancel).await?;
        let bot = self.managed_user(UserId(query.managed.0), cancel).await?;
        let request = tl::functions::bots::ExportBotToken { bot, revoke: false };
        let response = io::read(
            io::invoke_canonical_read::<TOKEN_WIRE_LIMIT, _>(&self.client, &request),
            cancel,
        )
        .await
        .map_err(|e| managed::clean_error(e, true))?;
        token_response(query, response).map_err(|e| managed::clean_error(e, true))
    }
    async fn managed_access(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<AccessSettings, TransportError> {
        query.validate(self.bot, Protocol::Native)?;
        let _permit = self.managed_permit(cancel).await?;
        let bot = self.managed_user(UserId(query.managed.0), cancel).await?;
        let request = tl::functions::bots::GetAccessSettings { bot };
        let bytes = io::read(
            io::invoke_wire::<{ managed::MAX_RESPONSE_BYTES }, _>(&self.client, &request, None),
            cancel,
        )
        .await
        .and_then(|reply| reply.ok_or_else(managed::uncertain))
        .map_err(|e| managed::clean_error(e, true))?;
        let projection =
            access_wire_projection(&bytes).map_err(|e| managed::clean_error(e, true))?;
        Ok(access_observation(query, projection, bytes))
    }
}
