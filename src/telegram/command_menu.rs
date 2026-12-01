//! Command-menu mapping for the published Grammers schema.
use super::{GrammersTransport, PeerResolver, io, mapping};
use crate::{
    command_menu::{
        self, Action, Command, Definition, Menu, Outcome, ReadTransport, Scope, Selection,
    },
    event::RawFormat,
    model::{BotId, Peer},
    operation::Transport,
    receipt::{Protocol, TL_VECTOR, split_tl_bytes},
    transport::{RawResponse, TransportError},
};
use grammers_client::tl::{self, Deserializable, Identifiable};
use tokio_util::sync::CancellationToken;

/// Only the peer/user required by this selection may be supplied. Identity is
/// checked before constructing any mutation or read.
fn scope(
    selection: &Selection,
    peer: Option<tl::enums::InputPeer>,
    user: Option<tl::enums::InputPeer>,
) -> Result<tl::enums::BotCommandScope, TransportError> {
    match (selection.scope.peer(), &peer) {
        (None, None) => {}
        (Some(expected), Some(actual)) if mapping::matches_peer(actual, expected) => {}
        _ => {
            return Err(command_menu::invalid(
                "command-menu resolved peer does not match selection",
            ));
        }
    }
    let user = match (selection.scope.user(), user) {
        (None, None) => None,
        (Some(expected), Some(actual)) => Some(mapping::input_user(actual, expected)?),
        _ => {
            return Err(command_menu::invalid(
                "command-menu resolved member does not match selection",
            ));
        }
    };
    let missing = || command_menu::invalid("command-menu scope lacks required resolved identity");
    Ok(match selection.scope {
        Scope::Default => tl::enums::BotCommandScope::Default,
        Scope::AllPrivateChats => tl::enums::BotCommandScope::Users,
        Scope::AllGroupChats => tl::enums::BotCommandScope::Chats,
        Scope::AllChatAdministrators => tl::enums::BotCommandScope::ChatAdmins,
        Scope::Chat { .. } => tl::types::BotCommandScopePeer {
            peer: peer.ok_or_else(missing)?,
        }
        .into(),
        Scope::ChatAdministrators { .. } => tl::types::BotCommandScopePeerAdmins {
            peer: peer.ok_or_else(missing)?,
        }
        .into(),
        Scope::ChatMember { .. } => tl::types::BotCommandScopePeerUser {
            peer: peer.ok_or_else(missing)?,
            user_id: user.ok_or_else(missing)?,
        }
        .into(),
    })
}
#[derive(Debug)]
pub enum Request {
    Replace(tl::functions::bots::SetBotCommands),
    Reset(tl::functions::bots::ResetBotCommands),
}
pub fn command_request(
    bot: BotId,
    command: &Command,
    peer: Option<tl::enums::InputPeer>,
    user: Option<tl::enums::InputPeer>,
) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::Native)?;
    build_command_request(command, peer, user)
}
fn build_command_request(
    command: &Command,
    peer: Option<tl::enums::InputPeer>,
    user: Option<tl::enums::InputPeer>,
) -> Result<Request, TransportError> {
    let scope = scope(&command.selection, peer, user)?;
    let lang_code = command.selection.language_code.clone();
    Ok(match &command.action {
        Action::Reset => Request::Reset(tl::functions::bots::ResetBotCommands { scope, lang_code }),
        Action::Replace { commands } => Request::Replace(tl::functions::bots::SetBotCommands {
            scope,
            lang_code,
            commands: commands
                .iter()
                .map(|v| {
                    tl::types::BotCommand {
                        ephemeral: v.ephemeral,
                        command: v.name.clone(),
                        description: v.description.clone(),
                    }
                    .into()
                })
                .collect(),
        }),
    })
}
pub fn command_response(command: &Command, acknowledged: bool) -> Result<Outcome, TransportError> {
    command.validate(command.selection.bot, Protocol::Native)?;
    confirmed(command, acknowledged)
}
fn confirmed(command: &Command, acknowledged: bool) -> Result<Outcome, TransportError> {
    if !acknowledged {
        return Err(command_menu::uncertain());
    }
    Ok(Outcome {
        command: command.clone(),
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes: io::encoded(&acknowledged, command_menu::MAX_RESPONSE_BYTES)
                .map_err(|_| command_menu::uncertain())?,
        },
    })
}
pub fn query_request(
    bot: BotId,
    selection: &Selection,
    peer: Option<tl::enums::InputPeer>,
    user: Option<tl::enums::InputPeer>,
) -> Result<tl::functions::bots::GetBotCommands, TransportError> {
    selection.validate(bot, Protocol::Native)?;
    build_query_request(selection, peer, user)
}
fn build_query_request(
    selection: &Selection,
    peer: Option<tl::enums::InputPeer>,
    user: Option<tl::enums::InputPeer>,
) -> Result<tl::functions::bots::GetBotCommands, TransportError> {
    Ok(tl::functions::bots::GetBotCommands {
        scope: scope(selection, peer, user)?,
        lang_code: selection.language_code.clone(),
    })
}
/// Project a complete canonical `Vector<BotCommand>` and retain its wire bytes.
pub fn query_response(selection: &Selection, bytes: bytes::Bytes) -> Result<Menu, TransportError> {
    selection.validate(selection.bot, Protocol::Native)?;
    if bytes.len() > command_menu::MAX_RESPONSE_BYTES {
        return Err(command_menu::response_limit());
    }
    // Read the boxed vector header before allocating any command strings.
    let mut header = tl::Cursor::from_slice(&bytes);
    if u32::deserialize(&mut header).map_err(|_| io::unusable_read())? != TL_VECTOR {
        return Err(io::unusable_read());
    }
    let count = u32::deserialize(&mut header).map_err(|_| io::unusable_read())?;
    if count as usize > command_menu::MAX_OBSERVED_COMMANDS {
        return Err(command_menu::invalid("too many command-menu observations"));
    }
    let mut rest = &bytes[header.pos()..];
    // Each row contains a constructor, flags and two padded TL strings.
    if count as usize > rest.len() / 16 {
        return Err(io::unusable_read());
    }
    let mut commands = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let mut row = tl::Cursor::from_slice(rest);
        if u32::deserialize(&mut row).map_err(|_| io::unusable_read())?
            != tl::types::BotCommand::CONSTRUCTOR_ID
        {
            return Err(io::unusable_read());
        }
        let flags = u32::deserialize(&mut row).map_err(|_| io::unusable_read())?;
        if flags & !1 != 0 {
            return Err(io::unusable_read());
        }
        let (name, tail) = split_tl_bytes(&rest[row.pos()..]).ok_or_else(io::unusable_read)?;
        let (description, tail) = split_tl_bytes(tail).ok_or_else(io::unusable_read)?;
        let name = std::str::from_utf8(name).map_err(|_| io::unusable_read())?;
        let description = std::str::from_utf8(description).map_err(|_| io::unusable_read())?;
        command_menu::validate_observed(name, description)?;
        commands.push(Definition {
            name: name.into(),
            description: description.into(),
            ephemeral: flags & 1 != 0,
        });
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(io::unusable_read());
    }
    Ok(Menu {
        selection: selection.clone(),
        commands,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    })
}

async fn identities(
    resolver: &dyn PeerResolver,
    selection: &Selection,
    cancel: &CancellationToken,
) -> Result<(Option<tl::enums::InputPeer>, Option<tl::enums::InputPeer>), TransportError> {
    let peer = match selection.scope.peer() {
        Some(peer) => Some(io::resolve(resolver, peer, cancel).await?),
        None => None,
    };
    let user = match selection.scope.user() {
        Some(user) => Some(io::resolve(resolver, Peer::User(user.0), cancel).await?),
        None => None,
    };
    Ok((peer, user))
}
fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::NotFound | TransportError::NotModified => {
            command_menu::invalid("command-menu read returned no list")
        }
        other => other,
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
                    .map_err(|_| command_menu::invalid("command-menu transport is closed"))
            },
            cancel,
        )
        .await?;
        let (peer, user) = identities(self.resolver.as_ref(), &command.selection, cancel).await?;
        let request = build_command_request(command, peer, user)?;
        let acknowledged = match &request {
            Request::Replace(r) => io::mutate_exact(&self.client, r, cancel).await?,
            Request::Reset(r) => io::mutate_exact(&self.client, r, cancel).await?,
        };
        confirmed(command, acknowledged)
    }
}
#[async_trait::async_trait]
impl ReadTransport for GrammersTransport {
    async fn command_menu(
        &self,
        selection: &Selection,
        cancel: &CancellationToken,
    ) -> Result<Menu, TransportError> {
        selection.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| command_menu::invalid("command-menu transport is closed"))
            },
            cancel,
        )
        .await?;
        let (peer, user) = identities(self.resolver.as_ref(), selection, cancel).await?;
        let request = build_query_request(selection, peer, user)?;
        let response = io::read(
            io::invoke_wire::<{ command_menu::MAX_RESPONSE_BYTES }, _>(
                &self.client,
                &request,
                None,
            ),
            cancel,
        )
        .await
        .map_err(read_error)?;
        query_response(
            selection,
            response.ok_or_else(command_menu::response_limit)?,
        )
    }
}
