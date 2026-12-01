use super::io;
use crate::{
    administration::{
        Invite, InviteCommand, InviteOperation, InviteOutcome, InviteState, InviteTransport,
        MAX_INVITE_RESPONSE_BYTES, NativeInvite, NativeInviteAction,
    },
    event::RawFormat,
    model::{BotId, Peer},
    receipt::{Protocol, TL_VECTOR},
    telegram::{
        GrammersTransport, PeerResolver, mapping::matches_peer, updates::administration::invite,
    },
    transport::{RawResponse, TransportError},
};
use grammers_client::tl::{self, Deserializable, Identifiable};
use tokio_util::sync::CancellationToken;

pub enum InviteRequest {
    Create(tl::functions::messages::ExportChatInvite),
    Edit(tl::functions::messages::EditExportedChatInvite),
}
pub enum InviteResponse {
    Created(tl::enums::ExportedChatInvite),
    Edited(Box<tl::enums::messages::ExportedChatInvite>),
}
fn invalid() -> TransportError {
    TransportError::Invalid("invite peer mapping mismatch".into())
}
fn uncertain() -> TransportError {
    TransportError::Uncertain("invite mutation response is unusable or mismatched".into())
}

pub fn invite_request(
    bot: BotId,
    command: &InviteCommand,
    peer: tl::enums::InputPeer,
) -> Result<InviteRequest, TransportError> {
    command.validate(bot, Protocol::Native)?;
    wire_request(command, peer)
}

fn wire_request(
    command: &InviteCommand,
    peer: tl::enums::InputPeer,
) -> Result<InviteRequest, TransportError> {
    if !matches_peer(&peer, command.chat) {
        return Err(invalid());
    }
    let InviteOperation::Mtproto(operation) = &command.operation else {
        unreachable!()
    };
    Ok(match operation {
        NativeInviteAction::Create(v) => {
            InviteRequest::Create(tl::functions::messages::ExportChatInvite {
                legacy_revoke_permanent: false,
                request_needed: v.request_needed,
                peer,
                expire_date: v
                    .expire_date
                    .map(|v| i32::try_from(v).expect("validated date")),
                usage_limit: v
                    .usage_limit
                    .map(|v| i32::try_from(v).expect("validated limit")),
                title: v.title.clone(),
                subscription_pricing: v.subscription.as_ref().map(|v| {
                    tl::types::StarsSubscriptionPricing {
                        period: i32::try_from(v.period).expect("validated period"),
                        amount: i64::try_from(v.stars).expect("validated amount"),
                    }
                    .into()
                }),
            })
        }
        NativeInviteAction::Edit { link, changes: v } => {
            InviteRequest::Edit(tl::functions::messages::EditExportedChatInvite {
                revoked: false,
                peer,
                link: link.as_str().into(),
                expire_date: v
                    .expire_date
                    .map(|v| i32::try_from(v).expect("validated date")),
                usage_limit: v
                    .usage_limit
                    .map(|v| i32::try_from(v).expect("validated limit")),
                request_needed: v.request_needed,
                title: v.title.clone(),
            })
        }
        NativeInviteAction::Revoke { link } => {
            InviteRequest::Edit(tl::functions::messages::EditExportedChatInvite {
                revoked: true,
                peer,
                link: link.as_str().into(),
                expire_date: None,
                usage_limit: None,
                request_needed: None,
                title: None,
            })
        }
    })
}
async fn prepare(
    command: &InviteCommand,
    resolver: &dyn PeerResolver,
    cancel: &CancellationToken,
) -> Result<InviteRequest, TransportError> {
    if cancel.is_cancelled() {
        return Err(TransportError::Retryable(
            "invite mutation cancelled before preparation".into(),
        ));
    }
    let peer = match command.chat {
        Peer::Group(chat_id) => tl::types::InputPeerChat { chat_id }.into(),
        peer => io::resolve(resolver, peer, cancel).await?,
    };
    wire_request(command, peer)
}
fn mapped(value: &tl::enums::ExportedChatInvite) -> Result<NativeInvite, TransportError> {
    match invite(value).map_err(|_| uncertain())? {
        Invite::Mtproto(v) => Ok(v),
        _ => Err(uncertain()),
    }
}

fn created(value: &tl::enums::ExportedChatInvite) -> Result<InviteState, TransportError> {
    Ok(InviteState::Mtproto {
        invite: mapped(value)?,
        replacement: None,
    })
}

fn edited(value: &tl::enums::messages::ExportedChatInvite) -> Result<InviteState, TransportError> {
    use tl::enums::messages::ExportedChatInvite as Response;
    let (invite, replacement) = match value {
        Response::Invite(response) => (mapped(&response.invite)?, None),
        Response::Replaced(response) => (
            mapped(&response.invite)?,
            Some(mapped(&response.new_invite)?),
        ),
    };
    Ok(InviteState::Mtproto {
        invite,
        replacement,
    })
}

fn decode_edited(bytes: &[u8]) -> Result<InviteState, TransportError> {
    use tl::types::messages::{ExportedChatInvite, ExportedChatInviteReplaced};

    let mut cursor = tl::Cursor::from_slice(bytes);
    let replaced = match u32::deserialize(&mut cursor).map_err(|_| uncertain())? {
        ExportedChatInvite::CONSTRUCTOR_ID => false,
        ExportedChatInviteReplaced::CONSTRUCTOR_ID => true,
        _ => return Err(uncertain()),
    };
    let invite = mapped(&io::decode_canonical_row(bytes, &mut cursor).map_err(|_| uncertain())?)?;
    let replacement = if replaced {
        Some(mapped(
            &io::decode_canonical_row(bytes, &mut cursor).map_err(|_| uncertain())?,
        )?)
    } else {
        None
    };

    if u32::deserialize(&mut cursor).map_err(|_| uncertain())? != TL_VECTOR {
        return Err(uncertain());
    }
    let count = u32::deserialize(&mut cursor).map_err(|_| uncertain())?;
    // Users are retained in the original bytes, not in the projection. Check
    // each completely and release it before decoding the next.
    for _ in 0..count {
        io::decode_canonical_row::<tl::enums::User>(bytes, &mut cursor).map_err(|_| uncertain())?;
    }
    if cursor.pos() != bytes.len() {
        return Err(uncertain());
    }
    Ok(InviteState::Mtproto {
        invite,
        replacement,
    })
}

pub(crate) fn decode_invite_state(
    command: &InviteCommand,
    bytes: &[u8],
) -> Result<InviteState, TransportError> {
    match &command.operation {
        InviteOperation::Mtproto(NativeInviteAction::Create(_)) => {
            created(&io::decode_canonical(bytes).map_err(|_| uncertain())?)
        }
        InviteOperation::Mtproto(
            NativeInviteAction::Edit { .. } | NativeInviteAction::Revoke { .. },
        ) => decode_edited(bytes),
        _ => Err(uncertain()),
    }
}

pub fn invite_response(
    command: &InviteCommand,
    response: &InviteResponse,
) -> Result<InviteOutcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    let (state, bytes) = match (&command.operation, response) {
        (
            InviteOperation::Mtproto(NativeInviteAction::Create(_)),
            InviteResponse::Created(value),
        ) => {
            let bytes = io::encoded(value, MAX_INVITE_RESPONSE_BYTES).map_err(|_| uncertain())?;
            (created(value)?, bytes)
        }
        (
            InviteOperation::Mtproto(
                NativeInviteAction::Edit { .. } | NativeInviteAction::Revoke { .. },
            ),
            InviteResponse::Edited(value),
        ) => {
            let bytes =
                io::encoded(value.as_ref(), MAX_INVITE_RESPONSE_BYTES).map_err(|_| uncertain())?;
            (edited(value)?, bytes)
        }
        _ => return Err(uncertain()),
    };
    confirm(command, state, bytes)
}

fn confirm(
    command: &InviteCommand,
    state: InviteState,
    bytes: bytes::Bytes,
) -> Result<InviteOutcome, TransportError> {
    command
        .confirm(
            state,
            RawResponse {
                format: RawFormat::Mtproto {
                    layer: tl::LAYER as u32,
                },
                bytes,
            },
        )
        .map_err(|_| uncertain())
}

async fn mutate<R: tl::RemoteCall>(
    client: &grammers_client::Client,
    request: &R,
    cancel: &CancellationToken,
) -> Result<bytes::Bytes, TransportError> {
    io::mutate(
        io::invoke_wire::<MAX_INVITE_RESPONSE_BYTES, _>(client, request, None),
        cancel,
    )
    .await?
    .ok_or_else(uncertain)
}
#[async_trait::async_trait]
impl InviteTransport for GrammersTransport {
    async fn manage_invite(
        &self,
        command: &InviteCommand,
        cancel: &CancellationToken,
    ) -> Result<InviteOutcome, TransportError> {
        command.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| TransportError::Retryable("adapter closed".into()))
            },
            cancel,
        )
        .await?;
        let request = prepare(command, self.resolver.as_ref(), cancel).await?;
        let bytes = match request {
            InviteRequest::Create(request) => mutate(&self.client, &request, cancel).await?,
            InviteRequest::Edit(request) => mutate(&self.client, &request, cancel).await?,
        };
        let state = decode_invite_state(command, &bytes)?;
        confirm(command, state, bytes)
    }
}
