use std::{marker::PhantomData, time::Duration};

use crate::{
    model::{MessageId, Peer},
    rate::Deadline,
    telegram::{PeerResolver, mapping::matches_peer},
    transport::TransportError,
};
use grammers_client::{Client, tl};
use tokio_util::sync::CancellationToken;

pub(crate) fn encoded(
    value: &impl grammers_client::tl::Serializable,
    limit: usize,
) -> Result<bytes::Bytes, TransportError> {
    let mut bytes = Vec::new();
    let mut overflow = false;
    value.serialize(&mut |chunk: &[u8]| {
        if overflow {
            return;
        }
        if chunk.len() > limit - bytes.len() {
            overflow = true;
            return;
        }
        bytes.extend_from_slice(chunk);
    });
    if overflow {
        return Err(TransportError::Invalid(
            "native response exceeds resource bound".into(),
        ));
    }
    Ok(bytes.into())
}

fn complete<T: tl::Deserializable>(
    cursor: &mut tl::Cursor<'_>,
) -> tl::deserialize::Result<Option<T>> {
    let value = T::deserialize(cursor)?;
    Ok(cursor.read_byte().is_err().then_some(value))
}

pub(crate) enum CanonicalDecodeError {
    Malformed,
    Noncanonical,
}

/// Decode one complete canonical TL value without allocating a second buffer.
pub(crate) fn decode_canonical<T: tl::Deserializable + tl::Serializable>(
    bytes: &[u8],
) -> Result<T, CanonicalDecodeError> {
    let value: T = complete(&mut tl::Cursor::from_slice(bytes))
        .map_err(|_| CanonicalDecodeError::Malformed)?
        .ok_or(CanonicalDecodeError::Noncanonical)?;
    if matches_canonical(&value, bytes) {
        Ok(value)
    } else {
        Err(CanonicalDecodeError::Noncanonical)
    }
}

/// Read a boxed vector's header without decoding or reserving its elements.
pub(super) fn boxed_vector_count(cursor: &mut tl::Cursor<'_>) -> Option<usize> {
    use tl::Deserializable;

    if u32::deserialize(cursor).ok()? != crate::receipt::TL_VECTOR {
        return None;
    }
    usize::try_from(u32::deserialize(cursor).ok()?).ok()
}

/// Read a canonical value inside a bigger reply. The cursor must refer to `bytes`.
pub(super) fn decode_canonical_row<T: tl::Deserializable + tl::Serializable>(
    bytes: &[u8],
    cursor: &mut tl::Cursor<'_>,
) -> Result<T, CanonicalDecodeError> {
    let start = cursor.pos();
    let row = T::deserialize(cursor).map_err(|_| CanonicalDecodeError::Malformed)?;
    if matches_canonical(&row, &bytes[start..cursor.pos()]) {
        Ok(row)
    } else {
        Err(CanonicalDecodeError::Noncanonical)
    }
}

pub(super) enum FullPeerError {
    Framing,
    Count,
}

/// Peer vectors shared by `users.userFull` and `messages.chatFull`. Callers
/// bind the full record first, then consume chats and users in wire order.
pub(super) struct FullPeerRows<'a> {
    bytes: &'a [u8],
    cursor: tl::Cursor<'a>,
}

impl<'a> FullPeerRows<'a> {
    pub(super) fn decode<T: tl::Deserializable + tl::Serializable>(
        bytes: &'a [u8],
        constructor: u32,
    ) -> Result<(T, Self), FullPeerError> {
        use tl::Deserializable;

        let mut cursor = tl::Cursor::from_slice(bytes);
        if u32::deserialize(&mut cursor).ok() != Some(constructor) {
            return Err(FullPeerError::Framing);
        }
        let value = decode_canonical_row(bytes, &mut cursor).map_err(|_| FullPeerError::Framing)?;
        Ok((value, Self { bytes, cursor }))
    }

    fn rows<T: tl::Deserializable + tl::Serializable>(
        &mut self,
    ) -> Result<impl Iterator<Item = Result<T, FullPeerError>> + '_, FullPeerError> {
        const MAX_PEERS_PER_KIND: usize = 1024;

        let count = boxed_vector_count(&mut self.cursor).ok_or(FullPeerError::Framing)?;
        if count > MAX_PEERS_PER_KIND {
            return Err(FullPeerError::Count);
        }
        // userEmpty and chatEmpty are a constructor and a long ID.
        if count > (self.bytes.len() - self.cursor.pos()) / 12 {
            return Err(FullPeerError::Framing);
        }
        Ok((0..count).map(|_| {
            decode_canonical_row(self.bytes, &mut self.cursor).map_err(|_| FullPeerError::Framing)
        }))
    }

    pub(super) fn chats(
        &mut self,
    ) -> Result<impl Iterator<Item = Result<tl::enums::Chat, FullPeerError>> + '_, FullPeerError>
    {
        self.rows()
    }

    pub(super) fn users(
        &mut self,
    ) -> Result<impl Iterator<Item = Result<tl::enums::User, FullPeerError>> + '_, FullPeerError>
    {
        self.rows()
    }

    pub(super) fn finish(self) -> Result<(), FullPeerError> {
        if self.cursor.pos() != self.bytes.len() {
            return Err(FullPeerError::Framing);
        }
        Ok(())
    }

    pub(super) fn validate(mut self) -> Result<(), FullPeerError> {
        self.chats()?.try_for_each(|row| row.map(drop))?;
        self.users()?.try_for_each(|row| row.map(drop))?;
        self.finish()
    }
}

/// Compare an already decoded TL value to the bytes it consumed.
pub(super) fn matches_canonical(value: &impl tl::Serializable, bytes: &[u8]) -> bool {
    let mut remaining = Some(bytes);
    value.serialize(&mut |chunk: &[u8]| {
        remaining = remaining.and_then(|rest| rest.strip_prefix(chunk));
    });
    remaining == Some(&[])
}

// Grammers' generated return types accept a prefix. Check the full RPC reply
// before a typed result is re-encoded and the original boundary is lost.
struct ExactReply<T>(Option<T>);

impl<T: tl::Deserializable> tl::Deserializable for ExactReply<T> {
    fn deserialize(cursor: &mut tl::Cursor<'_>) -> tl::deserialize::Result<Self> {
        complete(cursor).map(Self)
    }
}

// Keep the generated request while selecting the decoder for its entire reply.
struct ReplyCall<'a, R, T>(&'a R, PhantomData<fn() -> T>);

impl<R: tl::Serializable, T> tl::Serializable for ReplyCall<'_, R, T> {
    fn serialize(&self, sink: &mut impl FnMut(&[u8])) {
        self.0.serialize(sink);
    }
}

impl<R: tl::RemoteCall, T: tl::Deserializable> tl::RemoteCall for ReplyCall<'_, R, T> {
    type Return = T;
}

pub(super) async fn invoke_reply<T: tl::Deserializable, R: tl::RemoteCall>(
    client: &Client,
    request: &R,
    dc: Option<i32>,
) -> Result<T, super::InvocationError> {
    let request = ReplyCall::<_, T>(request, PhantomData);
    match dc {
        Some(dc) => client.invoke_in_dc(dc, &request).await,
        None => client.invoke(&request).await,
    }
}

// Read callers that handle protocol-specific RPC rejections need the original
// error (including its numeric suffix) before transport classification.
pub(super) async fn invoke_complete<R: tl::RemoteCall>(
    client: &Client,
    request: &R,
    dc: Option<i32>,
) -> Result<Option<R::Return>, super::InvocationError> {
    invoke_reply::<ExactReply<R::Return>, _>(client, request, dc)
        .await
        .map(|response| response.0)
}

pub(crate) async fn invoke_exact<R: tl::RemoteCall, E: From<TransportError>>(
    client: &Client,
    request: &R,
    dc: Option<i32>,
    map_error: impl FnOnce(super::InvocationError) -> E,
) -> Result<R::Return, E> {
    invoke_complete(client, request, dc)
        .await
        .map_err(map_error)?
        .ok_or_else(|| TransportError::Uncertain("malformed native acknowledgement".into()).into())
}

pub(crate) async fn mutate_exact<R: tl::RemoteCall>(
    client: &Client,
    request: &R,
    cancel: &CancellationToken,
) -> Result<R::Return, TransportError> {
    mutate(
        invoke_exact(client, request, None, super::map_error),
        cancel,
    )
    .await
}

// Only callers that retain exact evidence opt in to capturing the raw reply.
// The generated return type can discard unknown fields before we validate it.
struct WireReply<const LIMIT: usize>(Option<bytes::Bytes>);

impl<const LIMIT: usize> tl::Deserializable for WireReply<LIMIT> {
    fn from_bytes(bytes: &[u8]) -> tl::deserialize::Result<Self> {
        // The sender pool calls this with the complete reply. Check it before
        // copying, then retain the exact bytes without a growing buffer.
        Ok(Self(
            (bytes.len() <= LIMIT).then(|| bytes::Bytes::copy_from_slice(bytes)),
        ))
    }

    fn deserialize(cursor: &mut tl::Cursor<'_>) -> tl::deserialize::Result<Self> {
        // The cursor exposes neither its slice nor its length. Copy once and
        // probe past the bound without buffering any oversized tail.
        let bytes: Vec<_> = std::iter::from_fn(|| cursor.read_byte().ok())
            .take(LIMIT)
            .collect();
        Ok(Self(cursor.read_byte().is_err().then(|| bytes.into())))
    }
}

pub(super) async fn invoke_wire<const LIMIT: usize, R: tl::RemoteCall>(
    client: &Client,
    request: &R,
    dc: Option<i32>,
) -> Result<Option<bytes::Bytes>, TransportError> {
    invoke_wire_with_error::<LIMIT, _>(client, request, dc, super::map_error).await
}

pub(super) async fn invoke_wire_with_error<const LIMIT: usize, R: tl::RemoteCall>(
    client: &Client,
    request: &R,
    dc: Option<i32>,
    map_error: impl FnOnce(super::InvocationError) -> TransportError,
) -> Result<Option<bytes::Bytes>, TransportError> {
    let request = ReplyCall::<_, WireReply<LIMIT>>(request, PhantomData);
    match dc {
        Some(dc) => client.invoke_in_dc(dc, &request).await,
        None => client.invoke(&request).await,
    }
    .map(|reply| reply.0)
    .map_err(map_error)
}

pub(super) fn unusable_read() -> TransportError {
    TransportError::Retryable("native read failed without a usable response".into())
}

pub(super) fn map_read_invocation(error: super::InvocationError) -> TransportError {
    match error {
        super::InvocationError::Session(error) => super::validation::session_transport_error(
            error.as_ref(),
            "native session storage failed",
        ),
        super::InvocationError::Rpc(error)
            if matches!(error.name.as_str(), "FLOOD_WAIT" | "FLOOD_PREMIUM_WAIT") =>
        {
            match (error.code, error.value) {
                (420, Some(seconds @ 1..)) => {
                    TransportError::FloodWait(Deadline::after(Duration::from_secs(seconds.into())))
                }
                _ => unusable_read(),
            }
        }
        other => match super::map_error(other) {
            // Message/story-specific waits cannot be evidence for a read.
            TransportError::FloodWait(_) => unusable_read(),
            error => error,
        },
    }
}

pub(crate) fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => unusable_read(),
        other => other,
    }
}
pub(crate) async fn read<T>(
    call: impl std::future::Future<Output = Result<T, TransportError>>,
    cancel: &CancellationToken,
) -> Result<T, TransportError> {
    tokio::select! {biased;
        _=cancel.cancelled()=>Err(TransportError::Retryable("native read cancelled".into())),
        result=call=>result.map_err(read_error),
    }
}
pub(crate) async fn resolve(
    resolver: &dyn PeerResolver,
    peer: Peer,
    cancel: &CancellationToken,
) -> Result<grammers_client::tl::enums::InputPeer, TransportError> {
    let resolved = read(resolver.resolve(peer), cancel)
        .await
        .map_err(|error| match error {
            TransportError::NotFound | TransportError::NotModified => {
                TransportError::Invalid("native peer lookup returned no identity".into())
            }
            other => other,
        })?;
    if !matches_peer(&resolved, peer) {
        return Err(TransportError::Invalid(
            "native resolved a different peer".into(),
        ));
    }
    Ok(resolved)
}

// For callers that do not retain the wire image. Decode errors must remain
// distinct from RPC rejections until the caller classifies the outcome.
pub(super) struct CanonicalReply<T, const LIMIT: usize>(Result<T, &'static str>);

const CANONICAL_REPLY_LIMIT: &str = "native response exceeds resource bound";

impl<T, const LIMIT: usize> CanonicalReply<T, LIMIT> {
    pub(super) fn into_read(self) -> Result<T, TransportError> {
        self.0
            .map_err(|reason| TransportError::Invalid(reason.into()))
    }

    fn into_acknowledgement(self) -> Result<(), TransportError> {
        self.0
            .map(drop)
            .map_err(|reason| TransportError::Uncertain(reason.into()))
    }
}

impl<T: tl::Deserializable + tl::Serializable, const LIMIT: usize> tl::Deserializable
    for CanonicalReply<T, LIMIT>
{
    fn from_bytes(bytes: &[u8]) -> tl::deserialize::Result<Self> {
        // The SDK supplies the full body by reference. Check the bound before
        // decoding, and check canonical TL without another reply-sized buffer.
        Ok(Self(if bytes.len() <= LIMIT {
            decode_canonical(bytes).map_err(|_| "malformed or noncanonical native response")
        } else {
            Err(CANONICAL_REPLY_LIMIT)
        }))
    }

    fn deserialize(cursor: &mut tl::Cursor<'_>) -> tl::deserialize::Result<Self> {
        match WireReply::<LIMIT>::deserialize(cursor)?.0 {
            Some(bytes) => Self::from_bytes(&bytes),
            None => Ok(Self(Err(CANONICAL_REPLY_LIMIT))),
        }
    }
}

async fn canonical_reply<const LIMIT: usize, R: tl::RemoteCall>(
    client: &Client,
    request: &R,
) -> Result<CanonicalReply<R::Return, LIMIT>, TransportError>
where
    R::Return: tl::Serializable,
{
    client
        .invoke(&ReplyCall::<_, CanonicalReply<R::Return, LIMIT>>(
            request,
            PhantomData,
        ))
        .await
        .map_err(super::map_error)
}

pub(super) async fn invoke_canonical<const LIMIT: usize, R: tl::RemoteCall>(
    client: &Client,
    request: &R,
) -> Result<R::Return, TransportError>
where
    R::Return: tl::Serializable,
{
    canonical_reply::<LIMIT, _>(client, request)
        .await?
        .into_read()
}

/// A preparatory read retains RPC errors but can be repeated after an
/// unusable local reply, without copying the wire image into a receipt.
pub(super) async fn invoke_canonical_read<const LIMIT: usize, R: tl::RemoteCall>(
    client: &Client,
    request: &R,
) -> Result<R::Return, TransportError>
where
    R::Return: tl::Serializable,
{
    canonical_reply::<LIMIT, _>(client, request)
        .await?
        .0
        .map_err(|_| unusable_read())
}

/// An Updates acknowledgement without a projected result or retained receipt.
pub(super) async fn acknowledge_updates<R: tl::RemoteCall<Return = tl::enums::Updates>>(
    client: &Client,
    request: &R,
    cancel: &CancellationToken,
) -> Result<(), TransportError> {
    const LIMIT: usize = 4 * 1024 * 1024;
    mutate(
        async {
            canonical_reply::<LIMIT, _>(client, request)
                .await?
                .into_acknowledgement()
        },
        cancel,
    )
    .await
}

// The lookup includes peer tables as well as the one requested message.
type MessageLookupReply = CanonicalReply<tl::enums::messages::Messages, { 16 * 1024 * 1024 }>;

/// Read one message without Grammers' peer-map projection. Keep the
/// message-derived channel authorization and do not discard mismatched rows.
pub(super) async fn get_message(
    client: &Client,
    peer: Peer,
    input: tl::enums::InputPeer,
    id: MessageId,
) -> Result<Option<tl::enums::Message>, TransportError> {
    if id.0 <= 0 {
        return Err(invalid_message());
    }
    let channel = message_channel(peer, input)?;
    let ids = vec![tl::types::InputMessageId { id: id.0 }.into()];
    let reply = if let Some(channel) = channel {
        client
            .invoke(&ReplyCall::<_, MessageLookupReply>(
                &tl::functions::channels::GetMessages { channel, id: ids },
                PhantomData,
            ))
            .await
    } else {
        client
            .invoke(&ReplyCall::<_, MessageLookupReply>(
                &tl::functions::messages::GetMessages { id: ids },
                PhantomData,
            ))
            .await
    };
    finish_message_lookup(reply, peer, id)
}

fn finish_message_lookup(
    reply: Result<MessageLookupReply, super::InvocationError>,
    peer: Peer,
    id: MessageId,
) -> Result<Option<tl::enums::Message>, TransportError> {
    match reply {
        Ok(reply) => message_in_response(reply.into_read()?, peer, id),
        // Both getMessages methods use these errors for an unavailable ID.
        // The callers validated the requested ID and use None for absence.
        Err(super::InvocationError::Rpc(error))
            if matches!(error.name.as_str(), "MSG_ID_INVALID" | "MESSAGE_ID_INVALID") =>
        {
            if error.code == 400 && error.value.is_none() {
                Ok(None)
            } else {
                Err(TransportError::Uncertain(
                    "unexpected status or selector for native message lookup rejection".into(),
                ))
            }
        }
        Err(error) => Err(map_read_invocation(error)),
    }
}

fn invalid_message() -> TransportError {
    TransportError::Invalid("native message lookup evidence does not match the request".into())
}

fn message_channel(
    peer: Peer,
    input: tl::enums::InputPeer,
) -> Result<Option<tl::enums::InputChannel>, TransportError> {
    if !matches_peer(&input, peer) {
        return Err(invalid_message());
    }
    use tl::enums::InputPeer;
    Ok(match input {
        InputPeer::Channel(v) => Some(
            tl::types::InputChannel {
                channel_id: v.channel_id,
                access_hash: v.access_hash,
            }
            .into(),
        ),
        InputPeer::ChannelFromMessage(v) => Some(
            tl::types::InputChannelFromMessage {
                channel_id: v.channel_id,
                peer: v.peer,
                msg_id: v.msg_id,
            }
            .into(),
        ),
        _ => None,
    })
}

fn message_in_response(
    reply: tl::enums::messages::Messages,
    peer: Peer,
    id: MessageId,
) -> Result<Option<tl::enums::Message>, TransportError> {
    use tl::enums::{Message, messages::Messages};
    let mut messages = match reply {
        Messages::Messages(v) => v.messages,
        Messages::Slice(v) => v.messages,
        Messages::ChannelMessages(v) => v.messages,
        Messages::NotModified(_) => return Err(invalid_message()),
    };
    let matches_peer = |raw: &tl::enums::Peer| super::updates::peer(raw) == peer;
    match messages.as_slice() {
        [] => Ok(None),
        [Message::Empty(v)] if v.id == id.0 && v.peer_id.as_ref().is_none_or(matches_peer) => {
            Ok(None)
        }
        [Message::Message(v)] if v.id == id.0 && matches_peer(&v.peer_id) => Ok(messages.pop()),
        [Message::Service(v)] if v.id == id.0 && matches_peer(&v.peer_id) => Ok(messages.pop()),
        _ => Err(invalid_message()),
    }
}

pub(crate) async fn mutate<T>(
    call: impl std::future::Future<Output = Result<T, TransportError>>,
    cancel: &CancellationToken,
) -> Result<T, TransportError> {
    if cancel.is_cancelled() {
        return Err(TransportError::Retryable(
            "native mutation cancelled before dispatch".into(),
        ));
    }
    tokio::select! {biased;
        _=cancel.cancelled()=>Err(TransportError::Uncertain("native mutation cancelled during dispatch".into())),
        result=call=>result,
    }
}
