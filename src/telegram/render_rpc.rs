//! Optional execution boundary for the renderer's TL calls.
//!
//! [`RenderRpc`] receives one serialized request and returns one serialized result
//! at the published Grammers schema layer. The adapter retains validation, quota
//! admission, business wrapping, reference renewal and receipt parsing. A caller
//! must not retry internally: the reference cache and engine own retry decisions.
//!
//! This hook covers renderer sends/edits/deletes (including inline and ephemeral
//! messages), album sends, callback replies and acknowledgements, inline answers
//! and preparation, poll closure, live draft previews, and media conversion
//! calls. It does not replace authentication, sessions,
//! update ingestion, file transfers, default source-message refetching,
//! keyboard lookups, or other domain-specific RPCs. Supply a custom reference
//! refresher when an offline fixture exercises expired references. The default
//! path uses the published Grammers client and its configured sender pool.
//! Both paths require a complete typed response; a usable prefix does not confirm a call.
//!
//! Override implementations must enforce their own IO bounds and cancellation
//! semantics. Return [`TransportError::Uncertain`] whenever a dispatched mutation
//! may have succeeded without a usable reply. Definite RPC rejections must retain
//! their mapped error classification. Raw bytes may contain credentials or user
//! content; implementations must not log them by default.

use async_trait::async_trait;
use bytes::Bytes;
use grammers_client::tl::{self, Deserializable};

use super::GrammersTransport;
use crate::transport::TransportError;

/// Bounds on the optional execution boundary; ordinary SDK invocation is unaffected.
pub const MAX_WIRE_BYTES: usize = 16 * 1024 * 1024;

#[async_trait]
pub trait RenderRpc: Send + Sync + 'static {
    /// Opt in only when repeating the same native random ID cannot create a
    /// second send. The screen engine holds uncertain sends for evidence by
    /// default. Album and callback-reply journals always require explicit
    /// resolution of uncertain sends, independent of this setting.
    fn replay_safe_sends(&self) -> bool {
        false
    }

    /// `None` selects the client's home DC; `Some` comes from a validated business
    /// connection or inline-message identifier.
    /// The request includes its TL constructor; a business invocation includes
    /// its connection wrapper. Return the result constructor expected by that call.
    async fn invoke(&self, dc: Option<i32>, request: Bytes) -> Result<Bytes, TransportError>;
}

async fn invoke_override(
    rpc: &dyn RenderRpc,
    dc: Option<i32>,
    request: &impl tl::Serializable,
) -> Result<Bytes, TransportError> {
    let request = super::io::encoded(request, MAX_WIRE_BYTES)?;
    let response = rpc.invoke(dc, request).await?;
    if response.len() > MAX_WIRE_BYTES {
        return Err(TransportError::Uncertain(
            "render RPC response exceeds bound".into(),
        ));
    }
    Ok(response)
}

impl GrammersTransport {
    pub(super) async fn invoke_render_rpc<R>(
        &self,
        dc: Option<i32>,
        request: &R,
    ) -> Result<R::Return, TransportError>
    where
        R: tl::RemoteCall + Send + Sync,
    {
        if let Some(rpc) = &self.render_rpc {
            let response = invoke_override(rpc.as_ref(), dc, request).await?;
            let mut cursor = tl::Cursor::from_slice(&response);
            let result = R::Return::deserialize(&mut cursor)
                .map_err(|_| TransportError::Uncertain("invalid render RPC response".into()))?;
            if cursor.pos() != response.len() {
                return Err(TransportError::Uncertain(
                    "trailing render RPC response bytes".into(),
                ));
            }
            Ok(result)
        } else {
            super::io::invoke_exact(&self.client, request, dc, super::map_error).await
        }
    }

    /// For result types that validate their bounded, complete wire body in `from_bytes`.
    pub(super) async fn invoke_render_reply<R, T>(
        &self,
        dc: Option<i32>,
        request: &R,
    ) -> Result<T, TransportError>
    where
        R: tl::RemoteCall + Send + Sync,
        T: tl::Deserializable,
    {
        if let Some(rpc) = &self.render_rpc {
            let response = invoke_override(rpc.as_ref(), dc, request).await?;
            T::from_bytes(&response)
                .map_err(|_| TransportError::Uncertain("invalid render RPC response".into()))
        } else {
            super::io::invoke_reply(&self.client, request, dc)
                .await
                .map_err(super::map_error)
        }
    }
}
