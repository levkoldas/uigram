//! Verify and resolve signed callback data before building a fenced transition.

use std::collections::{BTreeMap, btree_map::Entry};
use tokio::time::Instant;

use crate::{
    callback_query::{DataCallback, EvidenceError, data_callback},
    engine::{Engine, EngineError, Transition},
    event::{Envelope, QueryId},
    model::{RemoteMessage, Target, UserId},
    receipt::Protocol,
    runtime::Context,
    security::{CallbackClaims, CallbackCodec, VerificationError},
    store::{ScopeSnapshot, State},
};

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CallbackRouteError {
    #[error("callback route already registered: {0}")]
    Conflict(u16),
    #[error("event is not a data callback")]
    NotDataCallback,
    #[error("callback has invalid or missing actor, source, query or scope context")]
    InvalidContext,
    #[error(transparent)]
    Verification(#[from] VerificationError),
    #[error("authenticated callback route is not registered: {0}")]
    UnknownRoute(u16),
}

struct CallbackInput<'a> {
    actor: UserId,
    query_id: &'a QueryId,
    message: &'a RemoteMessage,
    data: &'a [u8],
}

impl<'a> CallbackInput<'a> {
    fn read(envelope: &'a Envelope) -> Result<Self, CallbackRouteError> {
        let DataCallback {
            query_id,
            message,
            data,
        } = data_callback(envelope).map_err(|error| match error {
            EvidenceError::NotDataCallback => CallbackRouteError::NotDataCallback,
            EvidenceError::InvalidContext => CallbackRouteError::InvalidContext,
        })?;
        let actor = envelope
            .actor
            .filter(|actor| actor.0 > 0)
            .ok_or(CallbackRouteError::InvalidContext)?;
        let message = message.ok_or(CallbackRouteError::InvalidContext)?;
        let valid_message = match (&envelope.scope.target, message) {
            (Target::Chat { .. }, RemoteMessage::Chat(id)) => id.0 > 0,
            (Target::Chat { .. }, RemoteMessage::Ephemeral { id, receiver }) => {
                id.0 > 0 && *receiver == actor
            }
            (Target::Inline { id }, RemoteMessage::Inline(source)) if id == source => {
                match query_id {
                    QueryId::Mtproto(_) => Protocol::Native.inline_id_payload(source).is_some(),
                    QueryId::BotApi(_) => Protocol::BotApi.inline_id_payload(source).is_some(),
                }
            }
            _ => false,
        };
        if !valid_message {
            return Err(CallbackRouteError::InvalidContext);
        }
        Ok(Self {
            actor,
            query_id,
            message,
            data,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CallbackTransitionError {
    #[error(transparent)]
    Route(#[from] CallbackRouteError),
    #[error(transparent)]
    Engine(#[from] EngineError),
}

/// Typed application destinations. Route IDs are part of the callback protocol:
/// retain their meanings across deployments while issued tokens remain valid.
pub struct Callbacks<T> {
    routes: BTreeMap<u16, T>,
}

impl<T> Default for Callbacks<T> {
    fn default() -> Self {
        Self {
            routes: BTreeMap::new(),
        }
    }
}

/// A destination resolved only after context and token verification. Authenticity
/// is not application authorization or a one-time-use guarantee. Pass the claims'
/// generation to the engine when committing an effect to close the read/write race.
pub struct CallbackMatch<'a, T> {
    target: &'a T,
    claims: CallbackClaims,
    actor: UserId,
    query_id: &'a QueryId,
    message: &'a RemoteMessage,
}

impl<T> CallbackMatch<'_, T> {
    pub fn target(&self) -> &T {
        self.target
    }

    pub fn claims(&self) -> CallbackClaims {
        self.claims
    }

    pub fn actor(&self) -> UserId {
        self.actor
    }

    /// The received query identity, for an explicit application query response.
    pub fn query_id(&self) -> &QueryId {
        self.query_id
    }

    pub fn message(&self) -> &RemoteMessage {
        self.message
    }
}

// Do not expose application destinations, arguments, actor/query IDs or tokens.
impl<T> std::fmt::Debug for CallbackMatch<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallbackMatch")
            .field("route", &self.claims.route)
            .field("generation", &self.claims.generation)
            .finish_non_exhaustive()
    }
}

impl<T> Callbacks<T> {
    /// Resolve an already authenticated inline offer. Offered tokens are not
    /// bound to a posted message or screen generation; authorize initialization
    /// separately and replace them with ordinary scope-bound callbacks afterwards.
    pub fn resolve_inline_offer(
        &self,
        callback: &crate::inline::callbacks::Callback,
    ) -> Result<&T, CallbackRouteError> {
        let route = callback.action().route;
        self.routes
            .get(&route)
            .ok_or(CallbackRouteError::UnknownRoute(route))
    }
    /// A conflict preserves the original target. All u16 IDs, including zero,
    /// are available to the application; no numeric range is implicitly reserved.
    pub fn register(&mut self, route: u16, target: T) -> Result<(), CallbackRouteError> {
        match self.routes.entry(route) {
            Entry::Vacant(entry) => {
                entry.insert(target);
                Ok(())
            }
            Entry::Occupied(_) => Err(CallbackRouteError::Conflict(route)),
        }
    }

    /// Build and commit a signed callback effect using one application snapshot.
    /// The builder runs only after a bounded snapshot read verifies the
    /// claimed event. It must enforce application authorization and only build
    /// intent; it may run even if the token or fence expires before commit.
    /// A fresh intent write cannot start after the token expires. A committed
    /// callback resumes its original effects under the current runtime fence
    /// without authenticating the old token or invoking `build`.
    /// This method does not acknowledge the callback query.
    pub async fn transition(
        &self,
        codec: &CallbackCodec,
        engine: &Engine,
        context: &Context,
        build: impl FnOnce(&ScopeSnapshot, CallbackMatch<'_, T>) -> Result<Transition, EngineError>,
    ) -> Result<State, CallbackTransitionError> {
        let cancel = &context.cancel;
        let envelope = &context.envelope;
        let budget = engine
            .storage_budget("callback snapshot timed out")
            .map_err(EngineError::from)?;
        let snapshot = budget
            .read_cancellable(
                engine.repository().load_snapshot(&envelope.scope),
                cancel,
                || EngineError::Cancelled,
            )
            .await?;
        let record = snapshot.view();
        record
            .handoff
            .require_available(&envelope.scope)
            .map_err(EngineError::from)?;
        let clock = engine.clock();
        let now = clock.now();
        let entry = record
            .inbox
            .require_fence(context.fence, now)
            .map_err(EngineError::from)?;
        let claimed = &entry.envelope;
        if claimed.scope != envelope.scope
            || claimed.id != envelope.id
            || claimed.actor != envelope.actor
            || claimed.event != envelope.event
        {
            return Err(CallbackRouteError::InvalidContext.into());
        }
        let input = CallbackInput::read(claimed)?;
        let (transition, generation, cutoff) =
            if snapshot.state().applied_events.contains(&claimed.id) {
                (Transition::default(), None, None)
            } else {
                let matched = self.resolve_input(
                    codec,
                    claimed,
                    input,
                    snapshot.state().generation,
                    now / 1_000,
                )?;
                let claims = matched.claims();
                let cutoff = clock
                    .instant_at_ms(u64::from(claims.expires_at) * 1_000)
                    .ok_or(CallbackRouteError::Verification(VerificationError::Invalid))?;
                if cancel.is_cancelled() {
                    return Err(EngineError::Cancelled.into());
                }
                if Instant::now() >= cutoff {
                    return Err(CallbackRouteError::Verification(VerificationError::Expired).into());
                }
                (
                    build(&snapshot, matched)?,
                    Some(claims.generation),
                    Some(cutoff),
                )
            };
        engine
            .transition_from_before(
                snapshot,
                context.bind(transition),
                generation,
                cutoff,
                cancel,
            )
            .await
            .map_err(|error| match error {
                EngineError::ProposalExpired => {
                    CallbackRouteError::Verification(VerificationError::Expired).into()
                }
                other => other.into(),
            })
    }

    /// Resolve a normalized, scope-resolved event. `generation` is the current
    /// persisted screen generation; `now_secs` is current Unix time, not the event's
    /// received timestamp. The supplied codec controls key rotation.
    /// Inline sources must use an adapter-qualified ID matching the query protocol.
    pub fn resolve_event<'a>(
        &'a self,
        codec: &CallbackCodec,
        envelope: &'a Envelope,
        generation: u64,
        now_secs: u64,
    ) -> Result<CallbackMatch<'a, T>, CallbackRouteError> {
        self.resolve_input(
            codec,
            envelope,
            CallbackInput::read(envelope)?,
            generation,
            now_secs,
        )
    }

    fn resolve_input<'a>(
        &'a self,
        codec: &CallbackCodec,
        envelope: &Envelope,
        CallbackInput {
            actor,
            query_id,
            message,
            data,
        }: CallbackInput<'a>,
        generation: u64,
        now_secs: u64,
    ) -> Result<CallbackMatch<'a, T>, CallbackRouteError> {
        let claims = codec.verify_bytes(data, &envelope.scope, actor, generation, now_secs)?;
        // Never expose a destination or route-existence result for an unauthenticated token.
        let target = self
            .routes
            .get(&claims.route)
            .ok_or(CallbackRouteError::UnknownRoute(claims.route))?;
        Ok(CallbackMatch {
            target,
            claims,
            actor,
            query_id,
            message,
        })
    }
}
