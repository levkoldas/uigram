//! Durable recovery of native callback destinations missing topic metadata.

use super::{GrammersTransport, io, topic, updates, validation::peer_id};
use crate::{
    event::{Envelope, Event, QueryId, RawFormat, ScopeError, ScopeResolver},
    model::{BotId, MessageId, Peer, RemoteMessage, Scope, Target, UserId},
    store::{NativeCallbackBinding as Binding, Record, Store, StoreError},
    time::before_deadline,
    transport::{RawResponse, TransportError},
};
use async_trait::async_trait;
use grammers_client::tl::{self, Identifiable, Serializable};
use sha2::{Digest, Sha256};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const MAX_RECORD_BYTES: usize = 4 * MAX_MESSAGE_BYTES + 65536;
const MAX_UPDATE_BYTES: usize = 16 * 1024 * 1024;

fn invalid() -> TransportError {
    TransportError::Invalid("invalid native callback routing identity or message evidence".into())
}
fn corrupt() -> StoreError {
    StoreError::Corrupt("invalid native callback routing record".into())
}

/// Reads only. A missing/deleted message is `None`; outages and flood waits are
/// errors. Implementations must not retry or turn a failed read into absence.
#[async_trait]
pub trait Lookup: Send + Sync {
    fn bot(&self) -> BotId;
    async fn message(
        &self,
        peer: Peer,
        id: MessageId,
        cancel: &CancellationToken,
    ) -> Result<Option<tl::enums::Message>, TransportError>;
}

#[async_trait]
impl Lookup for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot()
    }
    async fn message(
        &self,
        peer: Peer,
        id: MessageId,
        cancel: &CancellationToken,
    ) -> Result<Option<tl::enums::Message>, TransportError> {
        if peer_id(peer).is_none() || id.0 <= 0 {
            return Err(invalid());
        }
        let _permit = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(TransportError::Retryable("callback lookup cancelled".into())),
            permit = self.permits.acquire() => permit.map_err(|_| invalid())?,
        };
        let input = io::resolve(self.resolver.as_ref(), peer, cancel).await?;
        io::read(io::get_message(&self.client, peer, input, id), cancel).await
    }
}

/// Parse exact message identity before using its routing metadata. Empty messages
/// cannot establish either a topic or the absence of one.
pub fn context(
    expected_peer: Peer,
    expected_id: MessageId,
    message: &tl::enums::Message,
) -> Result<Option<Target>, TransportError> {
    let (id, peer, saved, reply, created_topic) = match message {
        tl::enums::Message::Message(m) => (
            m.id,
            &m.peer_id,
            m.saved_peer_id.as_ref(),
            m.reply_to.as_ref(),
            false,
        ),
        tl::enums::Message::Service(m) => (
            m.id,
            &m.peer_id,
            m.saved_peer_id.as_ref(),
            m.reply_to.as_ref(),
            matches!(m.action, tl::enums::MessageAction::TopicCreate(_)),
        ),
        tl::enums::Message::Empty(m) => {
            if m.id != expected_id.0
                || expected_id.0 <= 0
                || expected_peer.bare_id() <= 0
                || m.peer_id
                    .as_ref()
                    .is_some_and(|p| updates::peer(p) != expected_peer)
            {
                return Err(invalid());
            }
            return Ok(None);
        }
    };
    if id != expected_id.0
        || id <= 0
        || updates::peer(peer) != expected_peer
        || expected_peer.bare_id() <= 0
    {
        return Err(invalid());
    }
    let native_topic = topic::incoming(expected_peer, saved)?;
    let thread = if created_topic && native_topic.is_none() {
        Some(expected_id)
    } else {
        topic::thread(expected_peer, reply, native_topic).map_err(|_| invalid())?
    };
    if thread.is_some_and(|id| id.0 <= 0) {
        return Err(invalid());
    }
    Ok(Some(Target::Chat {
        peer: expected_peer,
        thread,
        business_connection: None,
        direct_topic: None,
        native_topic,
    }))
}

#[derive(Debug, Clone, Default)]
pub enum MissingMessage {
    /// Return NotFound and leave the batch unacknowledged. The application must
    /// handle this condition or select a dedicated quarantine scope.
    #[default]
    Error,
    /// Persist this final scope, bypassing the application resolver. Its handler
    /// can answer an unavailable callback without attempting a screen mutation.
    Quarantine(Box<Scope>),
}

#[derive(Debug, Clone)]
pub struct Config {
    /// One bound for storage, lookup, application routing and the final CAS.
    pub timeout: Duration,
    pub missing: MissingMessage,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(10),
            missing: MissingMessage::Error,
        }
    }
}

/// Inspection evidence. `source` is independent of application scope remapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub query: i64,
    pub scope: Scope,
    pub source: Option<Target>,
    pub message: Option<RawResponse>,
}

struct Request {
    query: i64,
    peer: Peer,
    id: MessageId,
    digest: [u8; 32],
}

fn request(envelope: &Envelope) -> Result<Option<Request>, TransportError> {
    let Event::Callback {
        query_id: QueryId::Mtproto(query),
        message,
        data,
        game,
    } = &envelope.event
    else {
        return Ok(None);
    };
    if *query == 0 {
        return Err(invalid());
    }
    let raw = envelope.raw.as_ref().ok_or_else(invalid)?;
    if raw.bytes.len() > MAX_UPDATE_BYTES {
        return Err(invalid());
    }
    let tl::enums::Updates::Updates(raw) = updates::decode_raw(raw)? else {
        return Err(invalid());
    };
    let Ok([update]) = <[_; 1]>::try_from(raw.updates) else {
        return Err(invalid());
    };
    let tl::enums::Update::BotCallbackQuery(value) = &update else {
        // Inline, business and ephemeral callbacks have their own context. This
        // resolver only enriches ordinary callbacks lacking a nested message.
        // Reuse the normalizer to verify that this is in fact such a callback,
        // rather than trusting a caller's mismatched Event/Raw pair.
        let batch = super::connection::UpdateBatch {
            nonce: uuid::Uuid::nil(),
            updates: vec![(
                update,
                grammers_session::updates::State {
                    date: raw.date,
                    seq: raw.seq,
                    message_box: None,
                },
            )],
            users: raw.users,
            chats: raw.chats,
        };
        let normalized = updates::Normalizer::new(
            Scope::private(envelope.scope.bot, UserId(envelope.scope.bot.0)),
            envelope.scope.viewport.clone(),
            crate::event::Ownership::Shared,
        )?
        .normalize(&batch, 0, envelope.received_at_ms)?;
        if normalized.id != envelope.id
            || normalized.actor != envelope.actor
            || normalized.event != envelope.event
            || normalized.scope.target != envelope.scope.target
        {
            return Err(invalid());
        }
        return Ok(None);
    };
    let peer = updates::peer(&value.peer);
    let id = MessageId(value.msg_id);
    let constructor = tl::types::UpdateBotCallbackQuery::CONSTRUCTOR_ID;
    let expected = Target::Chat {
        peer,
        thread: None,
        business_connection: None,
        direct_topic: None,
        native_topic: None,
    };
    if *query != value.query_id
        || envelope.actor != Some(UserId(value.user_id))
        || value.user_id <= 0
        || peer.bare_id() <= 0
        || id.0 <= 0
        || message.as_ref() != Some(&RemoteMessage::Chat(id))
        || data.as_ref() != value.data.as_deref().unwrap_or_default()
        || game != &value.game_short_name
        || envelope.scope.target != expected
        || !crate::codec::matches_format(
            format_args!("mt:q:{constructor:x}:{query}"),
            &envelope.id.0,
        )
    {
        return Err(invalid());
    }
    let mut digest = Sha256::new();
    // The persisted digest includes the boxed update constructor, but not
    // the surrounding Updates frame or peer context.
    update.serialize(&mut |chunk: &[u8]| digest.update(chunk));
    Ok(Some(Request {
        query: *query,
        peer,
        id,
        digest: digest.finalize().into(),
    }))
}

fn partition(bot: BotId, query: i64) -> Scope {
    Scope {
        bot,
        // Keep this storage key stable so an incompatible record is found and rejected.
        target: Target::Inline {
            id: format!("uigram:native-callback:v1:{query}"),
        },
        owner: None,
        viewport: "__uigram_callback".into(),
    }
}

impl Binding {
    fn validate(&self, bot: BotId, query: i64) -> Result<(), StoreError> {
        if self.bot != bot
            || self.query != query
            || self.scope.bot != bot
            || self.scope.validate().is_err()
            || self.peer.bare_id() <= 0
            || self.id.0 <= 0
        {
            return Err(corrupt());
        }
        match (&self.source, &self.message) {
            (None, None) => {}
            (Some(source), Some(raw)) => {
                if !matches!(
                    source,
                    Target::Chat { peer, thread, business_connection: None, direct_topic: None, .. }
                    if *peer == self.peer && thread.is_none_or(|id| id.0 > 0)
                ) || source.validate_topics().is_err()
                    || !(4..=MAX_MESSAGE_BYTES).contains(&raw.bytes.len())
                {
                    return Err(corrupt());
                }
                let RawFormat::Mtproto { layer } = raw.format else {
                    return Err(corrupt());
                };
                if layer == 0 {
                    return Err(corrupt());
                }
                // The normalized source and final scope are the durable routing
                // contract. Keep older-layer wire evidence opaque on SDK upgrades.
                if layer == tl::LAYER as u32 {
                    let message = io::decode_canonical(&raw.bytes).map_err(|_| corrupt())?;
                    if context(self.peer, self.id, &message)
                        .map_err(|_| corrupt())?
                        .as_ref()
                        != Some(source)
                    {
                        return Err(corrupt());
                    }
                }
            }
            _ => return Err(corrupt()),
        }
        Ok(())
    }

    fn into_snapshot(self) -> Snapshot {
        Snapshot {
            query: self.query,
            scope: self.scope,
            source: self.source,
            message: self.message,
        }
    }
    fn matches(&self, request: &Request) -> Result<(), StoreError> {
        if self.query != request.query
            || self.peer != request.peer
            || self.id != request.id
            || self.digest != request.digest
        {
            return Err(StoreError::Conflict);
        }
        Ok(())
    }
}

/// Opt into this resolver through `Connection::run_routed` or `ingest_next_routed`. The lookup
/// transport, persistent store and application resolver must belong to one bot.
pub struct Resolver {
    store: Arc<dyn Store>,
    lookup: Arc<dyn Lookup>,
    application: Option<Arc<dyn ScopeResolver>>,
    config: Config,
    cancel: CancellationToken,
}
impl Resolver {
    pub fn new(
        store: Arc<dyn Store>,
        lookup: Arc<dyn Lookup>,
        config: Config,
    ) -> Result<Self, ScopeError> {
        if lookup.bot().0 <= 0
            || config.timeout.is_zero()
            || Instant::now().checked_add(config.timeout).is_none()
        {
            return Err(invalid().into());
        }
        if let MissingMessage::Quarantine(scope) = &config.missing
            && (scope.bot != lookup.bot() || scope.validate().is_err())
        {
            return Err(invalid().into());
        }
        Ok(Self {
            store,
            lookup,
            application: None,
            config,
            cancel: CancellationToken::new(),
        })
    }
    /// Runs after enrichment and only before the first stored decision. It should
    /// be a pure mapping; concurrent candidates may run before one CAS wins.
    pub fn with_scope_resolver(mut self, application: Arc<dyn ScopeResolver>) -> Self {
        self.application = Some(application);
        self
    }
    pub fn with_cancellation_token(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }
    async fn guarded<T, F: Future<Output = Result<T, ScopeError>>>(
        &self,
        cancel: &CancellationToken,
        work: impl FnOnce(Instant) -> F,
    ) -> Result<T, ScopeError> {
        let deadline = Instant::now()
            .checked_add(self.config.timeout)
            .ok_or_else(invalid)?;
        let value = tokio::select! { biased;
            _ = self.cancel.cancelled() => return Err(ScopeError::Cancelled),
            _ = cancel.cancelled() => return Err(ScopeError::Cancelled),
            result = before_deadline(deadline, work(deadline)) => result.ok_or(ScopeError::TimedOut)??,
        };
        // Preserve definite errors above, but don't use a successful result
        // that arrived in the same poll that crossed the cutoff.
        self.check(cancel, deadline)?;
        Ok(value)
    }

    fn check(&self, cancel: &CancellationToken, deadline: Instant) -> Result<(), ScopeError> {
        if self.cancel.is_cancelled() || cancel.is_cancelled() {
            Err(ScopeError::Cancelled)
        } else if Instant::now() >= deadline {
            Err(ScopeError::TimedOut)
        } else {
            Ok(())
        }
    }

    async fn load(
        &self,
        partition: &Scope,
        query: i64,
        cancel: &CancellationToken,
        deadline: Instant,
    ) -> Result<Option<Binding>, ScopeError> {
        let record = self.store.load_state(partition).await?;
        self.check(cancel, deadline)?;
        let Some(mut record) = record else {
            return Ok(None);
        };
        let binding = *record.state.native_callback.take().ok_or_else(corrupt)?;
        binding.validate(self.lookup.bot(), query)?;
        Ok(Some(binding))
    }
    pub async fn inspect(
        &self,
        query: i64,
        cancel: &CancellationToken,
    ) -> Result<Option<Snapshot>, ScopeError> {
        if query == 0 {
            return Err(invalid().into());
        }
        self.guarded(cancel, |deadline| async move {
            let partition = partition(self.lookup.bot(), query);
            Ok(self
                .load(&partition, query, cancel, deadline)
                .await?
                .map(Binding::into_snapshot))
        })
        .await
    }
    /// Resolve a replacement scope, or keep the normalized scope with `None`.
    pub async fn resolve_cancellable(
        &self,
        envelope: &Envelope,
        cancel: &CancellationToken,
    ) -> Result<Option<Scope>, ScopeError> {
        self.guarded(cancel, |deadline| {
            self.resolve_inner(envelope, cancel, deadline)
        })
        .await
    }
    async fn resolve_inner(
        &self,
        envelope: &Envelope,
        cancel: &CancellationToken,
        deadline: Instant,
    ) -> Result<Option<Scope>, ScopeError> {
        if envelope.scope.bot != self.lookup.bot() || envelope.validate_scope().is_err() {
            return Err(invalid().into());
        }
        let request = request(envelope)?;
        self.check(cancel, deadline)?;
        let Some(request) = request else {
            if let Some(application) = &self.application
                && let Some(scope) = application.resolve(envelope).await?
            {
                self.validate_scope(&scope)?;
                return Ok(Some(scope));
            }
            return Ok(None);
        };
        let partition = partition(self.lookup.bot(), request.query);
        if let Some(binding) = self
            .load(&partition, request.query, cancel, deadline)
            .await?
        {
            binding.matches(&request)?;
            return Ok(Some(binding.scope));
        }
        let message = self
            .lookup
            .message(request.peer, request.id, cancel)
            .await?;
        self.check(cancel, deadline)?;
        let source = message
            .as_ref()
            .map(|m| context(request.peer, request.id, m))
            .transpose()?
            .flatten();
        let (scope, message) = if let Some(target) = &source {
            let raw = RawResponse {
                format: RawFormat::Mtproto {
                    layer: tl::LAYER as u32,
                },
                bytes: io::encoded(message.as_ref().ok_or_else(invalid)?, MAX_MESSAGE_BYTES)?,
            };
            let scope = if let Some(application) = &self.application {
                let mut enriched = envelope.clone();
                enriched.scope.target = target.clone();
                self.check(cancel, deadline)?;
                application
                    .resolve(&enriched)
                    .await?
                    .unwrap_or(enriched.scope)
            } else {
                Scope {
                    target: target.clone(),
                    viewport: envelope.scope.viewport.clone(),
                    ..envelope.scope
                }
            };
            (scope, Some(raw))
        } else {
            match &self.config.missing {
                MissingMessage::Error => return Err(TransportError::NotFound.into()),
                MissingMessage::Quarantine(scope) => ((**scope).clone(), None),
            }
        };
        self.validate_scope(&scope)?;
        self.check(cancel, deadline)?;
        let binding = Binding {
            bot: self.lookup.bot(),
            query: request.query,
            peer: request.peer,
            id: request.id,
            digest: request.digest,
            scope,
            source,
            message,
        };
        binding.validate(self.lookup.bot(), request.query)?;
        // Keep the exact serialized cap without allocating a second copy of
        // the route record and reparsing its retained message bytes.
        crate::codec::check_size(&binding, MAX_RECORD_BYTES).map_err(|_| StoreError::Capacity)?;
        let mut record = Record::default();
        record.state.native_callback = Some(Box::new(binding));
        // Validation and encoding above run synchronously. Recheck before
        // proposing the durable route even if no intervening await yielded.
        self.check(cancel, deadline)?;
        if self
            .store
            .compare_exchange(&partition, None, &record, None)
            .await?
        {
            return Ok(record
                .state
                .native_callback
                .take()
                .map(|binding| binding.scope));
        }
        self.check(cancel, deadline)?;
        // Another worker's frozen decision wins, even if its application mapping
        // or fetched message differs. Never admit our losing candidate's scope.
        let winner = self
            .load(&partition, request.query, cancel, deadline)
            .await?
            .ok_or(StoreError::Conflict)?;
        winner.matches(&request)?;
        Ok(Some(winner.scope))
    }
    fn validate_scope(&self, scope: &Scope) -> Result<(), TransportError> {
        if scope.bot != self.lookup.bot() || scope.validate().is_err() {
            Err(invalid())
        } else {
            Ok(())
        }
    }
}
#[async_trait]
impl ScopeResolver for Resolver {
    async fn resolve(&self, envelope: &Envelope) -> Result<Option<Scope>, ScopeError> {
        self.resolve_cancellable(envelope, &self.cancel).await
    }
}
