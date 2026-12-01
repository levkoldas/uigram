//! Grammers integration, using the published crate and its generated TL schema.
//! Raw domain calls remain available through [`GrammersTransport::client`].

use crate::{
    model::*,
    plan::{ActionBatch, ActionRef, EditKind},
    rate::Deadline,
    receipt::{MAX_INLINE_TL_BYTES, qualify_native_inline_id},
    store::OperationId,
    text::{Entity, EntityKind, Text},
    transport::*,
};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use grammers_client::{
    Client, InvocationError,
    sender::{SenderPoolFatHandle, SenderPoolHandle},
    tl,
};
use grammers_session::{Session, types::PeerRef};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tl::Serializable;

pub mod administration;
pub mod album;
pub mod boost;
mod business;
pub mod business_control;
pub mod business_photo;
pub mod callback;
mod callback_query;
pub mod callback_reply;
pub mod checklist;
pub mod command_menu;
pub mod connection;
pub mod download;
pub mod draft;
pub mod ephemeral;
pub mod forum;
pub mod forwarding;
pub mod game;
pub mod gift;
pub mod gift_control;
pub mod guest;
pub mod inline;
pub mod invoice;
mod io;
mod keyboard;
pub mod location;
pub mod managed;
pub mod mapping;
pub mod media;
pub mod mini_app;
mod paid_media;
pub mod payment;
pub mod poll;
pub mod profile_account;
mod profile_appearance;
pub mod profile_audio;
pub mod profile_bot;
pub mod profile_emoji_status;
pub mod profile_photo;
pub mod profile_theme;
pub mod quota;
pub mod reaction;
mod receipts;
pub mod received_media;
mod receiver;
pub mod references;
pub mod render_rpc;
pub mod rich;
#[cfg(feature = "redb")]
pub mod session;
pub mod stars;
pub mod stars_transfer;
pub mod sticker;
pub mod story;
pub mod suggested_post;
pub mod topic;
pub mod updates;
mod validation;
pub mod verification;
pub mod wallet;
pub mod widget;

pub use grammers_client;
pub const LAYER: i32 = tl::LAYER;

#[async_trait]
pub trait PeerResolver: Send + Sync + 'static {
    async fn resolve(&self, peer: Peer) -> Result<tl::enums::InputPeer, TransportError>;
}

pub struct SessionResolver<S>(pub Arc<S>);

#[async_trait]
impl<S: Session> PeerResolver for SessionResolver<S>
where
    S::Error: std::error::Error + Send + Sync + 'static,
{
    async fn resolve(&self, peer: Peer) -> Result<tl::enums::InputPeer, TransportError> {
        let id = validation::peer_id(peer)
            .ok_or_else(|| TransportError::Invalid("invalid peer ID".into()))?;
        let entry = self.0.peer(id).await.map_err(|error| {
            validation::session_transport_error(&error, "could not read the native peer cache")
        })?;
        // Session::peer_ref's default binds the requested ID to whatever
        // access hash the cache returned, so check the underlying row first.
        let auth = validation::cached_peer_auth(id, entry)
            .map_err(|error| TransportError::Invalid(error.to_string()))?;
        // Use ambient authority only when there is no cached access hash.
        Ok(PeerRef {
            id,
            auth: auth.unwrap_or_default(),
        }
        .into())
    }
}

pub struct GrammersTransport {
    bot: BotId,
    client: Client,
    sender: SenderPoolHandle,
    resolver: Arc<dyn PeerResolver>,
    logins: keyboard::Logins,
    business: business::Connections,
    permits: tokio::sync::Semaphore,
    ack_permits: tokio::sync::Semaphore,
    ack_rate: crate::rate::RateController,
    widget_quota: Arc<crate::widget::quota::Controller>,
    outbound_quota: Option<Arc<crate::quota::Controller>>,
    references: references::Cache,
    reference_source: Arc<dyn references::Refresher>,
    upload_progress: Option<crate::transfer::upload::UploadProgress>,
    render_rpc: Option<Arc<dyn render_rpc::RenderRpc>>,
    clock: crate::time::Clock,
}

// The generated business wrapper owns its query; this proxy borrows the
// prepared request while forwarding the same TL constructor and return type.
struct BorrowedCall<'a, R>(&'a R);

impl<R: Serializable> Serializable for BorrowedCall<'_, R> {
    fn serialize(&self, sink: &mut impl FnMut(&[u8])) {
        self.0.serialize(sink);
    }
}

impl<R: tl::RemoteCall> tl::RemoteCall for BorrowedCall<'_, R> {
    type Return = R::Return;
}

enum ScopedCall<'a, R> {
    Ordinary(&'a R),
    Business(tl::functions::InvokeWithBusinessConnection<BorrowedCall<'a, R>>),
}

impl<R: tl::RemoteCall> Serializable for ScopedCall<'_, R> {
    fn serialize(&self, sink: &mut impl FnMut(&[u8])) {
        match self {
            Self::Ordinary(request) => request.serialize(sink),
            Self::Business(request) => request.serialize(sink),
        }
    }
}

impl<R: tl::RemoteCall> tl::RemoteCall for ScopedCall<'_, R> {
    type Return = R::Return;
}

impl GrammersTransport {
    /// Use a sender pool configured with `NoRetries`; Uigram owns retry timing.
    /// The client and native file reads use this same pool.
    pub fn new(bot: BotId, pool: SenderPoolFatHandle, resolver: Arc<dyn PeerResolver>) -> Self {
        let sender = pool.thin.clone();
        let client = Client::new(pool);
        let logins = keyboard::Logins::new(client.clone());
        let business = business::Connections::new(client.clone());
        let reference_source = Arc::new(references::MessageSource {
            bot,
            client: client.clone(),
            peers: resolver.clone(),
        });
        Self {
            bot,
            client,
            sender,
            resolver,
            logins,
            business,
            permits: tokio::sync::Semaphore::new(32),
            ack_permits: tokio::sync::Semaphore::new(4),
            ack_rate: crate::rate::RateController::default(),
            widget_quota: Arc::new(crate::widget::quota::Controller::default()),
            outbound_quota: None,
            references: references::Cache::default(),
            reference_source,
            upload_progress: None,
            render_rpc: None,
            clock: crate::time::Clock::new(),
        }
    }
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Override rendering RPC execution, for controlled gateways or offline fixtures.
    /// See [`render_rpc`] for the exact scope and error/size contracts.
    pub fn with_render_rpc(mut self, rpc: Arc<dyn render_rpc::RenderRpc>) -> Self {
        self.render_rpc = Some(rpc);
        self
    }

    /// Enable shared outbound admission. Configure every adapter for this bot
    /// with the same policy/backend. Raw client calls remain application-owned.
    pub fn with_outbound_quota(mut self, quota: Arc<crate::quota::Controller>) -> Self {
        self.outbound_quota = Some(quota);
        self
    }
    pub fn bot(&self) -> BotId {
        self.bot
    }

    /// Share this controller between transports, or use a persistent controller
    /// with the same backend namespace in every worker editing shared widgets.
    pub fn with_widget_quota(mut self, quota: Arc<crate::widget::quota::Controller>) -> Self {
        self.widget_quota = quota;
        self
    }

    pub fn with_reference_cache(mut self, cache: references::Cache) -> Self {
        self.references = cache;
        self
    }
    /// Supply origin-aware refresh for stories, sticker sets, business media, etc.
    pub fn with_reference_source(mut self, source: Arc<dyn references::Refresher>) -> Self {
        self.reference_source = source;
        self
    }
    pub fn reference_cache(&self) -> &references::Cache {
        &self.references
    }

    /// Subscribe before sending to observe bounded source-read, upload and
    /// enclosing-request completion snapshots. This never installs callbacks.
    pub fn with_upload_progress(
        mut self,
        progress: crate::transfer::upload::UploadProgress,
    ) -> Self {
        self.upload_progress = Some(progress);
        self
    }

    fn upload_batch(&self, operation: Option<OperationId>) -> crate::transfer::upload::Batch {
        crate::transfer::upload::Batch::new(
            self.upload_progress.as_ref(),
            self.bot,
            crate::receipt::Protocol::Native,
            operation,
        )
    }

    async fn invoke_media<R>(
        &self,
        scope: &Scope,
        content: Option<&Content>,
        request: R,
    ) -> Result<R::Return, TransportError>
    where
        R: tl::RemoteCall + references::Request + Send + Sync + 'static,
    {
        self.references
            .execute(
                self.bot,
                references::media_sources(content.into_iter().flat_map(Content::media_items)),
                request,
                self.reference_source.as_ref(),
                references::Scoped(self, scope),
            )
            .await
    }

    /// Feed every business connection update here, including disabled connections.
    /// The built-in connection pump does this automatically. Custom update loops
    /// must preserve Telegram's update order; cached rights are not polled.
    /// Observed updates supersede older lookups and replaced IDs. Cache admission
    /// is bounded and can return a retryable error if every entry is active.
    /// Malformed metadata returns an invalid-input error and, when its connection
    /// ID is valid, replaces cached permissions so they cannot remain usable.
    pub fn observe_business(
        &self,
        connection: tl::types::BotBusinessConnection,
    ) -> Result<(), TransportError> {
        self.business.observe(connection)
    }

    async fn invoke<R: tl::RemoteCall + Send + Sync + 'static>(
        &self,
        scope: &Scope,
        request: R,
    ) -> Result<R::Return, TransportError> {
        self.invoke_as(scope, business::Need::Reply, &request).await
    }

    async fn invoke_as<R: tl::RemoteCall + Send + Sync + 'static>(
        &self,
        scope: &Scope,
        need: business::Need,
        request: &R,
    ) -> Result<R::Return, TransportError> {
        let (connection, request) = self.scoped_call(scope, need, request).await?;
        self.invoke_scoped(connection.as_ref(), &request).await
    }

    async fn invoke_scoped<R: tl::RemoteCall + Send + Sync>(
        &self,
        connection: Option<&business::Snapshot>,
        request: &ScopedCall<'_, R>,
    ) -> Result<R::Return, TransportError> {
        let dc = connection.map(|value| value.dc_id);
        if let Some(connection) = connection
            && self.render_rpc.is_none()
        {
            return io::invoke_exact(&self.client, request, dc, |error| {
                self.business.dispatch_error(connection, error)
            })
            .await;
        }
        self.invoke_render_rpc(dc, request).await
    }

    async fn invoke_as_wire<const LIMIT: usize, R: tl::RemoteCall + Send + Sync + 'static>(
        &self,
        scope: &Scope,
        request: &R,
    ) -> Result<Option<bytes::Bytes>, TransportError> {
        let (connection, request) = self
            .scoped_call(scope, business::Need::Reply, request)
            .await?;
        let dc = connection.as_ref().map(|value| value.dc_id);
        if let Some(rpc) = &self.render_rpc {
            let request = io::encoded(&request, render_rpc::MAX_WIRE_BYTES)?;
            let response = rpc.invoke(dc, request).await?;
            let within_bound =
                response.len() <= LIMIT && response.len() <= render_rpc::MAX_WIRE_BYTES;
            Ok(within_bound.then_some(response))
        } else {
            io::invoke_wire_with_error::<LIMIT, _>(&self.client, &request, dc, |error| {
                if let Some(connection) = &connection {
                    self.business.dispatch_error(connection, error)
                } else {
                    map_error(error)
                }
            })
            .await
        }
    }

    async fn scoped_call<'a, R: tl::RemoteCall + Send + Sync + 'static>(
        &self,
        scope: &Scope,
        need: business::Need,
        request: &'a R,
    ) -> Result<(Option<business::Snapshot>, ScopedCall<'a, R>), TransportError> {
        // Admit the original generated request before wrapping it: quota
        // classification uses its concrete type.
        if let Some(id) = business::id(scope) {
            let mut connection = self.authorized_business_connection(scope, id, need).await?;
            if self.admit(request, Some(id), None).await? {
                // Quota storage can yield while a newer business update
                // replaces the observed rights or data center.
                connection = self.authorized_business_connection(scope, id, need).await?;
            }
            let wrapper = tl::functions::InvokeWithBusinessConnection {
                connection_id: id.into(),
                query: BorrowedCall(request),
            };
            Ok((Some(connection), ScopedCall::Business(wrapper)))
        } else {
            self.admit(request, None, None).await?;
            Ok((None, ScopedCall::Ordinary(request)))
        }
    }

    async fn peer(&self, scope: &Scope) -> Result<tl::enums::InputPeer, TransportError> {
        match scope.target {
            Target::Chat { peer, .. } => {
                let resolved = self.resolver.resolve(peer).await?;
                if !mapping::matches_peer(&resolved, peer) {
                    return Err(TransportError::Invalid(
                        "resolved a different destination peer".into(),
                    ));
                }
                Ok(resolved)
            }
            _ => Err(TransportError::Unsupported(
                "target is not an ordinary chat".into(),
            )),
        }
    }

    async fn entities(&self, text: &Text) -> Result<Vec<tl::enums::MessageEntity>, TransportError> {
        let users = self.resolve_entity_users(&text.entities).await?;
        mapping::entities(text, &users)
    }

    async fn resolve_entity_users(
        &self,
        entities: &[Entity],
    ) -> Result<BTreeMap<UserId, tl::enums::InputUser>, TransportError> {
        let mut users = BTreeMap::new();
        for entity in entities {
            if let EntityKind::Mention { user } = entity.kind
                && let std::collections::btree_map::Entry::Vacant(entry) = users.entry(user)
            {
                let peer = self.resolver.resolve(Peer::User(user.0)).await?;
                entry.insert(mapping::input_user(peer, user)?);
            }
        }
        Ok(users)
    }

    async fn send_context(
        &self,
        scope: &Scope,
        options: &SendOptions,
    ) -> Result<mapping::SendContext, TransportError> {
        let peer = self.peer(scope).await?;
        let foreign = options
            .reply
            .as_ref()
            .and_then(|r| r.chat)
            .filter(|p| !matches!(scope.target, Target::Chat { peer, .. } if peer == *p));
        let reply_peer = match foreign {
            Some(peer) => Some(self.resolver.resolve(peer).await?),
            None => None,
        };
        let topic_peer = match scope.target.native_topic() {
            Some(user) => Some(
                self.resolver
                    .resolve(Peer::User(user.0))
                    .await
                    .map_err(io::read_error)?,
            ),
            None => None,
        };
        let context =
            mapping::send_context_with_topic(scope, options, peer, reply_peer, topic_peer)?;
        match options.native.send_as {
            Some(peer) => {
                context.with_send_as(self.resolver.resolve(peer).await.map_err(io::read_error)?)
            }
            None => Ok(context),
        }
    }
}

/// Encodes a native inline identifier with an explicit transport tag.
pub fn encode_inline_id(id: &tl::enums::InputBotInlineMessageId) -> String {
    let mut bytes = [0; MAX_INLINE_TL_BYTES];
    let mut tail = bytes.as_mut_slice();
    id.serialize(&mut |chunk| {
        std::io::Write::write_all(&mut tail, chunk).expect("fixed-size native inline identifier");
    });
    let len = MAX_INLINE_TL_BYTES - tail.len();
    qualify_native_inline_id(&bytes[..len])
}

pub fn decode_inline_id(id: &str) -> Result<tl::enums::InputBotInlineMessageId, TransportError> {
    let value = id
        .strip_prefix(crate::receipt::Protocol::Native.inline_prefix())
        .ok_or_else(|| TransportError::Invalid("not a native MTProto inline identifier".into()))?;
    let max_len = base64::encoded_len(MAX_INLINE_TL_BYTES, false).expect("bounded inline length");
    if value.len() > max_len {
        return Err(TransportError::Invalid(
            "inline identifier exceeds native length".into(),
        ));
    }
    let mut bytes = [0; MAX_INLINE_TL_BYTES];
    let len = URL_SAFE_NO_PAD
        .decode_slice(value, &mut bytes)
        .map_err(|_| TransportError::Invalid("invalid inline identifier encoding".into()))?;
    io::decode_canonical(&bytes[..len]).map_err(|error| match error {
        io::CanonicalDecodeError::Malformed => {
            TransportError::Invalid("invalid inline identifier".into())
        }
        io::CanonicalDecodeError::Noncanonical => {
            TransportError::Invalid("inline identifier contains trailing data".into())
        }
    })
}

pub fn map_error(error: InvocationError) -> TransportError {
    match error {
        InvocationError::Rpc(error) => match error.name.as_str() {
            "FLOOD_WAIT"
            | "FLOOD_PREMIUM_WAIT"
            | "SLOWMODE_WAIT"
            | "STORY_SEND_FLOOD_WEEKLY"
            | "STORY_SEND_FLOOD_MONTHLY" => error
                .value
                .map(|s| TransportError::FloodWait(Deadline::after(Duration::from_secs(s.into()))))
                .unwrap_or_else(|| TransportError::Forbidden(error.name.clone())),
            "MESSAGE_NOT_MODIFIED" | "STORY_NOT_MODIFIED" => TransportError::NotModified,
            "MESSAGE_ID_INVALID" => TransportError::NotFound,
            _ if error.code == 400 && error.name.starts_with("FILE_REFERENCE_") => {
                TransportError::Invalid(references::restore_name(error.name, error.value))
            }
            "FILEREF_UPGRADE_NEEDED"
                if matches!(error.code, 400 | 406) && error.value.is_none() =>
            {
                TransportError::Invalid(error.name)
            }
            "RANDOM_ID_DUPLICATE" => TransportError::Uncertain(
                "send ID already accepted; remote message needs reconciliation".into(),
            ),
            _ if error.code == 401 || error.code == 403 => TransportError::Forbidden(error.name),
            // Server errors can occur after a side effect. Preserve uncertainty.
            _ if error.code >= 500 => TransportError::Uncertain(error.name),
            _ if error.name.starts_with("FILE_REFERENCE_")
                || error.name == "FILEREF_UPGRADE_NEEDED" =>
            {
                TransportError::Uncertain(
                    "unexpected status or selector for file-reference rejection".into(),
                )
            }
            _ => TransportError::Invalid(error.name),
        },
        InvocationError::InvalidDc => TransportError::Invalid("unknown data center".into()),
        InvocationError::Authentication(_) => {
            TransportError::Retryable("authentication key negotiation failed".into())
        }
        _ => TransportError::Uncertain("connection, session, or response failure".into()),
    }
}

fn updates_ref(result: &tl::enums::Updates) -> &[tl::enums::Update] {
    match result {
        tl::enums::Updates::Updates(u) => &u.updates,
        tl::enums::Updates::Combined(u) => &u.updates,
        tl::enums::Updates::UpdateShort(u) => std::slice::from_ref(&u.update),
        _ => &[],
    }
}

fn sent_id(result: &tl::enums::Updates, random_id: i64) -> Result<RemoteMessage, TransportError> {
    let uncertain = || {
        TransportError::Uncertain(
            "Telegram response did not map the persisted random ID unambiguously".into(),
        )
    };
    let id = if let tl::enums::Updates::UpdateShortSentMessage(message) = result {
        (message.out && message.id > 0).then_some(message.id)
    } else {
        let mut id = None;
        for update in updates_ref(result) {
            if let tl::enums::Update::MessageId(mapping) = update
                && mapping.random_id == random_id
            {
                if mapping.id <= 0 || id.is_some_and(|previous| previous != mapping.id) {
                    return Err(uncertain());
                }
                id = Some(mapping.id);
            }
        }
        id
    };
    id.map(|id| RemoteMessage::Chat(MessageId(id)))
        .ok_or_else(uncertain)
}

#[async_trait]
impl Transport for GrammersTransport {
    fn media_protocol(&self) -> Option<crate::receipt::Protocol> {
        Some(crate::receipt::Protocol::Native)
    }
    fn is_reuse_rejection(&self, error: &TransportError) -> bool {
        references::is_reuse_rejection(error)
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            replay_safe_sends: self
                .render_rpc
                .as_ref()
                .is_none_or(|rpc| rpc.replay_safe_sends()),
        }
    }

    fn validate(&self, scope: &Scope, actions: ActionBatch<'_>) -> Result<(), TransportError> {
        if matches!(scope.target, Target::Guest { .. } | Target::Callback { .. })
            && !actions.is_empty()
        {
            return Err(TransportError::Unsupported(
                "query contexts require their dedicated answer operation".into(),
            ));
        }
        if matches!(
            scope.target,
            Target::Chat {
                direct_topic: Some(_),
                ..
            }
        ) {
            return Err(TransportError::Unsupported(
                "HTTP topic IDs cannot address native monoforums; use a native topic user".into(),
            ));
        }
        if scope.bot != self.bot {
            return Err(TransportError::Invalid(
                "scope belongs to another bot".into(),
            ));
        }
        scope
            .validate()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        business::validate_scope(scope)?;
        if let Target::Inline { id } = &scope.target {
            decode_inline_id(id)?;
        }
        for action in actions.iter() {
            match action {
                ActionRef::Send { message }
                | ActionRef::Edit { message, .. }
                | ActionRef::Adopt { message, .. } => {
                    message
                        .validate()
                        .map_err(|e| TransportError::Invalid(e.to_string()))?;
                    let sets_media = action.media_message().is_some();
                    if sets_media {
                        self.references
                            .validate_media(self.bot, message.content.media_items())?;
                    }
                    message
                        .content
                        .validate_dates_at(crate::text::unix_now())
                        .map_err(|e| TransportError::Invalid(e.to_string()))?;
                    message
                        .validate_context(scope)
                        .and_then(|_| message.options.validate_dates_at(crate::text::unix_now()))
                        .map_err(|e| TransportError::Invalid(e.to_string()))?;
                    if let Some(terms) = &message.options.suggested_post {
                        terms.validate_protocol_context(scope, crate::receipt::Protocol::Native)?;
                    }
                    keyboard::validate(&message.keyboard)?;
                    if matches!(action, ActionRef::Edit { .. }) && !message.keyboard.is_inline() {
                        return Err(TransportError::Unsupported(
                            "reply keyboards require a new message".into(),
                        ));
                    }
                    if let Some(reply) = &message.options.reply {
                        reply.validate_native_flags()?;
                    }
                    if message.options.ephemeral.is_some() {
                        if matches!(action, ActionRef::Send { .. }) {
                            ephemeral::validate(scope, message)?;
                        } else {
                            ephemeral::validate_existing(
                                scope,
                                message,
                                matches!(
                                    action,
                                    ActionRef::Edit {
                                        kind: EditKind::Text,
                                        ..
                                    }
                                ),
                            )?;
                        }
                    }
                    if sets_media && let Content::Media { media, .. } = &message.content {
                        media::validate(self.bot, media)?;
                    }
                    if let Content::Geo(value) = &message.content {
                        value.validate_native()?;
                        match action {
                            ActionRef::Send { .. } => value.validate_send(),
                            ActionRef::Edit {
                                kind: EditKind::Media,
                                ..
                            } => value.validate_edit(),
                            ActionRef::Edit {
                                kind: EditKind::Keyboard,
                                ..
                            }
                            | ActionRef::Adopt { .. } => value.validate(),
                            _ => {
                                return Err(TransportError::Invalid(
                                    "invalid location edit kind".into(),
                                ));
                            }
                        }
                        .map_err(|e| TransportError::Invalid(e.to_string()))?;
                    }
                    if let Content::Venue(value) = &message.content {
                        media::venue(value)?;
                    }
                    if let Content::Game(value) = &message.content {
                        game::input(value)?;
                        if matches!(action, ActionRef::Edit { kind, .. } if kind != EditKind::Keyboard)
                        {
                            return Err(TransportError::Unsupported(
                                "game screens support keyboard edits only".into(),
                            ));
                        }
                    }
                    if let Content::Widget(value) = &message.content {
                        match action {
                            ActionRef::Edit { remote, kind, .. }
                                if crate::widget::is_state_edit(kind) =>
                            {
                                crate::widget::render_command(
                                    scope,
                                    remote,
                                    message,
                                    kind,
                                    crate::receipt::Protocol::Native,
                                )?;
                            }
                            ActionRef::Edit { kind, .. }
                                if !matches!(kind, EditKind::Caption | EditKind::Keyboard) =>
                            {
                                return Err(TransportError::Unsupported(
                                    "widget code cannot be replaced in place".into(),
                                ));
                            }
                            _ => {
                                widget::input(self.bot, value)?;
                            }
                        }
                    }
                    if let Content::Checklist(value) = &message.content {
                        checklist::input(value)?;
                        if matches!(action, ActionRef::Edit { kind, .. } if !matches!(kind, EditKind::Media | EditKind::Keyboard))
                        {
                            return Err(TransportError::Unsupported(
                                "checklists support definition or inline-keyboard edits".into(),
                            ));
                        }
                    }
                    if let Content::PaidMedia(value) = &message.content {
                        if sets_media {
                            paid_media::validate(self.bot, value)?;
                        }
                        if matches!(action, ActionRef::Edit { kind, .. } if !matches!(kind, EditKind::Caption | EditKind::Keyboard))
                        {
                            return Err(TransportError::Unsupported(
                                "paid-media terms cannot be edited".into(),
                            ));
                        }
                    }
                    if let Content::Invoice(value) = &message.content {
                        value.validate_protocol(crate::receipt::Protocol::Native)?;
                    }
                    if sets_media && let Content::Rich(content) = &message.content {
                        rich::validate(scope, content, false)?;
                    }
                    if sets_media && let Content::Poll(content) = &message.content {
                        poll::validate(scope, content)?;
                        if matches!(action, ActionRef::Send { .. }) {
                            content
                                .validate_send_at(crate::text::unix_now())
                                .map_err(|e| TransportError::Invalid(e.to_string()))?;
                        }
                    }
                }
                ActionRef::Delete { .. } => {}
            }
            if matches!(scope.target, Target::Inline { .. })
                && matches!(action, ActionRef::Send { .. } | ActionRef::Delete { .. })
            {
                return Err(TransportError::Unsupported(
                    "inline messages support edits only".into(),
                ));
            }
            if let ActionRef::Edit { remote, .. }
            | ActionRef::Delete { remote, .. }
            | ActionRef::Adopt { remote, .. } = action
            {
                match (&scope.target, remote) {
                    (Target::Chat { .. }, RemoteMessage::Chat(id)) if id.0 > 0 => {}
                    (Target::Chat { .. }, RemoteMessage::Ephemeral { .. }) => {
                        ephemeral::remote(scope, remote)?;
                    }
                    (Target::Inline { id }, RemoteMessage::Inline(remote)) if id == remote => {}
                    _ => {
                        return Err(TransportError::Invalid(
                            "message reference does not match target".into(),
                        ));
                    }
                }
                if let ActionRef::Edit { message, .. } | ActionRef::Adopt { message, .. } = action {
                    match (&message.options.ephemeral, remote) {
                        (Some(options), RemoteMessage::Ephemeral { receiver, .. })
                            if options.receiver == *receiver => {}
                        (None, RemoteMessage::Chat(_) | RemoteMessage::Inline(_)) => {}
                        _ => {
                            return Err(TransportError::Invalid(
                                "message options and remote identity disagree".into(),
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn preflight(
        &self,
        scope: &Scope,
        actions: ActionBatch<'_>,
    ) -> Result<(), TransportError> {
        self.validate(scope, actions)?;
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| TransportError::Retryable("adapter closed".into()))?;
        media::preflight(actions).await?;
        validation::peers(self.resolver.as_ref(), scope, actions).await?;
        self.logins.preflight(actions).await?;
        self.business_preflight(scope, actions).await
    }

    async fn send(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<RemoteMessage, TransportError> {
        Ok(self
            .send_with_receipt(scope, operation, message)
            .await?
            .remote)
    }
    async fn send_with_receipt(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<crate::receipt::SendReceipt, TransportError> {
        self.validate(scope, ActionBatch::single(ActionRef::Send { message }))?;
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| TransportError::Retryable("adapter closed".into()))?;
        let business = self.business_check(scope, business::Need::Reply).await?;
        let context = self
            .send_context(scope, &message.options)
            .await?
            .with_keyboard(self.logins.markup(&message.keyboard).await?);
        if message.options.ephemeral.is_some() {
            return self
                .send_ephemeral(scope, operation, message, context)
                .await;
        }
        let mut uploaded = BTreeMap::new();
        let mut progress = self.upload_batch(Some(operation));
        let mut paid_ids = None;
        let result = match &message.content {
            Content::PaidMedia(paid) => {
                let prepared = self.paid_media_input(scope, paid, &mut progress).await?;
                paid_ids = Some(prepared.ids);
                self.invoke_media(
                    scope,
                    Some(&message.content),
                    mapping::send_media(
                        scope,
                        operation,
                        message,
                        context,
                        prepared.input.into(),
                        self.entities(&paid.caption).await?,
                    )?,
                )
                .await?
            }
            Content::Poll(poll) => {
                let input = self.poll_input(scope, poll, &mut progress).await?;
                self.invoke_media(
                    scope,
                    Some(&message.content),
                    mapping::send_media(
                        scope,
                        operation,
                        message,
                        context,
                        input,
                        self.entities(&poll.description).await?,
                    )?,
                )
                .await?
            }
            Content::Rich(content) => {
                let (input, references) = self
                    .rich_input_with_references(scope, content, &mut progress)
                    .await?;
                uploaded = references;
                self.invoke_media(
                    scope,
                    Some(&message.content),
                    mapping::send_rich(scope, operation, message, context, input)?,
                )
                .await?
            }
            Content::Text { text, .. } => {
                let entities = self.entities(text).await?;
                if let Some(media) = mapping::preview_media(&message.content)? {
                    self.invoke(
                        scope,
                        mapping::send_media(scope, operation, message, context, media, entities)?,
                    )
                    .await?
                } else {
                    self.invoke(
                        scope,
                        mapping::send_text(scope, operation, message, context, entities)?,
                    )
                    .await?
                }
            }
            content => {
                let input = self
                    .input_media(scope, content, &mut progress, Default::default())
                    .await?;
                let entities = match content {
                    Content::Widget(value) => self.entities(&value.caption).await?,
                    Content::Media { caption, .. } => self.entities(caption).await?,
                    _ => Vec::new(),
                };
                self.invoke_media(
                    scope,
                    Some(content),
                    mapping::send_media(scope, operation, message, context, input, entities)?,
                )
                .await?
            }
        };
        let remote = if let Some(connection) = business {
            business::confirmed(scope, connection.user_id, &result, None)?
        } else {
            sent_id(&result, operation.random_id())?
        };
        topic::confirmed(scope, &remote, &result)?;
        if let Some(terms) = &message.options.suggested_post {
            suggested_post::confirmed(scope, &remote, terms, &result)?;
        }
        let poll = if matches!(message.content, Content::Poll(_)) {
            Some(poll::confirmed(scope, &remote, &result)?)
        } else {
            None
        };
        if let Content::Game(value) = &message.content {
            game::confirmed(scope, &remote, value, &result)?;
        }
        if let Content::Checklist(value) = &message.content {
            checklist::confirmed(scope, &remote, value, &result)?;
        }
        if let Content::Invoice(value) = &message.content {
            invoice::confirmed(scope, &remote, value, &result)?;
        }
        if let Content::Geo(value) = &message.content {
            location::confirmed(scope, &remote, value, &result)?;
        }
        let widget = match &message.content {
            Content::Widget(value) => widget::confirmed(scope, &remote, value, &result)?,
            _ => None,
        };
        let mut media = match &message.content {
            Content::PaidMedia(paid) => {
                let confirmed = paid_media::confirmed(
                    scope,
                    &remote,
                    paid,
                    &paid_ids.expect("paid media was prepared before dispatch"),
                    &result,
                )?;
                receipts::paid(scope, &remote, paid, confirmed)
            }
            _ => receipts::extract(scope, &remote, message, &result),
        };
        media.extend(receipts::rich(scope, &remote, uploaded));
        progress.succeeded();
        Ok(crate::receipt::SendReceipt {
            widget,
            poll,
            remote,
            media,
        })
    }

    async fn edit(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<(), TransportError> {
        self.edit_with_receipt(scope, remote, message, kind)
            .await
            .map(|_| ())
    }
    async fn edit_with_receipt(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<Vec<crate::receipt::MediaReceipt>, TransportError> {
        let action = ActionRef::Edit {
            remote,
            message,
            kind,
        };
        self.validate(scope, ActionBatch::single(action))?;
        if crate::widget::is_state_edit(kind) {
            let command = crate::widget::render_command(
                scope,
                remote,
                message,
                kind,
                crate::receipt::Protocol::Native,
            )?;
            crate::operation::Transport::execute(
                self,
                &command,
                &tokio_util::sync::CancellationToken::new(),
            )
            .await?;
            return Ok(Vec::new());
        }
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| TransportError::Retryable("adapter closed".into()))?;
        let business = self.business_check(scope, business::Need::Reply).await?;
        let keyboard = self.logins.markup(&message.keyboard).await?;
        let ephemeral_peers = if let RemoteMessage::Ephemeral { receiver, .. } = remote {
            let user = self.resolver.resolve(Peer::User(receiver.0)).await?;
            mapping::input_user(user.clone(), *receiver)?;
            Some((self.peer(scope).await?, user))
        } else {
            None
        };
        let entities = if kind != EditKind::Keyboard
            && let (Some(text), _, _) = mapping::text_and_flags(&message.content)
        {
            self.entities(text).await?
        } else {
            Vec::new()
        };
        let mut uploaded = BTreeMap::new();
        let mut progress = self.upload_batch(None);
        let rich_message = if kind == EditKind::Text
            && let Content::Rich(content) = &message.content
        {
            let (input, references) = self
                .rich_input_with_references(scope, content, &mut progress)
                .await?;
            uploaded = references;
            Some(input)
        } else {
            None
        };
        let media = if kind == EditKind::Media {
            Some(
                self.input_media(scope, &message.content, &mut progress, Default::default())
                    .await?,
            )
        } else {
            None
        };
        let payload = mapping::edit_payload_with_keyboard(
            message,
            kind,
            entities,
            media,
            rich_message,
            keyboard,
        )?;
        let mut receipts = Vec::new();
        let media_content = action.media_message().map(|message| &message.content);
        match remote {
            RemoteMessage::Chat(id) => {
                let result = self
                    .invoke_media(
                        scope,
                        media_content,
                        payload.chat(self.peer(scope).await?, *id),
                    )
                    .await?;
                if let Some(connection) = &business {
                    business::confirmed(scope, connection.user_id, &result, Some(*id))?;
                }
                topic::confirmed(scope, remote, &result)?;
                if kind == EditKind::Media {
                    if let Content::Geo(value) = &message.content {
                        location::confirmed(scope, remote, value, &result)?;
                    }
                    if let Content::Checklist(value) = &message.content {
                        checklist::confirmed(scope, remote, value, &result)?;
                    }
                    receipts.extend(receipts::extract(scope, remote, message, &result));
                }
            }
            RemoteMessage::Inline(id) => {
                let id = decode_inline_id(id)?;
                let dc = match &id {
                    tl::enums::InputBotInlineMessageId::Id(id) => id.dc_id,
                    tl::enums::InputBotInlineMessageId::Id64(id) => id.dc_id,
                };
                let request = payload.inline(id);
                let accepted = self
                    .references
                    .execute(
                        self.bot,
                        references::media_sources(
                            media_content.into_iter().flat_map(Content::media_items),
                        ),
                        request,
                        self.reference_source.as_ref(),
                        references::Inline(self, dc),
                    )
                    .await?;
                if !accepted {
                    return Err(TransportError::Uncertain(
                        "Telegram did not confirm inline edit".into(),
                    ));
                }
            }
            RemoteMessage::Ephemeral { .. } => {
                let (peer, receiver) = ephemeral_peers.expect("resolved ephemeral peers");
                let request = ephemeral::edit(scope, remote, message, peer, receiver, payload)?;
                let result = self.invoke_media(scope, media_content, request).await?;
                if kind == EditKind::Media {
                    receipts.extend(receipts::extract(scope, remote, message, &result));
                }
            }
        }
        receipts.extend(receipts::rich(scope, remote, uploaded));
        progress.succeeded();
        Ok(receipts)
    }

    async fn delete(&self, scope: &Scope, remote: &RemoteMessage) -> Result<(), TransportError> {
        self.validate(
            scope,
            ActionBatch::single(ActionRef::Delete {
                remote,
                key: "direct",
            }),
        )?;
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| TransportError::Retryable("adapter closed".into()))?;
        self.business_check(scope, business::Need::Delete).await?;
        if let RemoteMessage::Ephemeral { receiver, .. } = remote {
            let user = self.resolver.resolve(Peer::User(receiver.0)).await?;
            let request = ephemeral::delete(scope, remote, self.peer(scope).await?, user)?;
            if !self
                .invoke_as(scope, business::Need::Delete, &request)
                .await?
            {
                return Err(TransportError::Uncertain(
                    "Telegram did not confirm ephemeral deletion".into(),
                ));
            }
            return Ok(());
        }
        let RemoteMessage::Chat(id) = remote else {
            return Err(TransportError::Unsupported(
                "only ordinary chat messages can be deleted here".into(),
            ));
        };
        let channel = match self.peer(scope).await? {
            tl::enums::InputPeer::Channel(channel) => Some(
                tl::types::InputChannel {
                    channel_id: channel.channel_id,
                    access_hash: channel.access_hash,
                }
                .into(),
            ),
            tl::enums::InputPeer::ChannelFromMessage(channel) => Some(
                tl::types::InputChannelFromMessage {
                    peer: channel.peer,
                    msg_id: channel.msg_id,
                    channel_id: channel.channel_id,
                }
                .into(),
            ),
            _ => None,
        };
        if let Some(channel) = channel {
            self.invoke_as(
                scope,
                business::Need::Delete,
                &tl::functions::channels::DeleteMessages {
                    channel,
                    id: vec![id.0],
                },
            )
            .await?;
        } else {
            self.invoke_as(
                scope,
                business::Need::Delete,
                &tl::functions::messages::DeleteMessages {
                    revoke: true,
                    id: vec![id.0],
                },
            )
            .await?;
        }
        Ok(())
    }
}
