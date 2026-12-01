//! Serializable application events. Unknown Telegram updates remain replayable.
use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::model::{MessageId, Peer, RemoteMessage, Scope, UserId};

mod cards;
pub use cards::{NativeVenueProvider, ReceivedCard};
mod metadata;
pub use metadata::MessageMetadata;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EventId(pub String);

/// HTTP query identifiers are opaque strings; MTProto uses signed 64-bit IDs.
/// JSON encodes an MTProto ID as a number and a Bot API ID as a string.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum QueryId {
    Mtproto(i64),
    BotApi(String),
}
impl QueryId {
    pub(crate) fn valid_http(id: &str) -> bool {
        !id.is_empty() && id.len() <= 4096 && !id.contains('\0')
    }

    pub(crate) fn is_valid(&self) -> bool {
        match self {
            Self::Mtproto(id) => *id != 0,
            Self::BotApi(id) => Self::valid_http(id),
        }
    }

    pub fn as_mtproto(&self) -> Option<i64> {
        match self {
            Self::Mtproto(id) => Some(*id),
            _ => None,
        }
    }
    pub fn as_bot_api(&self) -> Option<&str> {
        match self {
            Self::BotApi(id) => Some(id),
            _ => None,
        }
    }
}
impl From<i64> for QueryId {
    fn from(value: i64) -> Self {
        Self::Mtproto(value)
    }
}
impl From<String> for QueryId {
    fn from(value: String) -> Self {
        Self::BotApi(value)
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Ownership {
    Personal,
    Shared,
}

/// Resolve application viewports, owners and missing callback topic information.
/// Results must be deterministic across redelivery for durable deduplication.
/// Return `Ok(None)` to keep the envelope's current scope, or `Ok(Some(scope))`
/// to replace only its scope. Return an error to stop admission.
#[async_trait::async_trait]
pub trait ScopeResolver: Send + Sync {
    async fn resolve(&self, envelope: &Envelope) -> Result<Option<Scope>, ScopeError>;
}

/// Preserve lookup errors, including the full Telegram flood deadline, through
/// ingestion. Resolution never grants authorization to execute a callback.
#[derive(Debug, thiserror::Error)]
pub enum ScopeError {
    #[error(transparent)]
    Store(#[from] crate::store::StoreError),
    #[error(transparent)]
    Transport(#[from] crate::transport::TransportError),
    #[error("scope resolution cancelled")]
    Cancelled,
    #[error("scope resolution timed out")]
    TimedOut,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Priority {
    Normal,
    Query,
}

/// Payload-free category used for routing and redacted diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub enum EventKind {
    MessagesDeleted,
    WidgetMessage,
    WidgetQuery,
    WidgetDataChanged,
    ForumTopicChanged,
    ForumPinsChanged,
    ChatMigrated,
    CommunityChanged,
    ReactionChanged,
    ReactionCountsChanged,
    ReactionSnapshot,
    BoostChanged,
    MembershipChanged,
    JoinRequest,
    BusinessConnectionChanged,
    BusinessMessagesDeleted,
    ChecklistMessage,
    ChecklistTasksChanged,
    GameMessage,
    GameScoreChanged,
    LocationProximity,
    SuggestedPostChanged,
    GiftChanged,
    WalletTransfer,
    PaidMessageChanged,
    StoryMessage,
    StoryChanged,
    PollMessage,
    PollChanged,
    PollVote,
    PollOptionChanged,
    Message,
    CardMessage,
    InvoiceMessage,
    PaidMediaMessage,
    PaidMediaPurchased,
    ExtendedMediaChanged,
    EphemeralMessage,
    EphemeralObserved,
    Guest,
    GenerationStopped,
    MiniAppData,
    MiniAppWriteAccess,
    KeyboardSelection,
    ManagedBotCreated,
    ManagedBotUpdated,
    Callback,
    InlineQuery,
    ChosenInline,
    Shipping,
    Checkout,
    Payment,
    StarSubscriptionChanged,
    Internal,
    Raw,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Event {
    /// Account/channel-wide native evidence; routing does not supply missing source identity.
    MessagesDeleted {
        deleted: Box<crate::deletion::Messages>,
    },
    WidgetMessage {
        id: MessageId,
        sender: Option<Peer>,
        widget: Box<crate::widget::Received>,
        edited: bool,
        outgoing: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        guest_query: Option<QueryId>,
    },
    WidgetQuery {
        query: Box<crate::widget::Query>,
    },
    WidgetDataChanged {
        change: Box<crate::widget::DataChanged>,
    },
    ForumTopicChanged {
        change: Box<crate::forum::Change>,
    },
    /// Native forum-wide notification; no inferred actor or service message.
    ForumPinsChanged {
        change: Box<crate::forum::pins::Change>,
    },
    ChatMigrated {
        migration: Box<crate::lifecycle::ChatMigration>,
    },
    CommunityChanged {
        change: Box<crate::lifecycle::CommunityChange>,
    },
    ReactionChanged {
        change: Box<crate::reaction::Change>,
    },
    ReactionCountsChanged {
        counts: Box<crate::reaction::Counts>,
    },
    /// Native snapshot with partial visibility, optional reactors and no inferred actor.
    ReactionSnapshot {
        snapshot: Box<crate::reaction::Snapshot>,
    },
    BoostChanged {
        change: Box<crate::boost::Change>,
    },
    MembershipChanged {
        change: Box<crate::administration::MembershipChange>,
    },
    JoinRequest {
        request: Box<crate::administration::JoinRequest>,
    },
    /// Account-wide lifecycle notification. The connected user is not treated as
    /// the actor and no managed conversation is fabricated from the account ID.
    BusinessConnectionChanged {
        connection: Box<crate::business::Connection>,
    },
    BusinessMessagesDeleted {
        deleted: Box<crate::business::DeletedMessages>,
    },
    ChecklistMessage {
        id: MessageId,
        sender: Option<Peer>,
        checklist: Box<crate::checklist::Received>,
        edited: bool,
        outgoing: bool,
    },
    ChecklistTasksChanged {
        /// Service message identity, distinct from the optional checklist parent.
        id: MessageId,
        sender: Option<Peer>,
        change: Box<crate::checklist::Change>,
        edited: bool,
        outgoing: bool,
    },
    StoryMessage {
        id: MessageId,
        sender: Option<Peer>,
        story: Box<crate::story::Shared>,
        edited: bool,
        outgoing: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        guest_query: Option<QueryId>,
    },
    /// Native story lifecycle observation with no inferred conversation or actor.
    StoryChanged {
        story: Box<crate::story::Update>,
    },
    GameMessage {
        id: MessageId,
        sender: Option<Peer>,
        game: Box<crate::game::Received>,
        edited: bool,
        outgoing: bool,
    },
    LocationProximity {
        id: MessageId,
        sender: Option<Peer>,
        alert: crate::location::ProximityAlert,
        edited: bool,
        outgoing: bool,
    },
    GameScoreChanged {
        /// Service message identity, distinct from its optional game parent.
        id: MessageId,
        sender: Option<Peer>,
        change: Box<crate::game::ScoreChanged>,
        edited: bool,
        outgoing: bool,
    },
    /// Paid-message price, refund or fee-waiver notice; never a purchase receipt.
    PaidMessageChanged {
        id: MessageId,
        sender: Option<Peer>,
        change: Box<crate::paid_message::Change>,
        edited: bool,
        outgoing: bool,
    },
    /// TON transfer evidence, independent of payment fulfillment and signing.
    WalletTransfer {
        id: MessageId,
        sender: Option<Peer>,
        transfer: Box<crate::wallet::Transfer>,
        edited: bool,
        outgoing: bool,
    },
    /// Gift service evidence, separate from outbound mutation receipts.
    GiftChanged {
        id: MessageId,
        sender: Option<Peer>,
        change: Box<crate::gift::service::Change>,
        edited: bool,
        outgoing: bool,
    },
    /// Suggested-post lifecycle evidence, separate from a decision RPC receipt.
    SuggestedPostChanged {
        id: MessageId,
        sender: Option<Peer>,
        change: Box<crate::suggested_post::Change>,
        edited: bool,
        outgoing: bool,
    },
    PollMessage {
        id: MessageId,
        sender: Option<Peer>,
        poll: Box<crate::poll::Update>,
        edited: bool,
        outgoing: bool,
    },
    /// Account-wide when no native origin is supplied. The normalizer's explicit
    /// fallback is used; applications may resolve a known poll to their viewport.
    PollChanged {
        poll: Box<crate::poll::Update>,
    },
    PollVote {
        vote: crate::poll::Vote,
    },
    PollOptionChanged {
        /// ID of the service message, distinct from its optional poll parent.
        id: MessageId,
        sender: Option<Peer>,
        change: Box<crate::poll::OptionChange>,
        edited: bool,
        outgoing: bool,
    },
    CardMessage {
        message: RemoteMessage,
        sender: Option<Peer>,
        card: ReceivedCard,
        edited: bool,
        outgoing: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        guest_query: Option<QueryId>,
    },
    /// Published paid content. Its price and media access are not charge evidence.
    PaidMediaMessage {
        id: MessageId,
        sender: Option<Peer>,
        media: Box<crate::paid_media::Received>,
        caption: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caption_entities: Option<Box<crate::text::ReceivedEntities>>,
        edited: bool,
        outgoing: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        guest_query: Option<QueryId>,
    },
    /// Account-wide server notice; neither a conversation nor an authenticated
    /// actor can be inferred from the buyer. Deduplicate by envelope ID.
    PaidMediaPurchased {
        purchase: Box<crate::paid_media::Purchase>,
    },
    /// Native replacement of extended media, also used for legacy invoices.
    /// The update supplies no price, thread, caption or purchase/charge identity.
    ExtendedMediaChanged {
        id: MessageId,
        items: Vec<crate::paid_media::Item>,
    },
    /// Published invoice summary, distinct from a successful/refunded payment.
    InvoiceMessage {
        id: MessageId,
        sender: Option<Peer>,
        invoice: Box<crate::invoice::Received>,
        edited: bool,
        outgoing: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        guest_query: Option<QueryId>,
    },
    Message {
        id: MessageId,
        sender: Option<Peer>,
        text: String,
        /// None means entity observations are unavailable.
        /// Some(empty) means the adapter observed no entities.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entities: Option<Box<crate::text::ReceivedEntities>>,
        edited: bool,
        outgoing: bool,
    },
    Callback {
        query_id: QueryId,
        message: Option<RemoteMessage>,
        data: Bytes,
        game: Option<String>,
    },
    EphemeralMessage {
        id: MessageId,
        receiver: UserId,
        sender: Option<Peer>,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entities: Option<Box<crate::text::ReceivedEntities>>,
        edited: bool,
        outgoing: bool,
    },
    /// Native message with no peer address. The scope is a configured storage
    /// fallback; sender and recipient are observations, not inferred routing.
    EphemeralObserved {
        message: Box<crate::ephemeral::Observed>,
        edited: bool,
    },
    /// The triggering guest message. Exact reply references can enrich separate
    /// message metadata; all references remain raw. Its scope uses `Target::Guest`.
    Guest {
        query_id: QueryId,
        message_id: MessageId,
        sender: Option<Peer>,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entities: Option<Box<crate::text::ReceivedEntities>>,
    },
    GenerationStopped {
        draft_id: i64,
    },
    MiniAppData {
        id: MessageId,
        sender: Option<Peer>,
        data: crate::mini_app::Data,
        edited: bool,
        outgoing: bool,
    },
    MiniAppWriteAccess {
        id: MessageId,
        sender: Option<Peer>,
        access: crate::mini_app::WriteAccess,
        edited: bool,
        outgoing: bool,
    },
    /// A user shared peers through a reply-keyboard request. Shared identities do
    /// not establish that the bot has access to those peers.
    KeyboardSelection {
        id: MessageId,
        request_id: i32,
        peers: Vec<SharedPeer>,
        edited: bool,
        outgoing: bool,
    },
    /// Creation messages do not contain a keyboard request ID. Do not invent one
    /// or infer which pending request completed when multiple requests exist.
    ManagedBotCreated {
        id: MessageId,
        bot: UserId,
        edited: bool,
        outgoing: bool,
    },
    /// Account-wide notice; the owner is a subject, not an authenticated actor.
    ManagedBotUpdated {
        update: crate::managed::Updated,
    },
    InlineQuery {
        query_id: QueryId,
        query: String,
        offset: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        chat_type: Option<crate::inline::ChatType>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        location: Option<crate::inline::Location>,
    },
    ChosenInline {
        result_id: String,
        query: String,
        message: Option<RemoteMessage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        location: Option<crate::inline::Location>,
    },
    Shipping {
        query_id: QueryId,
        payload: Bytes,
        address: ShippingAddress,
    },
    Checkout {
        query_id: QueryId,
        payload: Bytes,
        currency: String,
        total_amount: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        shipping_option_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        order_info: Option<crate::payment::OrderInfo>,
    },
    Payment {
        id: MessageId,
        sender: Option<Peer>,
        payment: Box<crate::payment::Payment>,
        edited: bool,
        outgoing: bool,
    },
    StarSubscriptionChanged {
        change: Box<crate::payment::SubscriptionChange>,
    },
    /// Scheduled work is an internal event, never a fabricated Telegram message.
    Internal {
        name: String,
        #[serde(deserialize_with = "crate::codec::json_value::deserialize")]
        payload: Arc<serde_json::Value>,
    },
    Raw {
        constructor: u32,
    },
    /// A named update without a common event mapping. Its lossless adapter payload
    /// remains in Envelope::raw and can be decoded with that adapter's typed SDK.
    Unmapped {
        name: String,
    },
}

impl Event {
    pub fn kind(&self) -> EventKind {
        match self {
            Self::MessagesDeleted { .. } => EventKind::MessagesDeleted,
            Self::WidgetMessage { .. } => EventKind::WidgetMessage,
            Self::WidgetQuery { .. } => EventKind::WidgetQuery,
            Self::WidgetDataChanged { .. } => EventKind::WidgetDataChanged,
            Self::ChatMigrated { .. } => EventKind::ChatMigrated,
            Self::CommunityChanged { .. } => EventKind::CommunityChanged,
            Self::ForumTopicChanged { .. } => EventKind::ForumTopicChanged,
            Self::ForumPinsChanged { .. } => EventKind::ForumPinsChanged,
            Self::ReactionChanged { .. } => EventKind::ReactionChanged,
            Self::ReactionCountsChanged { .. } => EventKind::ReactionCountsChanged,
            Self::ReactionSnapshot { .. } => EventKind::ReactionSnapshot,
            Self::BoostChanged { .. } => EventKind::BoostChanged,
            Self::MembershipChanged { .. } => EventKind::MembershipChanged,
            Self::JoinRequest { .. } => EventKind::JoinRequest,
            Self::BusinessConnectionChanged { .. } => EventKind::BusinessConnectionChanged,
            Self::BusinessMessagesDeleted { .. } => EventKind::BusinessMessagesDeleted,
            Self::ChecklistMessage { .. } => EventKind::ChecklistMessage,
            Self::ChecklistTasksChanged { .. } => EventKind::ChecklistTasksChanged,
            Self::GameMessage { .. } => EventKind::GameMessage,
            Self::GameScoreChanged { .. } => EventKind::GameScoreChanged,
            Self::LocationProximity { .. } => EventKind::LocationProximity,
            Self::SuggestedPostChanged { .. } => EventKind::SuggestedPostChanged,
            Self::GiftChanged { .. } => EventKind::GiftChanged,
            Self::WalletTransfer { .. } => EventKind::WalletTransfer,
            Self::PaidMessageChanged { .. } => EventKind::PaidMessageChanged,
            Self::StoryMessage { .. } => EventKind::StoryMessage,
            Self::StoryChanged { .. } => EventKind::StoryChanged,
            Self::PollMessage { .. } => EventKind::PollMessage,
            Self::PollChanged { .. } => EventKind::PollChanged,
            Self::PollVote { .. } => EventKind::PollVote,
            Self::PollOptionChanged { .. } => EventKind::PollOptionChanged,
            Self::CardMessage { .. } => EventKind::CardMessage,
            Self::InvoiceMessage { .. } => EventKind::InvoiceMessage,
            Self::PaidMediaMessage { .. } => EventKind::PaidMediaMessage,
            Self::PaidMediaPurchased { .. } => EventKind::PaidMediaPurchased,
            Self::ExtendedMediaChanged { .. } => EventKind::ExtendedMediaChanged,
            Self::Message { .. } => EventKind::Message,
            Self::EphemeralMessage { .. } => EventKind::EphemeralMessage,
            Self::EphemeralObserved { .. } => EventKind::EphemeralObserved,
            Self::Guest { .. } => EventKind::Guest,
            Self::GenerationStopped { .. } => EventKind::GenerationStopped,
            Self::MiniAppData { .. } => EventKind::MiniAppData,
            Self::MiniAppWriteAccess { .. } => EventKind::MiniAppWriteAccess,
            Self::KeyboardSelection { .. } => EventKind::KeyboardSelection,
            Self::ManagedBotCreated { .. } => EventKind::ManagedBotCreated,
            Self::ManagedBotUpdated { .. } => EventKind::ManagedBotUpdated,
            Self::Callback { .. } => EventKind::Callback,
            Self::InlineQuery { .. } => EventKind::InlineQuery,
            Self::ChosenInline { .. } => EventKind::ChosenInline,
            Self::Shipping { .. } => EventKind::Shipping,
            Self::Checkout { .. } => EventKind::Checkout,
            Self::Payment { .. } => EventKind::Payment,
            Self::StarSubscriptionChanged { .. } => EventKind::StarSubscriptionChanged,
            Self::Internal { .. } => EventKind::Internal,
            Self::Raw { .. } | Self::Unmapped { .. } => EventKind::Raw,
        }
    }

    pub fn priority(&self) -> Priority {
        match self {
            Self::JoinRequest { request } if request.query_id.is_some() => Priority::Query,
            Self::Callback { .. }
            | Self::WidgetQuery { .. }
            | Self::GenerationStopped { .. }
            | Self::InlineQuery { .. }
            | Self::Shipping { .. }
            | Self::Checkout { .. } => Priority::Query,
            _ if self.guest_query().is_some() => Priority::Query,
            _ => Priority::Normal,
        }
    }

    pub(crate) fn guest_query(&self) -> Option<(&QueryId, Option<Peer>)> {
        match self {
            Self::Guest {
                query_id, sender, ..
            } => Some((query_id, *sender)),
            Self::WidgetMessage {
                guest_query,
                sender,
                ..
            }
            | Self::StoryMessage {
                guest_query,
                sender,
                ..
            }
            | Self::CardMessage {
                guest_query,
                sender,
                ..
            }
            | Self::PaidMediaMessage {
                guest_query,
                sender,
                ..
            }
            | Self::InvoiceMessage {
                guest_query,
                sender,
                ..
            } => guest_query.as_ref().map(|id| (id, *sender)),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShippingAddress {
    pub country_code: String,
    pub state: String,
    pub city: String,
    pub street_line1: String,
    pub street_line2: String,
    pub post_code: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SharedPeerId {
    User(UserId),
    NativeChat(Peer),
    /// ChatShared omits the chat type. Preserve the HTTP identity without
    /// inventing broadcast/supergroup metadata or an access hash.
    BotApiChat(i64),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedPeer {
    pub id: SharedPeerId,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub title: Option<String>,
    pub username: Option<String>,
    /// Photos and all adapter-specific metadata remain in Envelope::raw.
    pub has_photo: bool,
}

impl SharedPeer {
    pub fn new(id: SharedPeerId) -> Self {
        Self {
            id,
            first_name: None,
            last_name: None,
            title: None,
            username: None,
            has_photo: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RawFormat {
    Mtproto { layer: u32 },
    BotApi,
}

/// Exact HTTP JSON or a canonical native TL envelope containing the complete
/// decoded update and its batch's peer context. Native envelopes are not packet captures.
/// Debug intentionally excludes payload bytes and user-provided text.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct RawUpdate {
    pub format: RawFormat,
    #[serde(serialize_with = "crate::codec::blob::serialize")]
    pub bytes: Bytes,
}

#[derive(Deserialize)]
#[serde(rename = "RawUpdate")]
pub(crate) struct RawUpdateFields<B> {
    format: RawFormat,
    bytes: B,
}

impl<'de> Deserialize<'de> for RawUpdate {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct OwnedBlob(Bytes);

        impl<'de> Deserialize<'de> for OwnedBlob {
            fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
                crate::codec::blob::deserialize(de).map(Self)
            }
        }

        let RawUpdateFields {
            format,
            bytes: OwnedBlob(bytes),
        } = RawUpdateFields::deserialize(de)?;
        Ok(Self { format, bytes })
    }
}

impl std::fmt::Debug for RawUpdate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawUpdate")
            .field("format", &self.format)
            .field("bytes", &self.bytes.len())
            .finish()
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    /// Unique within a scope for the configured deduplication horizon.
    pub id: EventId,
    pub scope: Scope,
    pub actor: Option<UserId>,
    /// Advisory locale supplied for this actor, not authorization evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_language_code: Option<String>,
    pub received_at_ms: u64,
    pub event: Event,
    /// Enriched outer-message observations without changing the event kind.
    /// None means outer-message metadata is unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_metadata: Option<Box<MessageMetadata>>,
    pub raw: Option<RawUpdate>,
}

/// Check the bounded ASCII tag shape, not the IETF language tag registry.
pub(crate) fn valid_actor_language_code(code: &str) -> bool {
    (1..=64).contains(&code.len())
        && code
            .split('-')
            .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_alphanumeric()))
}

impl Envelope {
    /// Check routing invariants after custom scope resolution and again before
    /// dispatching persisted events. Guest events must not be dispatched as
    /// ordinary chats.
    pub fn validate_scope(&self) -> Result<(), crate::model::ValidationError> {
        self.validate_scope_with_deletion_ids().map(drop)
    }

    pub(crate) fn validate_scope_with_deletion_ids(
        &self,
    ) -> Result<Option<crate::deletion::ValidatedIds<'_>>, crate::model::ValidationError> {
        use crate::model::{Target, ValidationError};
        self.scope.validate()?;
        if self.actor_language_code.as_deref().is_some_and(|code| {
            self.actor.is_none_or(|actor| actor.0 <= 0) || !valid_actor_language_code(code)
        }) {
            return Err(ValidationError::ActorLanguageCode);
        }
        if let Event::Message {
            text,
            entities: Some(entities),
            ..
        }
        | Event::EphemeralMessage {
            text,
            entities: Some(entities),
            ..
        }
        | Event::Guest {
            text,
            entities: Some(entities),
            ..
        }
        | Event::PaidMediaMessage {
            caption: text,
            caption_entities: Some(entities),
            ..
        } = &self.event
        {
            entities.validate(text)?;
        }
        let lifecycle = match &self.event {
            Event::ChatMigrated { migration } => {
                migration
                    .validate()
                    .map_err(|_| ValidationError::Lifecycle)?;
                Some(&migration.origin)
            }
            Event::CommunityChanged { change } => {
                change.validate().map_err(|_| ValidationError::Lifecycle)?;
                Some(&change.origin)
            }
            Event::ForumTopicChanged { change } => {
                change.validate().map_err(|_| ValidationError::Lifecycle)?;
                Some(&change.origin)
            }
            _ => None,
        };
        if let Some(origin) = lifecycle {
            self.validate_lifecycle_origin(origin)?;
        }
        if let Some(metadata) = &self.message_metadata {
            let target = lifecycle.map_or(&self.scope.target, |origin| &origin.target);
            metadata.validate_envelope(self, target)?;
        }
        match &self.event {
            Event::InlineQuery {
                location: Some(location),
                ..
            }
            | Event::ChosenInline {
                location: Some(location),
                ..
            } => location
                .validate()
                .map_err(|_| ValidationError::Geo("invalid inline location"))?,
            Event::MessagesDeleted { deleted } => {
                if deleted.bot != self.scope.bot
                    || self.actor.is_some()
                    || self.message_metadata.is_some()
                    || self.raw.as_ref().is_some_and(|raw| {
                        !matches!(raw.format, RawFormat::Mtproto { layer: 1.. })
                            || raw.bytes.is_empty()
                    })
                {
                    return Err(ValidationError::Reply("invalid native deletion envelope"));
                }
                return deleted.validated_ids().map(Some);
            }
            Event::EphemeralObserved { message, .. } => {
                message.validate(self.scope.bot)?;
                if self.actor.is_some()
                    || self.message_metadata.is_some()
                    || self
                        .raw
                        .as_ref()
                        .is_some_and(|v| v.format != message.raw.format)
                {
                    return Err(ValidationError::Reply(
                        "invalid peerless observation envelope",
                    ));
                }
            }
            Event::Callback {
                query_id,
                message,
                data,
                game,
            } if matches!(self.scope.target, Target::Callback { .. }) => {
                if !query_id
                    .as_mtproto()
                    .is_some_and(|id| self.scope.target.matches_peerless_callback(id))
                    || !matches!(message,Some(crate::model::RemoteMessage::Ephemeral {id,receiver}) if id.0>0 && Some(*receiver)==self.actor && receiver.0>0)
                    || self.scope.owner.is_some_and(|v| Some(v) != self.actor)
                    || game.is_some()
                    || data.len() > 65536
                    || self.message_metadata.is_some()
                    || self
                        .raw
                        .as_ref()
                        .is_some_and(|v| !matches!(v.format, RawFormat::Mtproto { layer: 1.. }))
                {
                    return Err(ValidationError::Reply("invalid peerless callback binding"));
                }
            }
            Event::ForumPinsChanged { change } => {
                change.validate()?;
                if self.actor.is_some()
                    || self.message_metadata.is_some()
                    || !matches!(self.scope.target, Target::Chat {
                        peer, thread: None, business_connection: None,
                        direct_topic: None, native_topic: None,
                    } if peer == change.peer)
                    || self.raw.as_ref().is_some_and(|raw| {
                        !matches!(raw.format, RawFormat::Mtproto { layer: 1.. })
                            || raw.bytes.is_empty()
                    })
                {
                    return Err(ValidationError::ForumPins);
                }
            }
            Event::WidgetMessage {
                id,
                sender,
                widget,
                guest_query,
                ..
            } => {
                widget.validate().map_err(|_| ValidationError::Widget)?;
                let actor = match sender {
                    Some(Peer::User(id)) => Some(UserId(*id)),
                    _ => None,
                };
                if id.0 <= 0
                    || sender.is_some_and(|peer| peer.bare_id() <= 0)
                    || self.actor != actor
                    || (guest_query.is_none() && !matches!(self.scope.target, Target::Chat { .. }))
                    || guest_query.as_ref().is_some_and(|q| {
                        !matches!(
                            (q, widget.protocol),
                            (QueryId::Mtproto(_), crate::receipt::Protocol::Native)
                                | (QueryId::BotApi(_), crate::receipt::Protocol::BotApi)
                        )
                    })
                    || self.raw.as_ref().is_some_and(|raw| match raw.format {
                        RawFormat::Mtproto { .. } => {
                            widget.protocol != crate::receipt::Protocol::Native
                        }
                        RawFormat::BotApi => widget.protocol != crate::receipt::Protocol::BotApi,
                    })
                    || self
                        .message_metadata
                        .as_ref()
                        .is_some_and(|m| m.protocol != widget.protocol)
                {
                    return Err(ValidationError::Widget);
                }
            }
            Event::WidgetQuery { query } => {
                query.validate().map_err(|_| ValidationError::Widget)?;
                if let Some(card) = &query.wallet_card {
                    card.validate_for(self.scope.bot, query.protocol())
                        .map_err(|_| ValidationError::Widget)?;
                }
                if self.actor != Some(query.from)
                    || !query.origin.matches_target(&self.scope.target)
                    || self.raw.as_ref().is_some_and(|raw| match raw.format {
                        RawFormat::Mtproto { .. } => {
                            query.protocol() != crate::receipt::Protocol::Native
                        }
                        RawFormat::BotApi => query.protocol() != crate::receipt::Protocol::BotApi,
                    })
                {
                    return Err(ValidationError::Widget);
                }
            }
            Event::WidgetDataChanged { change } => {
                change.validate().map_err(|_| ValidationError::Widget)?;
                if self.actor.is_some()
                    || !matches!(self.scope.target, Target::Chat { peer, business_connection: None, direct_topic: None, native_topic: None, .. } if peer == change.peer)
                    || self
                        .raw
                        .as_ref()
                        .is_some_and(|raw| raw.format == RawFormat::BotApi)
                {
                    return Err(ValidationError::Widget);
                }
            }
            Event::PaidMessageChanged {
                id, sender, change, ..
            } => {
                let actor = match sender {
                    Some(Peer::User(id)) => Some(UserId(*id)),
                    _ => None,
                };
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || !matches!(self.scope.target, Target::Chat { .. })
                    || self.actor != actor
                    || self
                        .raw
                        .as_ref()
                        .is_some_and(|v| v.format != change.raw.format)
                    || self
                        .message_metadata
                        .as_ref()
                        .is_some_and(|m| m.protocol != change.protocol)
                {
                    return Err(ValidationError::PaidMessage);
                }
                change
                    .validate(self.scope.bot)
                    .map_err(|_| ValidationError::PaidMessage)?;
            }
            Event::WalletTransfer {
                id,
                sender,
                transfer,
                ..
            } => {
                let actor = match sender {
                    Some(Peer::User(id)) => Some(UserId(*id)),
                    _ => None,
                };
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || !matches!(self.scope.target, Target::Chat { .. })
                    || self.actor != actor
                    || self
                        .raw
                        .as_ref()
                        .is_some_and(|v| v.format != transfer.raw.format)
                    || self
                        .message_metadata
                        .as_ref()
                        .is_some_and(|m| m.protocol != transfer.protocol())
                {
                    return Err(ValidationError::Wallet);
                }
                transfer
                    .validate(self.scope.bot)
                    .map_err(|_| ValidationError::Wallet)?;
            }
            Event::GiftChanged {
                id, sender, change, ..
            } => {
                let actor = match sender {
                    Some(Peer::User(id)) => Some(UserId(*id)),
                    _ => None,
                };
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || !matches!(self.scope.target, Target::Chat { .. })
                    || self.actor != actor
                    || self
                        .raw
                        .as_ref()
                        .is_some_and(|v| v.format != change.raw.format)
                {
                    return Err(ValidationError::Gift(
                        "invalid gift service identity or scope",
                    ));
                }
                change
                    .validate(self.scope.bot)
                    .map_err(|_| ValidationError::Gift("invalid gift service metadata"))?;
            }
            Event::SuggestedPostChanged {
                id, sender, change, ..
            } => {
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || !matches!(self.scope.target, Target::Chat { .. })
                {
                    return Err(ValidationError::SuggestedPost(
                        "invalid service identity or scope",
                    ));
                }
                change
                    .validate()
                    .map_err(|_| ValidationError::SuggestedPost("invalid lifecycle metadata"))?;
            }
            Event::StoryMessage {
                id,
                sender,
                story,
                guest_query,
                ..
            } => {
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || (guest_query.is_none() && !matches!(self.scope.target, Target::Chat { .. }))
                {
                    return Err(ValidationError::Story(
                        "invalid story message identity or scope",
                    ));
                }
                story.validate()?;
            }
            Event::StoryChanged { story } => story.validate()?,
            Event::GameMessage {
                id, sender, game, ..
            } => {
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || !matches!(self.scope.target, Target::Chat { .. })
                {
                    return Err(ValidationError::Game("invalid game event identity"));
                }
                game.validate()?;
            }
            Event::CardMessage {
                card: ReceivedCard::Location(value),
                ..
            } => value.validate()?,
            Event::LocationProximity {
                id, sender, alert, ..
            } => {
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || !matches!(self.scope.target, Target::Chat { .. })
                {
                    return Err(ValidationError::Geo(
                        "invalid proximity alert identity or scope",
                    ));
                }
                alert.validate()?;
            }
            Event::GameScoreChanged {
                id, sender, change, ..
            } => {
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || !matches!(self.scope.target, Target::Chat { .. })
                {
                    return Err(ValidationError::Game("invalid score event identity"));
                }
                change.validate()?;
            }
            Event::ChecklistMessage {
                id,
                sender,
                checklist,
                ..
            } => {
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || !matches!(self.scope.target, Target::Chat { .. })
                {
                    return Err(ValidationError::Checklist(
                        "invalid checklist event identity",
                    ));
                }
                checklist.validate()?;
            }
            Event::ChecklistTasksChanged {
                id, sender, change, ..
            } => {
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || !matches!(self.scope.target, Target::Chat { .. })
                {
                    return Err(ValidationError::Checklist(
                        "invalid checklist change identity",
                    ));
                }
                change.validate()?;
            }
            Event::MiniAppData {
                id, sender, data, ..
            } => {
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || data.validate().is_err()
                    || !matches!(self.scope.target, Target::Chat { .. })
                {
                    return Err(ValidationError::Reply("invalid Mini App data event"));
                }
            }
            Event::MiniAppWriteAccess {
                id, sender, access, ..
            } => {
                if id.0 <= 0
                    || sender.is_some_and(|p| p.bare_id() <= 0)
                    || access.validate().is_err()
                    || !matches!(self.scope.target, Target::Chat { .. })
                {
                    return Err(ValidationError::Reply(
                        "invalid Mini App write-access event",
                    ));
                }
            }
            Event::ManagedBotUpdated { update } => {
                if update.validate().is_err()
                    || update.bot == self.scope.bot
                    || self.actor.is_some()
                {
                    return Err(ValidationError::Reply("invalid managed-bot notification"));
                }
            }
            Event::PaidMediaPurchased { purchase } => purchase
                .validate()
                .map_err(|_| ValidationError::Reply("invalid paid-media purchase notice"))?,
            Event::PaidMediaMessage {
                id,
                sender,
                media,
                caption,
                ..
            } => {
                if id.0 <= 0 || sender.is_some_and(|p| p.bare_id() <= 0) || caption.len() > 65536 {
                    return Err(ValidationError::Reply(
                        "invalid paid-media message metadata",
                    ));
                }
                media
                    .validate_for(self.scope.bot, paid_media_origin(&self.scope.target, *id))
                    .map_err(|_| ValidationError::Reply("invalid received paid media"))?;
                if self
                    .raw
                    .as_ref()
                    .is_some_and(|raw| media.items[0].raw().format != raw.format)
                {
                    return Err(ValidationError::ReceivedMedia);
                }
            }
            Event::ExtendedMediaChanged { id, items } => {
                if id.0 <= 0 {
                    return Err(ValidationError::Reply(
                        "invalid extended-media message identity",
                    ));
                }
                crate::paid_media::validate_items_for(
                    items,
                    self.scope.bot,
                    paid_media_origin(&self.scope.target, *id),
                )
                .map_err(|_| ValidationError::Reply("invalid extended-media update"))?;
                if self
                    .raw
                    .as_ref()
                    .is_some_and(|raw| items[0].raw().format != raw.format)
                {
                    return Err(ValidationError::ReceivedMedia);
                }
            }
            _ => {}
        }
        if let Some((query, sender)) = self.event.guest_query() {
            use crate::receipt::Protocol;

            let actor = match sender {
                Some(Peer::User(id)) => Some(UserId(id)),
                _ => None,
            };
            let protocol = match query {
                QueryId::Mtproto(_) => Protocol::Native,
                QueryId::BotApi(_) => Protocol::BotApi,
            };
            if !self.scope.target.matches_guest_query(query)?
                || MessageMetadata::event_id(&self.event).is_none_or(|id| id.0 <= 0)
                || matches!(
                    self.event,
                    Event::CardMessage {
                        message: RemoteMessage::Ephemeral { .. },
                        ..
                    }
                )
                || sender.is_some_and(|peer| peer.bare_id() <= 0)
                || self.actor != actor
                || self.raw.as_ref().is_some_and(|raw| {
                    !matches!(
                        (protocol, &raw.format),
                        (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                            | (Protocol::BotApi, RawFormat::BotApi)
                    )
                })
                || self
                    .message_metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata.protocol != protocol)
            {
                return Err(ValidationError::Reply("invalid guest query binding"));
            }
        }
        Ok(None)
    }

    fn validate_lifecycle_origin(
        &self,
        origin: &crate::lifecycle::ServiceMessage,
    ) -> Result<(), crate::model::ValidationError> {
        use crate::{model::ValidationError, receipt::Protocol};
        if self.actor != origin.actor()
            || self.raw.as_ref().is_some_and(|raw| {
                raw.bytes.is_empty()
                    || !matches!(
                        (origin.protocol, &raw.format),
                        (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                            | (Protocol::BotApi, RawFormat::BotApi)
                    )
            })
            || self.message_metadata.as_ref().is_some_and(|metadata| {
                metadata.protocol != origin.protocol
                    || u64::try_from(metadata.date) != Ok(origin.date)
            })
        {
            return Err(ValidationError::Lifecycle);
        }
        Ok(())
    }
}

impl std::fmt::Debug for Envelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Envelope")
            .field("id", &self.id)
            .field("kind", &self.event.kind())
            .finish_non_exhaustive()
    }
}

fn paid_media_origin(target: &crate::model::Target, id: MessageId) -> Option<(Peer, MessageId)> {
    match target {
        crate::model::Target::Chat {
            peer,
            business_connection: None,
            ..
        } => Some((*peer, id)),
        _ => None,
    }
}
