//! Telegram games: retained publication, launch callbacks and durable score writes.
//!
//! Create the game and its assets through BotFather. Screens own the game identity
//! and keyboard; Telegram owns the changing score text. Score writes are journaled
//! separately, including forced decreases, and unknown outcomes are never replayed
//! automatically. High scores are a partial view around one player, not a complete
//! leaderboard. Authenticate gameplay on your server before accepting a score.
use crate::{
    event::{Envelope, Event, QueryId, RawFormat},
    model::{
        BotId, ButtonAction, Keyboard, MessageId, Peer, RemoteMessage, Scope, Target, UserId,
        ValidationError,
    },
    operation,
    receipt::Protocol,
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub type Journal = operation::Journal<SetScore>;
pub type Snapshot = operation::Snapshot<SetScore>;
pub type Error = operation::Error<Outcome>;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const MAX_HIGH_SCORES: usize = 4096;

pub(crate) mod evidence;
pub mod text;

/// MTProto-only identity. HTTP Game objects do not expose these fields.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeIdentity {
    pub id: i64,
    pub access_hash: i64,
    pub short_name: String,
}
impl std::fmt::Debug for NativeIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeIdentity")
            .field("id", &self.id)
            .field("short_name", &self.short_name)
            .finish_non_exhaustive()
    }
}

/// Received game and current score text. Full photo/document metadata remains
/// in the envelope's raw update; missing native identity is never synthesized.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Received {
    pub native: Option<NativeIdentity>,
    pub title: String,
    pub description: String,
    pub text: crate::text::Received,
    pub has_photo: bool,
    pub has_animation: bool,
}
impl Received {
    pub fn validate(&self) -> Result<(), ValidationError> {
        let text = &self.text;
        if self
            .native
            .as_ref()
            .is_some_and(|v| v.id == 0 || !short_name(&v.short_name))
        {
            return Err(ValidationError::Game("invalid received game identity"));
        }
        let base = self
            .title
            .len()
            .saturating_add(self.description.len())
            .saturating_add(text.text.plain.len())
            .saturating_add(self.native.as_ref().map_or(0, |v| v.short_name.len()));
        let known = text.text.entities.iter().fold(base, |size, entity| {
            let metadata = match &entity.kind {
                crate::text::EntityKind::Pre { language } => language.len(),
                crate::text::EntityKind::Link { url } => url.len(),
                crate::text::EntityKind::DateTime { format, .. } => format.len(),
                _ => 0,
            };
            size.saturating_add(std::mem::size_of_val(entity))
                .saturating_add(metadata)
        });
        let size = text.unmapped_entities.iter().fold(known, |size, raw| {
            size.saturating_add(std::mem::size_of_val(raw))
                .saturating_add(raw.bytes.len())
        });
        if size > MAX_RESPONSE_BYTES {
            return Err(ValidationError::Game(
                "received game exceeds resource bound",
            ));
        }
        text.validate_ranges()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScoreParent {
    pub peer: Peer,
    pub message: MessageId,
}
/// Native service notification. This is a score change, not a complete leaderboard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScoreChanged {
    pub game_id: i64,
    pub score: i32,
    /// The service's explicit reply reference, if Telegram supplied one.
    pub parent: Option<ScoreParent>,
}
impl ScoreChanged {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.game_id == 0
            || self.score < 0
            || self
                .parent
                .as_ref()
                .is_some_and(|p| p.peer.bare_id() <= 0 || p.message.0 <= 0)
        {
            return Err(ValidationError::Game("invalid game score notification"));
        }
        Ok(())
    }
}

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("game operation lacks a valid confirmation".into())
}
fn short_name(value: &str) -> bool {
    // Resource bound, not an assertion about BotFather's naming policy.
    !value.is_empty() && value.len() <= 4096 && !value.contains('\0')
}

pub(crate) fn require_launch_button(keyboard: &Keyboard) -> Result<(), ValidationError> {
    if !keyboard
        .inline_buttons()
        .next()
        .is_some_and(|button| matches!(button.action, ButtonAction::Game))
    {
        return Err(ValidationError::Keyboard(
            "game markup requires an explicit launch button first",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outgoing {
    pub short_name: String,
}
impl Outgoing {
    pub fn new(short_name: impl Into<String>) -> Self {
        Self {
            short_name: short_name.into(),
        }
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        if !short_name(&self.short_name) {
            return Err(ValidationError::Game("invalid game short name"));
        }
        Ok(())
    }
    pub fn validate_context(&self, scope: &Scope, ephemeral: bool) -> Result<(), ValidationError> {
        self.validate()?;
        if ephemeral
            || !matches!(
                scope.target,
                Target::Chat {
                    direct_topic: None,
                    native_topic: None,
                    ..
                } | Target::Inline { .. }
            )
        {
            return Err(ValidationError::Game(
                "games require ordinary chat or inline messages",
            ));
        }
        // Peer::Channel also represents supergroups. Telegram enforces the
        // broadcast-channel restriction; rejecting all channels would ban forums.
        Ok(())
    }
}

/// Score controls have no business-connection parameter. Constructing from a
/// scope explicitly rejects that context instead of silently dropping it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageTarget {
    Chat { peer: Peer, message: MessageId },
    Inline { id: String },
}
impl std::fmt::Debug for MessageTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Chat { peer, message } => f
                .debug_struct("Chat")
                .field("peer", peer)
                .field("message", message)
                .finish(),
            Self::Inline { .. } => f.debug_struct("Inline").finish_non_exhaustive(),
        }
    }
}
impl MessageTarget {
    pub fn from_remote(scope: &Scope, remote: &RemoteMessage) -> Result<Self, TransportError> {
        scope.validate().map_err(|e| invalid(&e.to_string()))?;
        match (&scope.target, remote) {
            (
                Target::Chat {
                    peer,
                    business_connection: None,
                    direct_topic: None,
                    native_topic: None,
                    ..
                },
                RemoteMessage::Chat(message),
            ) if message.0 > 0 => Ok(Self::Chat {
                peer: *peer,
                message: *message,
            }),
            (Target::Inline { id }, RemoteMessage::Inline(remote)) if id == remote => {
                Ok(Self::Inline { id: id.clone() })
            }
            _ => Err(invalid(
                "game score target and message context disagree or are unsupported",
            )),
        }
    }
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        match self {
            Self::Chat { peer, message } if peer.bare_id() > 0 && message.0 > 0 => {
                if protocol == Protocol::BotApi {
                    evidence::http_chat_id(*peer)?;
                }
                Ok(())
            }
            Self::Inline { id } => {
                protocol
                    .inline_id_payload(id)
                    .ok_or_else(|| invalid("invalid or mismatched game inline identity"))?;
                Ok(())
            }
            _ => Err(invalid("invalid game message target")),
        }
    }
}

/// Use one stable operation ID for retries of the same accepted gameplay result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetScore {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    pub target: MessageTarget,
    pub user: UserId,
    pub score: i32,
    pub force: bool,
    /// Let Telegram update the message's scoreboard text.
    pub edit_message: bool,
}
impl SetScore {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        validate_query(
            self.bot,
            self.protocol,
            &self.target,
            self.user,
            bot,
            protocol,
        )?;
        if self.score < 0 || self.id.0.is_nil() {
            return Err(invalid(
                "game score must be nonnegative and operation ID nonzero",
            ));
        }
        Ok(())
    }
    pub fn query(&self) -> HighScoresQuery {
        HighScoresQuery {
            bot: self.bot,
            protocol: self.protocol,
            target: self.target.clone(),
            user: self.user,
        }
    }
}
impl operation::Command for SetScore {
    type Outcome = Outcome;
    const PREFIX: &'static str = "game-score:";
    const VIEWPORT: &'static str = "game-score";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.protocol)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: SetScore,
    pub raw: RawResponse,
}
fn validate_raw(raw: &RawResponse, protocol: Protocol) -> Result<(), TransportError> {
    let matches = matches!(
        (&raw.format, protocol),
        (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
            | (RawFormat::BotApi, Protocol::BotApi)
    );
    if !matches || raw.bytes.is_empty() || raw.bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    Ok(())
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.bot, self.command.protocol)
            .map_err(|_| uncertain())?;
        Self::validate_response(&self.command, &self.raw)
    }

    pub(crate) fn validate_response(
        command: &SetScore,
        raw: &RawResponse,
    ) -> Result<(), TransportError> {
        validate_raw(raw, command.protocol)?;
        match (&raw.format, &command.target) {
            (RawFormat::BotApi, MessageTarget::Chat { peer, message }) => {
                evidence::http_chat(&raw.bytes, *peer, *message, None, None)
            }
            (RawFormat::BotApi, MessageTarget::Inline { .. }) => evidence::http_true(&raw.bytes),
            (RawFormat::Mtproto { layer }, MessageTarget::Chat { .. }) => {
                #[cfg(feature = "telegram")]
                if *layer == crate::telegram::LAYER as u32 {
                    return crate::telegram::game::validate_score_updates(&raw.bytes);
                }
                #[cfg(not(feature = "telegram"))]
                let _ = layer;
                if crate::receipt::native_portable_updates(&raw.bytes) {
                    Ok(())
                } else {
                    Err(uncertain())
                }
            }
            (RawFormat::Mtproto { .. }, MessageTarget::Inline { .. }) => {
                evidence::native_true(&raw.bytes)
            }
        }
    }
}
impl operation::Outcome for Outcome {
    type Command = SetScore;
    fn command(&self) -> &SetScore {
        &self.command
    }
    fn validate(&self) -> Result<(), TransportError> {
        self.validate()
    }
    fn complete(&self) -> bool {
        true
    }
    fn has_deliveries(&self) -> bool {
        true
    }
    fn preserves(&self, partial: &Self) -> bool {
        self == partial
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HighScoresQuery {
    pub bot: BotId,
    pub protocol: Protocol,
    pub target: MessageTarget,
    pub user: UserId,
}
impl HighScoresQuery {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        validate_query(
            self.bot,
            self.protocol,
            &self.target,
            self.user,
            bot,
            protocol,
        )
    }
}
fn validate_query(
    actual_bot: BotId,
    actual_protocol: Protocol,
    target: &MessageTarget,
    player: UserId,
    bot: BotId,
    protocol: Protocol,
) -> Result<(), TransportError> {
    if actual_bot.0 <= 0 || actual_bot != bot || actual_protocol != protocol || player.0 <= 0 {
        return Err(invalid("invalid game query bot, protocol or player"));
    }
    target.validate(protocol)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HighScore {
    pub position: i32,
    pub user: UserId,
    pub score: i32,
}
/// Telegram returns the selected player, nearby players and top entries. Empty
/// results are valid. User metadata and future fields remain in `raw`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HighScores {
    pub query: HighScoresQuery,
    pub scores: Vec<HighScore>,
    pub raw: RawResponse,
}
impl HighScores {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.query.validate(self.query.bot, self.query.protocol)?;
        validate_raw(&self.raw, self.query.protocol)?;
        Self::validate_rows(&self.scores)
    }

    pub(crate) fn validate_rows(scores: &[HighScore]) -> Result<(), TransportError> {
        if scores.len() > MAX_HIGH_SCORES
            || scores
                .iter()
                .any(|s| s.position <= 0 || s.user.0 <= 0 || s.score < 0)
        {
            return Err(invalid("invalid game high scores"));
        }
        // The documented Bot API selection currently has at most eight rows.
        // Larger selections use one compact scratch buffer without reordering the result.
        const SMALL: usize = 8;
        let users = scores.iter().map(|s| s.user.0);
        let distinct = if users.len() <= SMALL {
            operation::distinct_ids::<SMALL>(users)
        } else {
            let mut users: Vec<_> = users.collect();
            users.sort_unstable();
            !users.array_windows::<2>().any(|[a, b]| a == b)
        };
        if !distinct {
            return Err(invalid("invalid game high scores"));
        }
        Ok(())
    }
}
#[async_trait::async_trait]
pub trait HighScoresTransport: Send + Sync {
    async fn game_high_scores(
        &self,
        query: &HighScoresQuery,
        cancel: &CancellationToken,
    ) -> Result<HighScores, TransportError>;
}

/// A launch query is not proof of a score or permission to act for another user.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Launch {
    pub bot: BotId,
    pub query: QueryId,
    pub actor: Option<UserId>,
    pub short_name: String,
}
impl std::fmt::Debug for Launch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Launch")
            .field("bot", &self.bot)
            .field("short_name", &self.short_name)
            .finish_non_exhaustive()
    }
}
impl Launch {
    pub fn from_envelope(envelope: &Envelope) -> Result<Self, TransportError> {
        envelope
            .validate_scope()
            .map_err(|e| invalid(&e.to_string()))?;
        let Event::Callback {
            query_id,
            game: Some(game),
            data,
            ..
        } = &envelope.event
        else {
            return Err(invalid("event is not a game launch callback"));
        };
        if !data.is_empty() {
            return Err(invalid("game launch cannot also contain callback data"));
        }
        let launch = Self {
            bot: envelope.scope.bot,
            query: query_id.clone(),
            actor: envelope.actor,
            short_name: game.clone(),
        };
        let protocol = match query_id {
            QueryId::Mtproto(_) => Protocol::Native,
            QueryId::BotApi(_) => Protocol::BotApi,
        };
        launch.validate_identity(launch.bot, protocol)?;
        Ok(launch)
    }
    fn validate_identity(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        let query_ok = match (&self.query, protocol) {
            (QueryId::Mtproto(id), Protocol::Native) => *id != 0,
            (QueryId::BotApi(id), Protocol::BotApi) => {
                !id.is_empty() && id.len() <= 4096 && !id.contains('\0')
            }
            _ => false,
        };
        if self.bot != bot
            || bot.0 <= 0
            || self.actor.is_some_and(|u| u.0 <= 0)
            || !query_ok
            || !short_name(&self.short_name)
        {
            return Err(invalid("invalid game launch identity"));
        }
        Ok(())
    }
    pub fn validate(
        &self,
        bot: BotId,
        protocol: Protocol,
        url: &str,
    ) -> Result<(), TransportError> {
        self.validate_identity(bot, protocol)?;
        if url.len() > 4096 {
            return Err(invalid("game URL exceeds resource bound"));
        }
        crate::text::validate_url(url, &["https", "http"]).map_err(|_| {
            invalid("game URL must be absolute HTTP(S) without credentials or controls")
        })
    }
}
#[async_trait::async_trait]
pub trait LaunchTransport: Send + Sync {
    async fn launch_game(
        &self,
        launch: &Launch,
        url: &str,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError>;
}
