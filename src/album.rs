//! Ordered media albums with durable intent and explicit delivery correlation.
use crate::{
    model::*,
    operation,
    receipt::{MediaPart, MediaReceipt, Protocol, reusable_kind},
    store::OperationId,
    text::Text,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub(crate) mod http;

pub const MAX_ITEMS: usize = 10;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const MAX_RECEIPT_BYTES: usize = 512 * 1024;
pub type Journal = operation::Journal<Command>;
pub type Error = operation::Error<Outcome>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Status = operation::Status<Outcome>;
pub type Resolution = operation::Resolution<Outcome>;
pub use operation::Config;
pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("album response is invalid or mismatched".into())
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Item {
    pub key: String,
    pub media: Arc<Media>,
    pub caption: Text,
    pub caption_above: bool,
}
impl std::fmt::Debug for Item {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlbumItem")
            .field("kind", &self.media.kind)
            .finish_non_exhaustive()
    }
}
impl Item {
    pub fn message(&self, options: &SendOptions) -> Message {
        Message {
            content: Content::Media {
                media: self.media.clone(),
                caption: self.caption.clone(),
                caption_above: self.caption_above,
            },
            options: options.clone(),
            ..Message::text(&self.key, "")
        }
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeOptions {
    pub background: bool,
    pub clear_draft: bool,
    /// Move sticker sets used by the album's custom emoji to the top.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub update_stickersets_order: bool,
    pub send_as: Option<Peer>,
    pub allow_paid_stars: Option<i64>,
}
impl NativeOptions {
    pub(crate) fn send_options(&self) -> NativeSendOptions {
        NativeSendOptions {
            background: self.background,
            clear_draft: self.clear_draft,
            update_stickersets_order: self.update_stickersets_order,
            send_as: self.send_as,
            allow_paid_stars: self.allow_paid_stars,
        }
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Command {
    pub id: OperationId,
    pub scope: Scope,
    pub protocol: Protocol,
    pub items: Vec<Item>,
    pub options: SendOptions,
    pub native: NativeOptions,
}
impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlbumCommand")
            .field("id", &self.id)
            .field("bot", &self.scope.bot)
            .field("protocol", &self.protocol)
            .field("items", &self.items.len())
            .finish_non_exhaustive()
    }
}
impl Command {
    /// Project owned renderer messages in album order, constructing only the
    /// items consumed. Collect explicitly when a complete owned batch is needed.
    pub fn messages(&self) -> impl ExactSizeIterator<Item = Message> + DoubleEndedIterator {
        self.items.iter().map(|item| item.message(&self.options))
    }

    /// Borrow the primary media of each item in album order. Live Photo video
    /// and other auxiliary sources remain accessible through each media item.
    pub fn media_items(&self) -> impl ExactSizeIterator<Item = &Media> + DoubleEndedIterator {
        self.items.iter().map(|item| item.media.as_ref())
    }
    /// Stable native IDs in item order, derived as consumed. Collect only if
    /// the caller needs an owned batch.
    pub fn random_ids(&self) -> impl ExactSizeIterator<Item = i64> + DoubleEndedIterator {
        random_ids(self.id, &self.items)
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.scope.validate().map_err(|e| invalid(&e.to_string()))?;
        if self.scope.bot != bot || self.id.0.is_nil() {
            return Err(invalid("album bot or operation identity mismatch"));
        }
        if protocol != self.protocol {
            return Err(TransportError::Unsupported(
                "album belongs to another protocol".into(),
            ));
        }
        validate_template(bot, protocol, &self.items, &self.options, &self.native)?;
        validate_destination(
            &self.scope,
            protocol,
            &self.items,
            &self.options,
            &self.native,
            || Ok(self.id),
        )
        .map(|_| ())
    }
    pub fn validate_durable(&self) -> Result<(), TransportError> {
        self.validate_durable_for(self.scope.bot, self.protocol)
    }

    fn validate_durable_for(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)?;
        crate::transport::reject_local_files(self.media_items())
    }
    /// Rolling date bounds are checked at dispatch, not when decoding old receipts.
    pub fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.validate(self.scope.bot, self.protocol)?;
        self.validate_dates_at(now)
    }

    pub(crate) fn validate_dates_at(&self, now: u64) -> Result<(), TransportError> {
        self.options
            .validate_dates_at(now)
            .map_err(|e| invalid(&e.to_string()))?;
        for item in &self.items {
            item.caption
                .validate_dates_at(now)
                .map_err(|e| invalid(&e.to_string()))?;
        }
        Ok(())
    }
}

fn random_ids(
    id: OperationId,
    items: &[Item],
) -> impl ExactSizeIterator<Item = i64> + DoubleEndedIterator {
    // This domain is frozen: changing it would change Telegram random IDs.
    items
        .iter()
        .map(move |item| id.derive_random_id(b"uigram.album.v1\0", item.key.as_bytes()))
}

fn validate_options(options: &SendOptions) -> Result<(), TransportError> {
    if !options.native.is_empty() {
        return Err(TransportError::Unsupported(
            "album native options belong in Command.native, not Command.options.native".into(),
        ));
    }
    if options.ephemeral.is_some() {
        return Err(TransportError::Unsupported(
            "Telegram does not support ephemeral albums".into(),
        ));
    }
    if options.suggested_post.is_some() {
        return Err(TransportError::Unsupported(
            "album methods have no suggested-post terms; send individual proposals".into(),
        ));
    }
    Ok(())
}

/// Validate the shared item shape without building owned renderer messages.
fn validate_items(items: &[Item], bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
    if !(2..=MAX_ITEMS).contains(&items.len()) {
        return Err(invalid("an album requires 2-10 items"));
    }
    let category = |kind| match kind {
        MediaKind::Photo | MediaKind::Video | MediaKind::LivePhoto => 0,
        MediaKind::Audio => 1,
        MediaKind::Document => 2,
        _ => 3,
    };
    let family = category(items[0].media.kind);
    for (index, item) in items.iter().enumerate() {
        if item.key.is_empty() || item.key.len() > 128 {
            return Err(invalid(&ValidationError::InvalidKey.to_string()));
        }
        item.media
            .validate_caption(&item.caption)
            .map_err(|e| invalid(&e.to_string()))?;
        let sources = item.media.sources().filter_map(|source| match source {
            MediaSource::Reference(reference) => Some((reference.bot, Protocol::Native)),
            MediaSource::BotApi(file) => Some((file.bot, Protocol::BotApi)),
            _ => None,
        });
        let stickers = item
            .media
            .options
            .attached_stickers
            .iter()
            .map(|reference| (reference.bot, Protocol::Native));
        for (issuer, family) in sources.chain(stickers) {
            if issuer != bot {
                return Err(invalid("album media reference belongs to another bot"));
            }
            if family != protocol {
                return Err(TransportError::Unsupported(
                    "album media reference belongs to another protocol".into(),
                ));
            }
        }
        if items[..index]
            .iter()
            .any(|previous| previous.key == item.key)
        {
            return Err(invalid("album item keys must be unique"));
        }
        if family == 3 || category(item.media.kind) != family {
            return Err(invalid(
                "albums mix photos/live photos/videos, or contain only audio or only documents",
            ));
        }
        if family != 0 && (item.caption_above || item.media.spoiler) {
            return Err(invalid(
                "album caption placement and spoilers require visual media",
            ));
        }
    }
    Ok(())
}

/// Validate the content and protocol flags shared by every recipient.
pub(crate) fn validate_template(
    bot: BotId,
    protocol: Protocol,
    items: &[Item],
    options: &SendOptions,
    native: &NativeOptions,
) -> Result<(), TransportError> {
    validate_options(options)?;
    options.validate().map_err(|e| invalid(&e.to_string()))?;
    validate_items(items, bot, protocol)?;
    match protocol {
        Protocol::BotApi => {
            if *native != NativeOptions::default() {
                return Err(TransportError::Unsupported(
                    "native album options cannot be sent over HTTP".into(),
                ));
            }
            if let Some(reply) = &options.reply {
                use crate::reply::{PollOption, ReplyMessage};
                if matches!(reply.message, ReplyMessage::Story(_)) {
                    return Err(TransportError::Unsupported(
                        "HTTP albums cannot reply to stories".into(),
                    ));
                }
                if matches!(reply.poll_option, Some(PollOption::Native(_))) {
                    return Err(TransportError::Unsupported(
                        "native poll option IDs cannot be used in HTTP replies".into(),
                    ));
                }
                if reply.chat.is_some_and(|peer| peer.bot_api_id().is_none()) {
                    return Err(invalid(
                        "album reply chat is outside the Bot API dialog ID range",
                    ));
                }
            }
        }
        Protocol::Native => {
            if let Some(reply) = &options.reply {
                reply.validate_native_flags()?;
            }
            native
                .send_options()
                .validate()
                .map_err(|e| invalid(&e.to_string()))?;
            if items
                .iter()
                .any(|item| item.caption_above != items[0].caption_above)
            {
                return Err(TransportError::Unsupported(
                    "native albums have one shared caption-placement flag".into(),
                ));
            }
        }
    }
    Ok(())
}

/// Check routing and native random IDs after validating the template.
pub(crate) fn validate_destination(
    scope: &Scope,
    protocol: Protocol,
    items: &[Item],
    options: &SendOptions,
    native: &NativeOptions,
    id: impl FnOnce() -> Result<OperationId, TransportError>,
) -> Result<Option<OperationId>, TransportError> {
    let Target::Chat {
        peer,
        thread,
        business_connection,
        direct_topic,
        ..
    } = &scope.target
    else {
        return Err(TransportError::Unsupported(
            "albums require a chat destination".into(),
        ));
    };
    options
        .check_context(scope)
        .map_err(|e| invalid(&e.to_string()))?;
    if thread.is_some() && (matches!(peer, Peer::Group(_)) || direct_topic.is_some())
        || direct_topic.is_some() && !matches!(peer, Peer::Channel(_))
        || business_connection.is_some() && !matches!(peer, Peer::User(_))
    {
        return Err(invalid("invalid album destination context"));
    }
    if protocol == Protocol::BotApi {
        if peer.bot_api_id().is_none() {
            return Err(invalid(
                "album destination is outside the Bot API dialog ID range",
            ));
        }
        if scope.target.native_topic().is_some() {
            return Err(TransportError::Unsupported(
                "native topic users cannot address HTTP direct-message topics".into(),
            ));
        }
        if business_connection.is_some() && (thread.is_some() || options.paid_broadcast) {
            return Err(TransportError::Unsupported(
                "Bot API business albums do not support threads or paid broadcasts".into(),
            ));
        }
        return Ok(None);
    }
    if direct_topic.is_some() {
        return Err(TransportError::Unsupported(
            "native albums cannot use an HTTP direct-message topic ID".into(),
        ));
    }
    native
        .send_options()
        .validate_context(scope)
        .map_err(|e| invalid(&e.to_string()))?;
    let id = id()?;
    if !operation::distinct_ids::<MAX_ITEMS>(random_ids(id, items)) {
        return Err(invalid("album random ID collision; use a new command ID"));
    }
    Ok(Some(id))
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum GroupId {
    Native(i64),
    BotApi(String),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivery {
    /// None when HTTP or native business responses lack explicit source mapping.
    pub item: Option<String>,
    pub message: MessageId,
    /// Required when the response does not establish a source item mapping.
    pub group: Option<GroupId>,
    pub media: Vec<MediaReceipt>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub deliveries: Vec<Delivery>,
    /// All remaining candidate keys while the delivery count is incomplete.
    /// Some candidates may already be delivered without a source mapping.
    pub unresolved: Vec<String>,
    /// Items independently established not to have been sent. An absent
    /// response member is not evidence of non-delivery.
    pub not_sent: Vec<String>,
    pub raw: RawResponse,
}
impl Outcome {
    #[cfg(feature = "telegram")]
    pub(crate) fn finish_native(mut self) -> Result<Self, TransportError> {
        self.validate_members()?;
        if crate::codec::check_size(&self.deliveries, MAX_RECEIPT_BYTES).is_err() {
            // Only the reusable credentials can exceed the bound: validated
            // keys are short, and native message and group IDs are fixed-size.
            for delivery in &mut self.deliveries {
                delivery.media.clear();
            }
        }
        Ok(self)
    }
    /// Whether the receipt accounts for every item. Validate before trusting
    /// externally supplied delivery and non-delivery claims.
    pub fn complete(&self) -> bool {
        self.unresolved.is_empty()
            && self.command.items.len().checked_sub(self.deliveries.len())
                == Some(self.not_sent.len())
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        let command = &self.command;
        command.validate(command.scope.bot, command.protocol)?;
        self.validate_evidence()
    }

    /// Validate the receipt against a command the caller has already validated.
    pub(crate) fn validate_evidence(&self) -> Result<(), TransportError> {
        self.validate_members()?;
        crate::codec::check_size(&self.deliveries, MAX_RECEIPT_BYTES).map_err(|_| uncertain())?;
        if self.command.protocol == Protocol::BotApi {
            http::validate(self)?;
        }
        Ok(())
    }

    fn validate_members(&self) -> Result<(), TransportError> {
        let command = &self.command;
        if self.raw.bytes.is_empty()
            || self.raw.bytes.len() > MAX_RESPONSE_BYTES
            || !matches!(
                (&self.raw.format, command.protocol),
                (
                    crate::event::RawFormat::Mtproto { layer: 1.. },
                    Protocol::Native
                ) | (crate::event::RawFormat::BotApi, Protocol::BotApi)
            )
            || self.deliveries.len() > command.items.len()
            || self.unresolved.len() > command.items.len()
            || self.not_sent.len() > command.items.len()
        {
            return Err(uncertain());
        }
        const { assert!(MAX_ITEMS <= u16::BITS as usize) };
        let mut keys = 0_u16;
        let mut mark_key = |key: &str| {
            let (index, item) = command
                .items
                .iter()
                .enumerate()
                .find(|(_, item)| item.key == key)
                .ok_or_else(uncertain)?;
            let bit = 1_u16 << index;
            if keys & bit != 0 {
                return Err(uncertain());
            }
            keys |= bit;
            Ok(item)
        };
        let native = command.protocol == Protocol::Native;
        let allow_unmapped = !native
            || matches!(
                &command.scope.target,
                Target::Chat {
                    business_connection: Some(_),
                    ..
                }
            );
        let mut group = None;
        let mut unmapped = 0;
        for (index, delivery) in self.deliveries.iter().enumerate() {
            if native
                && (delivery.message.0 <= 0
                    || self.deliveries[..index]
                        .iter()
                        .any(|previous| previous.message == delivery.message))
            {
                return Err(uncertain());
            }
            let item = match &delivery.item {
                Some(key) => Some(mark_key(key)?),
                None if allow_unmapped => {
                    unmapped += 1;
                    None
                }
                None => return Err(uncertain()),
            };
            if native {
                match &delivery.group {
                    Some(GroupId::Native(id))
                        if *id != 0 && group.is_none_or(|previous| previous == *id) =>
                    {
                        group = Some(*id);
                    }
                    // A random ID can identify a member without a grouped
                    // message update; an unmapped business member cannot.
                    None if item.is_some() => {}
                    _ => return Err(uncertain()),
                }
            }
            // Named attachments are forbidden; key by companion and part.
            let mut slots = [0_u8; 2];
            for media in &delivery.media {
                let Some(item) = item else {
                    return Err(uncertain());
                };
                let expected = reusable_kind(
                    command.protocol,
                    item.media.kind,
                    media.slot.video,
                    media.slot.part,
                );
                if !media.media.is_reusable_by(command.scope.bot)
                    || media.media.protocol() != command.protocol
                    || Some(media.media.kind()) != expected
                    || media.slot.attachment.is_some()
                {
                    return Err(uncertain());
                }
                let used = &mut slots[usize::from(media.slot.video)];
                let bit = match media.slot.part {
                    MediaPart::Main => 1,
                    MediaPart::Thumbnail => 2,
                    MediaPart::Cover => 4,
                };
                if *used & bit != 0 {
                    return Err(uncertain());
                }
                *used |= bit;
            }
        }
        for key in self.unresolved.iter().chain(&self.not_sent) {
            mark_key(key)?;
        }
        let accounted = self.deliveries.len() + self.not_sent.len();
        let item_count = command.items.len();
        let valid_counts = if self.unresolved.is_empty() {
            accounted == item_count
        } else {
            // Every missing source key must be named, but an unmapped
            // delivery already accounts for one of those keys. There is
            // uncertainty only while some item could still be undelivered.
            accounted < item_count && accounted - unmapped + self.unresolved.len() == item_count
        };
        if !valid_counts {
            return Err(uncertain());
        }
        Ok(())
    }
}
#[async_trait::async_trait]
pub trait Transport: Send + Sync + 'static {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    async fn prepare(
        &self,
        command: Command,
        cancel: &CancellationToken,
    ) -> Result<Command, TransportError> {
        if cancel.is_cancelled() {
            return Err(TransportError::Retryable(
                "album preparation cancelled".into(),
            ));
        }
        command.validate_durable_for(self.bot(), self.protocol())?;
        Ok(command)
    }
    async fn send(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError>;
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "uigram:album:";
    const VIEWPORT: &'static str = "__uigram_album";
    // Raw bytes (JSON array expansion), bounded deliveries and bounded item keys.
    const RECEIPT_OVERHEAD: usize = 4 * MAX_RESPONSE_BYTES + MAX_RECEIPT_BYTES + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.scope.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate_durable_for(bot, protocol)
    }
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.validate_at(now)
    }
}
impl operation::Outcome for Outcome {
    type Command = Command;
    fn command(&self) -> &Command {
        &self.command
    }
    fn validate(&self) -> Result<(), TransportError> {
        self.validate()
    }
    fn complete(&self) -> bool {
        self.complete()
    }
    fn has_deliveries(&self) -> bool {
        !self.deliveries.is_empty()
    }
    fn preserves(&self, partial: &Self) -> bool {
        partial.not_sent.iter().all(|id| self.not_sent.contains(id))
            && partial.deliveries.iter().all(|known| {
                self.deliveries.iter().any(|v| {
                    v.message == known.message
                        && known
                            .item
                            .as_ref()
                            .is_none_or(|key| v.item.as_ref() == Some(key))
                        && known
                            .group
                            .as_ref()
                            .is_none_or(|g| v.group.as_ref() == Some(g))
                        && known.media.iter().all(|m| v.media.contains(m))
                })
            })
            && (self.command.protocol != Protocol::BotApi || http::preserves_route(self, partial))
    }
}
#[async_trait::async_trait]
impl<T: Transport + ?Sized> operation::Transport<Command> for T {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        self.protocol()
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        self.send(command, cancel).await
    }
}
impl operation::Journal<Command> {
    pub async fn send(
        &self,
        transport: &(impl Transport + ?Sized),
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, Error> {
        self.execute(transport, command, cancel).await
    }
}
