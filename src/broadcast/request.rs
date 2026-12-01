use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::SerializeStruct};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    album, forwarding,
    model::{
        BotId, Content, Media, MediaSource, Message, MessageId, Peer, Scope, Screen, SendOptions,
        Target,
    },
    receipt::Protocol,
    store::OperationId,
    transport::TransportError,
};

fn invalid(message: &str) -> TransportError {
    TransportError::Invalid(message.into())
}

/// Immutable campaign content. The campaign supplies recipient routing and IDs.
#[derive(Clone, PartialEq)]
pub enum Delivery {
    Screen(Screen),
    Album(Box<AlbumTemplate>),
    Forward(ForwardTemplate),
}
impl std::fmt::Debug for Delivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Screen(_) => "Delivery::Screen(..)",
            Self::Album(_) => "Delivery::Album(..)",
            Self::Forward(_) => "Delivery::Forward(..)",
        })
    }
}
impl From<Screen> for Delivery {
    fn from(screen: Screen) -> Self {
        Self::Screen(screen)
    }
}
impl From<AlbumTemplate> for Delivery {
    fn from(album: AlbumTemplate) -> Self {
        Self::Album(Box::new(album))
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct AlbumTemplate {
    pub protocol: Protocol,
    pub items: Vec<album::Item>,
    pub options: SendOptions,
    pub native: album::NativeOptions,
}
impl AlbumTemplate {
    /// Extract prepared content. The campaign derives stable per-recipient IDs
    /// and uses the audience's destinations.
    pub fn from_command(command: album::Command) -> Self {
        Self {
            protocol: command.protocol,
            items: command.items,
            options: command.options,
            native: command.native,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardTemplate {
    pub source: Peer,
    pub messages: Vec<MessageId>,
    pub silent: bool,
    pub protect_content: bool,
    pub operation: forwarding::Operation,
}
impl ForwardTemplate {
    pub fn from_command(command: forwarding::Command) -> Self {
        Self {
            source: command.source,
            messages: command.messages,
            silent: command.silent,
            protect_content: command.protect_content,
            operation: command.operation,
        }
    }
    pub fn protocol(&self) -> Protocol {
        self.operation.protocol()
    }
}

#[derive(Clone, PartialEq)]
pub struct Request {
    /// Keep this UUID when retrying submission. A new UUID is a new campaign.
    pub id: Uuid,
    /// Registered, versioned recipient source identifier.
    pub source: String,
    /// Immutable source snapshot/high-water mark.
    pub snapshot: Value,
    pub delivery: Delivery,
}
impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BroadcastRequest")
            .field("id", &self.id)
            .field("delivery", &self.delivery)
            .finish_non_exhaustive()
    }
}

// Each delivery has a distinct payload field. Reject requests with competing
// payloads instead of silently discarding one of them.
// `render_screen` also identifies the control-scoped renderer format. An old
// screen request must not resume in a new viewport and repeat a pending send.
impl Serialize for Request {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut value = serializer.serialize_struct("BroadcastRequest", 4)?;
        value.serialize_field("id", &self.id)?;
        value.serialize_field("source", &self.source)?;
        value.serialize_field("snapshot", &self.snapshot)?;
        match &self.delivery {
            Delivery::Screen(screen) => value.serialize_field("render_screen", screen)?,
            Delivery::Album(album) => value.serialize_field("album", album)?,
            Delivery::Forward(forward) => value.serialize_field("forward", forward)?,
        }
        value.end()
    }
}
impl<'de> Deserialize<'de> for Request {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            id: Uuid,
            source: String,
            #[serde(deserialize_with = "crate::codec::json_value::deserialize")]
            snapshot: Value,
            render_screen: Option<Screen>,
            album: Option<Box<AlbumTemplate>>,
            forward: Option<ForwardTemplate>,
        }
        let wire: Wire = crate::model::deserialize_tagged_map(deserializer)?;
        let delivery = match (wire.render_screen, wire.album, wire.forward) {
            (Some(screen), None, None) => Delivery::Screen(screen),
            (None, Some(album), None) => Delivery::Album(album),
            (None, None, Some(forward)) => Delivery::Forward(forward),
            _ => {
                return Err(serde::de::Error::custom(
                    "exactly one broadcast payload is required",
                ));
            }
        };
        Ok(Self {
            id: wire.id,
            source: wire.source,
            snapshot: wire.snapshot,
            delivery,
        })
    }
}

/// Exact generated intent for one recipient. Let the campaign dispatch it;
/// use it to inspect or resolve the corresponding journal.
pub enum RecipientCommand {
    Screen { scope: Box<Scope>, screen: Screen },
    Album(Box<album::Command>),
    Forward(Box<forwarding::Command>),
}

/// Cache campaign identity and reuse the JSON scratch space across recipients.
pub(super) struct RecipientIds<'a> {
    control: &'a Scope,
    prefix: Option<Sha256>,
    screen_viewport: Option<String>,
    bytes: Vec<u8>,
}

impl<'a> RecipientIds<'a> {
    pub(super) fn new(control: &'a Scope) -> Self {
        Self {
            control,
            prefix: None,
            screen_viewport: None,
            bytes: Vec::new(),
        }
    }

    pub(super) fn control(&self) -> &'a Scope {
        self.control
    }

    fn control_prefix(&mut self) -> Result<&Sha256, TransportError> {
        if self.prefix.is_none() {
            let mut prefix = Sha256::new();
            prefix.update(b"uigram.broadcast.recipient.v1\0");
            Self::add_frame(&mut prefix, &mut self.bytes, self.control)?;
            self.prefix = Some(prefix);
        }
        Ok(self.prefix.as_ref().expect("initialized control hash"))
    }

    fn screen_viewport(&mut self) -> Result<&str, TransportError> {
        if self.screen_viewport.is_none() {
            // The recipient target is already part of its Scope key.
            let digest = self.control_prefix()?.clone().finalize();
            self.screen_viewport = Some(crate::codec::prefixed_hex("broadcast-screen:", &digest));
        }
        Ok(self.screen_viewport.as_deref().expect("viewport cached"))
    }

    pub(super) fn operation_id(&mut self, target: &Target) -> Result<OperationId, TransportError> {
        let mut hash = self.control_prefix()?.clone();
        Self::add_frame(&mut hash, &mut self.bytes, target)?;
        let digest = hash.finalize();
        let mut id: [u8; 16] = digest[..16].try_into().expect("digest length");
        if id == [0; 16] {
            id[15] = 1;
        }
        Ok(OperationId(Uuid::from_bytes(id)))
    }

    fn add_frame(
        hash: &mut Sha256,
        bytes: &mut Vec<u8>,
        value: &impl Serialize,
    ) -> Result<(), TransportError> {
        bytes.clear();
        serde_json::to_writer(&mut *bytes, value)
            .map_err(|_| invalid("broadcast identity cannot be encoded"))?;
        hash.update((bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
        Ok(())
    }
}

impl Request {
    pub(super) fn same_submission(&self, other: &Self) -> Result<bool, TransportError> {
        if self.id != other.id
            || self.source != other.source
            || self.delivery != other.delivery
            || !crate::codec::json_values_equal(&self.snapshot, &other.snapshot)
        {
            return Ok(false);
        }
        // Derived equality misses signed zero in floats and JSON numbers.
        // Check only the remaining content with such fields rather than
        // encoding the whole screen or copying album/media payloads.
        match (&self.delivery, &other.delivery) {
            (Delivery::Screen(a), Delivery::Screen(b)) => {
                for (a, b) in a.messages.iter().zip(&b.messages) {
                    if !same_content_encoding(&a.content, &b.content)
                        .map_err(|_| invalid("could not compare immutable broadcast content"))?
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (Delivery::Album(_), Delivery::Album(_))
            | (Delivery::Forward(_), Delivery::Forward(_)) => Ok(true),
            _ => unreachable!("delivery variants already matched"),
        }
    }

    /// Frozen v1 derivation, independent of cursor keys and source pagination.
    /// Different audience keys for the same exact target yield the same ID.
    pub fn operation_id(
        &self,
        control: &Scope,
        target: &Target,
    ) -> Result<OperationId, TransportError> {
        self.validate_control(control)?;
        let mut ids = RecipientIds::new(control);
        self.checked_recipient_scope(target.clone(), &mut ids)?;
        ids.operation_id(target)
    }

    /// Derive the destination scope. Use it to inspect or resolve a screen's
    /// render journal; that viewport is reserved for this campaign.
    pub fn recipient_scope(
        &self,
        control: &Scope,
        target: Target,
    ) -> Result<Scope, TransportError> {
        self.validate_control(control)?;
        self.checked_recipient_scope(target, &mut RecipientIds::new(control))
    }

    /// Reconstruct the journal command using the exact stored recipient target.
    pub fn for_recipient(
        &self,
        control: &Scope,
        target: Target,
    ) -> Result<RecipientCommand, TransportError> {
        self.validate_control(control)?;
        self.validate_submission(control.bot)?;
        let mut ids = RecipientIds::new(control);
        let scope = self.checked_recipient_scope(target, &mut ids)?;
        let id = self.validate_delivery(&scope, &mut ids)?;
        self.build_recipient(scope, id, &mut ids)
    }

    /// The process already validated the full page (or the recovered active row).
    pub(super) fn for_validated_recipient(
        &self,
        target: Target,
        id: Option<OperationId>,
        ids: &mut RecipientIds<'_>,
    ) -> Result<RecipientCommand, TransportError> {
        if let Delivery::Forward(template) = &self.delivery {
            return Self::build_forward(template, target, id, ids);
        }
        let scope = self.build_recipient_scope(target, ids)?;
        self.build_recipient(scope, id, ids)
    }

    fn build_recipient(
        &self,
        scope: Scope,
        id: Option<OperationId>,
        ids: &mut RecipientIds<'_>,
    ) -> Result<RecipientCommand, TransportError> {
        match &self.delivery {
            Delivery::Screen(screen) => {
                let mut screen = screen.clone();
                for message in &mut screen.messages {
                    message.retention = crate::model::Retention::Retain;
                }
                Ok(RecipientCommand::Screen {
                    scope: Box::new(scope),
                    screen,
                })
            }
            Delivery::Album(template) => {
                let command = album::Command {
                    id: id.map_or_else(|| ids.operation_id(&scope.target), Ok)?,
                    scope,
                    protocol: template.protocol,
                    items: template.items.clone(),
                    options: template.options.clone(),
                    native: template.native.clone(),
                };
                Ok(RecipientCommand::Album(Box::new(command)))
            }
            Delivery::Forward(template) => Self::build_forward(template, scope.target, id, ids),
        }
    }

    fn build_forward(
        template: &ForwardTemplate,
        target: Target,
        id: Option<OperationId>,
        ids: &mut RecipientIds<'_>,
    ) -> Result<RecipientCommand, TransportError> {
        Ok(RecipientCommand::Forward(Box::new(forwarding::Command {
            id: id.map_or_else(|| ids.operation_id(&target), Ok)?,
            bot: ids.control.bot,
            source: template.source,
            destination: target,
            messages: template.messages.clone(),
            silent: template.silent,
            protect_content: template.protect_content,
            operation: template.operation.clone(),
        })))
    }

    /// The progress check already validated this request against the control scope.
    pub(super) fn validate_recipient(
        &self,
        target: &Target,
        ids: &mut RecipientIds<'_>,
    ) -> Result<Option<OperationId>, TransportError> {
        let scope = self.checked_recipient_scope(target.clone(), ids)?;
        self.validate_delivery(&scope, ids)
    }

    fn validate_delivery(
        &self,
        scope: &Scope,
        ids: &mut RecipientIds<'_>,
    ) -> Result<Option<OperationId>, TransportError> {
        let id = || ids.operation_id(&scope.target);
        match &self.delivery {
            Delivery::Screen(screen) => {
                Self::validate_screen_context(screen, scope)?;
                Ok(None)
            }
            Delivery::Album(template) => album::validate_destination(
                scope,
                template.protocol,
                &template.items,
                &template.options,
                &template.native,
                id,
            ),
            Delivery::Forward(template) => {
                template
                    .operation
                    .validate_destination(scope, &template.messages, id)
            }
        }
    }

    /// Only newly sourced rows must satisfy address canonicality; never
    /// rewrite the address (and thus the journal identity) of a frozen row.
    pub(super) fn validate_recipient_scope(
        &self,
        scope: &Scope,
        ids: &mut RecipientIds<'_>,
    ) -> Result<Option<OperationId>, TransportError> {
        Self::check_recipient_scope(scope)?;
        if matches!(
            scope.target,
            Target::Chat {
                peer: Peer::Channel(_),
                thread: Some(MessageId(1)),
                direct_topic: None,
                native_topic: None,
                ..
            }
        ) {
            return Err(invalid(
                "omit the thread ID for a broadcast to a channel's General topic",
            ));
        }
        self.validate_delivery(scope, ids)
    }

    pub(super) fn build_recipient_scope(
        &self,
        target: Target,
        ids: &mut RecipientIds<'_>,
    ) -> Result<Scope, TransportError> {
        let viewport = if matches!(self.delivery, Delivery::Screen(_)) {
            ids.screen_viewport()?.to_owned()
        } else {
            format!("broadcast:{}", self.id)
        };
        Ok(Scope {
            bot: ids.control.bot,
            target,
            owner: None,
            viewport,
        })
    }

    fn checked_recipient_scope(
        &self,
        target: Target,
        ids: &mut RecipientIds<'_>,
    ) -> Result<Scope, TransportError> {
        let scope = self.build_recipient_scope(target, ids)?;
        Self::check_recipient_scope(&scope)?;
        Ok(scope)
    }

    fn check_recipient_scope(scope: &Scope) -> Result<(), TransportError> {
        scope.validate().map_err(|e| invalid(&e.to_string()))?;
        if !matches!(scope.target, Target::Chat { .. }) {
            return Err(invalid("broadcast recipients must be chat destinations"));
        }
        Ok(())
    }

    fn validate_screen_context(screen: &Screen, scope: &Scope) -> Result<(), TransportError> {
        for message in &screen.messages {
            if message.options.ephemeral.is_some()
                && crate::model::EphemeralOptions::target_peer(&scope.target, true).is_none()
            {
                return Err(TransportError::Unsupported(
                    "ephemeral sends require a group; all operations exclude business and direct-message topics".into(),
                ));
            }
            message
                .validate_context(scope)
                .map_err(|e| invalid(&e.to_string()))?;
        }
        Ok(())
    }

    pub(super) fn matches_control_viewport(&self, control: &Scope) -> bool {
        let mut buffer = Uuid::encode_buffer();
        let id: &str = self.id.hyphenated().encode_lower(&mut buffer);
        control.viewport.strip_prefix(super::CONTROL_PREFIX) == Some(id)
    }

    pub(super) fn validate_control(&self, control: &Scope) -> Result<(), TransportError> {
        control.validate().map_err(|e| invalid(&e.to_string()))?;
        if self.id.is_nil() || !self.matches_control_viewport(control) {
            return Err(invalid(
                "request belongs to another broadcast control scope",
            ));
        }
        Ok(())
    }

    /// Full destination checks run for each complete page before its first send.
    /// Submission checks shape and immutable sources without inventing a target.
    pub(super) fn validate_submission(&self, bot: BotId) -> Result<(), TransportError> {
        if self.id.is_nil() || self.source.is_empty() || self.source.len() > 128 {
            return Err(invalid("invalid broadcast or recipient-source identity"));
        }
        match &self.delivery {
            Delivery::Screen(screen) => {
                screen.validate().map_err(|e| invalid(&e.to_string()))?;
                if screen.messages.is_empty() {
                    return Err(invalid("broadcast screen must contain a message"));
                }
                for message in &screen.messages {
                    if let Content::Geo(location) = &message.content {
                        location
                            .validate_send()
                            .map_err(|e| invalid(&e.to_string()))?;
                    }
                    immutable_message(message, bot)?;
                }
            }
            Delivery::Album(album) => {
                album::validate_template(
                    bot,
                    album.protocol,
                    &album.items,
                    &album.options,
                    &album.native,
                )?;
                album
                    .items
                    .iter()
                    .try_for_each(|item| immutable_media(&item.media, None))?;
            }
            Delivery::Forward(forward) => {
                forward
                    .operation
                    .validate_template(forward.source, &forward.messages)?;
                if let forwarding::Operation::CopyOne(options) = &forward.operation
                    && let Some(chat) = options.reply.as_ref().and_then(|reply| reply.chat)
                    && chat.bot_api_id().is_none()
                {
                    return Err(invalid(
                        "copy reply chat is outside the Bot API dialog ID range",
                    ));
                }
            }
        }
        Ok(())
    }
}

// Both inputs already compare equal with typed PartialEq.
fn same_content_encoding(a: &Content, b: &Content) -> Result<bool, serde_json::Error> {
    fn same_json<T: Serialize>(a: &T, b: &T) -> Result<bool, serde_json::Error> {
        crate::codec::matches_json(b, &serde_json::to_vec(a)?)
    }

    match a {
        Content::Text { .. }
        | Content::Contact(_)
        | Content::Game(_)
        | Content::Checklist(_)
        | Content::Widget(_)
        | Content::Media { .. }
        | Content::PaidMedia(_) => Ok(true),
        Content::Rich(a) => {
            let Content::Rich(b) = b else {
                unreachable!("content variants already matched");
            };
            same_json(&a.body, &b.body)
        }
        Content::Geo(_)
        | Content::Location { .. }
        | Content::Venue(_)
        | Content::Invoice(_)
        | Content::Poll(_) => same_json(a, b),
    }
}

fn immutable_message(message: &Message, bot: BotId) -> Result<(), TransportError> {
    if let Content::Rich(rich) = &message.content
        && !matches!(rich.body, crate::rich::Body::Blocks(_))
    {
        return Err(invalid(
            "rich broadcasts require structured blocks with explicit immutable attachments",
        ));
    }
    message
        .content
        .media_items()
        .try_for_each(|media| immutable_media(media, Some(bot)))
}

// Album template validation already checked the issuing bot and protocol.
fn immutable_media(media: &Media, screen_bot: Option<BotId>) -> Result<(), TransportError> {
    for source in media.sources() {
        let issuer = match source {
            MediaSource::File(_) | MediaSource::Url(_) => {
                return Err(invalid(
                    "snapshot broadcast media into immutable assets, bytes or reusable references first",
                ));
            }
            MediaSource::Stored(_) | MediaSource::Bytes { .. } => continue,
            MediaSource::Reference(reference) => reference.bot,
            MediaSource::BotApi(file) => file.bot,
        };
        if screen_bot.is_some_and(|bot| issuer != bot) {
            return Err(invalid("broadcast media reference belongs to another bot"));
        }
    }
    if screen_bot.is_some_and(|bot| {
        media
            .options
            .attached_stickers
            .iter()
            .any(|reference| reference.bot != bot)
    }) {
        return Err(invalid("broadcast media reference belongs to another bot"));
    }
    Ok(())
}
