//! Sticker-set management with durable mutations and protocol-bound file identities.
use crate::{
    event::RawFormat,
    model::{BotApiFile, BotId, MediaKind, MediaReference, MediaSource, Peer, UserId},
    operation,
    reaction::CustomEmojiId,
    receipt::{HttpObject, Protocol},
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use tokio_util::sync::CancellationToken;

mod icons;
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) mod upload;
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) use icons::MAX_TOPIC_ICONS;
pub use icons::{TopicIconsQuery, TopicIconsResult};
pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_SET_STICKERS: usize = 200;
pub(crate) const MAX_EMOJI_IDS: usize = 200;
pub(crate) const MAX_STICKER_ASSOCIATIONS: usize = 128;
pub(crate) const MAX_STICKER_LABEL_BYTES: usize = 1024;

pub(crate) fn http_result<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    crate::receipt::http_success(bytes).ok_or_else(uncertain)
}

#[derive(Deserialize)]
pub(crate) struct HttpFile {
    pub(crate) file_id: String,
    pub(crate) file_unique_id: String,
}
pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("sticker operation lacks a matching confirmation".into())
}
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => {
            TransportError::Retryable("sticker preparation or read interrupted".into())
        }
        other => other,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    Static,
    Animated,
    Video,
}
impl Format {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Static => "static",
            Self::Animated => "animated",
            Self::Video => "video",
        }
    }
    pub fn max_bytes(self, thumbnail: bool) -> u64 {
        if thumbnail {
            return if self == Self::Static {
                128 * 1024
            } else {
                32 * 1024
            };
        }
        match self {
            Self::Static => 512 * 1024,
            Self::Animated => 64 * 1024,
            Self::Video => 256 * 1024,
        }
    }
    pub fn mime_type(self, filename: &str) -> &'static str {
        match self {
            Self::Static if has_extension(filename, b".png") => "image/png",
            Self::Static => "image/webp",
            Self::Animated => "application/x-tgsticker",
            Self::Video => "video/webm",
        }
    }
}

fn has_extension(filename: &str, extension: &[u8]) -> bool {
    filename
        .len()
        .checked_sub(extension.len())
        .is_some_and(|start| filename.as_bytes()[start..].eq_ignore_ascii_case(extension))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Regular,
    Mask,
    CustomEmoji,
}
impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Regular => "regular",
            Self::Mask => "mask",
            Self::CustomEmoji => "custom_emoji",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaskPoint {
    Forehead,
    Eyes,
    Mouth,
    Chin,
}
/// Sticker coordinates. Equality uses the wire bits of each coordinate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaskPosition {
    pub point: MaskPoint,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub x_shift: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub y_shift: f64,
    #[serde(serialize_with = "crate::codec::serialize_finite")]
    pub scale: f64,
}

impl PartialEq for MaskPosition {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            point,
            x_shift,
            y_shift,
            scale,
        } = self;
        *point == other.point
            && x_shift.to_bits() == other.x_shift.to_bits()
            && y_shift.to_bits() == other.y_shift.to_bits()
            && scale.to_bits() == other.scale.to_bits()
    }
}

impl Eq for MaskPosition {}

impl MaskPosition {
    pub fn validate(&self) -> Result<(), TransportError> {
        if !self.x_shift.is_finite()
            || !self.y_shift.is_finite()
            || !self.scale.is_finite()
            || self.scale <= 0.0
        {
            return Err(invalid("invalid sticker mask coordinates"));
        }
        Ok(())
    }
}

/// Reusable references are scoped to the authenticated bot and protocol.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Remote {
    Native {
        reference: MediaReference,
        /// Retained source for refreshing expired credentials after a definite rejection.
        set: Option<SetId>,
    },
    BotApi(BotApiFile),
}
impl Remote {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        match self {
            Self::Native { reference, set } => {
                if let Some(set) = set {
                    set.validate(protocol)?;
                }
                validate_native_reference(reference, bot, protocol)
            }
            Self::BotApi(file) => validate_http_file(file, bot, protocol),
        }
    }
    pub fn source(&self) -> MediaSource {
        match self {
            Self::Native { reference, .. } => MediaSource::Reference(reference.clone()),
            Self::BotApi(v) => MediaSource::BotApi(v.clone()),
        }
    }
    /// Reuse a sticker while preserving its native refresh origin.
    pub fn file(&self, format: Format) -> File {
        File {
            format,
            source: self.source(),
            origin_set: match self {
                Self::Native { set, .. } => set.clone(),
                Self::BotApi(_) => None,
            },
        }
    }
}

fn invalid_remote() -> TransportError {
    invalid("sticker reference belongs to another bot/protocol or is malformed")
}

pub(crate) fn validate_native_reference(
    reference: &MediaReference,
    bot: BotId,
    protocol: Protocol,
) -> Result<(), TransportError> {
    (protocol == Protocol::Native
        && bot.0 > 0
        && reference.bot == bot
        && reference.kind == MediaKind::Sticker
        && reference.id != 0
        && reference.access_hash != 0
        && reference.dc_id > 0
        && !reference.file_reference.is_empty()
        && reference.file_reference.len() <= 4096
        && reference.photo_size.is_none()
        && reference
            .origin
            .is_none_or(|(peer, id)| peer.bare_id() > 0 && id.0 > 0))
    .then_some(())
    .ok_or_else(invalid_remote)
}

pub(crate) fn validate_http_file(
    file: &BotApiFile,
    bot: BotId,
    protocol: Protocol,
) -> Result<(), TransportError> {
    (protocol == Protocol::BotApi
        && bot.0 > 0
        && file.bot == bot
        && file.kind == MediaKind::Sticker
        && valid_file_id(&file.file_id)
        && file.file_unique_id.as_deref().is_none_or(valid_file_id))
    .then_some(())
    .ok_or_else(invalid_remote)
}

fn valid_file_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 4096 && !id.chars().any(char::is_control)
}

/// Paths are intentionally rejected: journaled fresh uploads use immutable bytes
/// or a verified asset. Static URLs are fetched by Telegram and may change remotely.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct File {
    pub format: Format,
    pub source: MediaSource,
    /// Applies only to a native reference; fresh files have no set origin yet.
    #[serde(default)]
    pub origin_set: Option<SetId>,
}
impl File {
    pub fn new(format: Format, source: MediaSource) -> Self {
        Self {
            format,
            source,
            origin_set: None,
        }
    }

    pub fn as_ref(&self) -> FileRef<'_> {
        FileRef {
            format: self.format,
            source: &self.source,
            origin_set: self.origin_set.as_ref(),
        }
    }

    pub fn validate(
        &self,
        bot: BotId,
        protocol: Protocol,
        thumbnail: bool,
    ) -> Result<(), TransportError> {
        self.as_ref().validate(bot, protocol, thumbnail)
    }

    pub fn fresh(&self) -> bool {
        self.as_ref().fresh()
    }
}

/// Borrowed sticker input for preflight and wire mapping. Durable commands use [`File`].
#[derive(Debug, Clone, Copy)]
pub struct FileRef<'a> {
    pub format: Format,
    pub source: &'a MediaSource,
    /// Set origin for a native reusable reference, if known.
    pub origin_set: Option<&'a SetId>,
}

impl<'a> FileRef<'a> {
    pub fn new(format: Format, source: &'a MediaSource) -> Self {
        Self {
            format,
            source,
            origin_set: None,
        }
    }

    /// Filename of a fresh upload; reusable references and URLs have none.
    pub fn filename(self) -> Option<&'a str> {
        match self.source {
            MediaSource::Bytes { filename, .. } => Some(filename),
            MediaSource::Stored(asset) => Some(&asset.filename),
            _ => None,
        }
    }

    pub fn validate(
        self,
        bot: BotId,
        protocol: Protocol,
        thumbnail: bool,
    ) -> Result<(), TransportError> {
        if let Some(set) = self.origin_set {
            if protocol != Protocol::Native || !matches!(self.source, MediaSource::Reference(_)) {
                return Err(invalid("sticker set origin requires a native reference"));
            }
            set.validate(protocol)?;
        }
        let filename = match self.source {
            MediaSource::Bytes { data, filename } => {
                if data.is_empty() || data.len() as u64 > self.format.max_bytes(thumbnail) {
                    return Err(invalid("sticker upload exceeds size limit or is empty"));
                }
                crate::asset::validate_filename(filename).map_err(invalid)?;
                Some(filename.as_str())
            }
            MediaSource::Stored(v) => {
                v.validate().map_err(invalid)?;
                if v.size == 0 || v.size > self.format.max_bytes(thumbnail) {
                    return Err(invalid("sticker asset exceeds size limit or is empty"));
                }
                Some(v.filename.as_str())
            }
            MediaSource::Reference(v) => return validate_native_reference(v, bot, protocol),
            MediaSource::BotApi(v) => return validate_http_file(v, bot, protocol),
            MediaSource::Url(value) => {
                let url = url::Url::parse(value).map_err(|_| invalid("invalid sticker URL"))?;
                if self.format != Format::Static
                    || value.len() > 8192
                    || !matches!(url.scheme(), "http" | "https")
                    || url.host_str().is_none()
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || value.chars().any(char::is_control)
                {
                    return Err(invalid("only static stickers accept an HTTP(S) URL"));
                }
                None
            }
            MediaSource::File(_) => {
                return Err(invalid(
                    "import mutable sticker paths into Assets before journaling",
                ));
            }
        };
        if let Some(name) = filename {
            let has = |ext: &[u8]| has_extension(name, ext);
            let valid = match self.format {
                Format::Static => has(b".webp") || has(b".png"),
                Format::Animated => has(b".tgs"),
                Format::Video => has(b".webm"),
            };
            if !valid {
                return Err(invalid(
                    "sticker filename does not match its declared format",
                ));
            }
        }
        Ok(())
    }
    pub fn fresh(self) -> bool {
        matches!(
            self.source,
            MediaSource::Bytes { .. } | MediaSource::Stored(_)
        )
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SetId {
    Name(String),
    Native { id: i64, access_hash: i64 },
}
/// Non-owning selector for inspecting actions and matching observations.
/// Use [`SetId`] to retain an identity in a command or refresh context.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SetIdRef<'a> {
    Name(&'a str),
    Native { id: i64, access_hash: i64 },
}
impl std::fmt::Debug for SetId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.as_ref(), f)
    }
}
impl std::fmt::Debug for SetIdRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Name(name) => f.debug_tuple("Name").field(name).finish(),
            Self::Native { id, .. } => f
                .debug_struct("Native")
                .field("id", id)
                .finish_non_exhaustive(),
        }
    }
}
fn name_valid(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.as_bytes()[0].is_ascii_alphabetic()
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !name.contains("__")
}
impl SetId {
    pub fn as_ref(&self) -> SetIdRef<'_> {
        match self {
            Self::Name(name) => SetIdRef::Name(name),
            Self::Native { id, access_hash } => SetIdRef::Native {
                id: *id,
                access_hash: *access_hash,
            },
        }
    }

    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        self.as_ref().validate(protocol)
    }
}
impl SetIdRef<'_> {
    pub fn into_owned(self) -> SetId {
        match self {
            Self::Name(name) => SetId::Name(name.to_owned()),
            Self::Native { id, access_hash } => SetId::Native { id, access_hash },
        }
    }

    pub fn validate(self, protocol: Protocol) -> Result<(), TransportError> {
        if match self {
            Self::Name(n) => name_valid(n),
            Self::Native { id, access_hash } => {
                protocol == Protocol::Native && id != 0 && access_hash != 0
            }
        } {
            Ok(())
        } else {
            Err(invalid("invalid sticker-set identity or protocol"))
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Set {
    pub id: SetId,
    pub kind: Kind,
}

fn emojis_valid(values: &[String]) -> bool {
    (1..=20).contains(&values.len())
        && values
            .iter()
            .all(|s| !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control))
}
fn keywords_valid(values: &[String], protocol: Protocol) -> bool {
    values.len() <= 20
        && values.iter().map(|s| s.chars().count()).sum::<usize>() <= 64
        && values.iter().all(|s| {
            !s.is_empty()
                && !s.chars().any(char::is_control)
                && (protocol != Protocol::Native || !s.contains(','))
        })
}
fn title_valid(title: &str) -> bool {
    (1..=64).contains(&title.chars().count()) && !title.chars().any(char::is_control)
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Input {
    pub file: File,
    pub emojis: Vec<String>,
    pub keywords: Vec<String>,
    pub mask_position: Option<MaskPosition>,
}
impl Input {
    pub fn validate(
        &self,
        bot: BotId,
        protocol: Protocol,
        kind: Kind,
    ) -> Result<(), TransportError> {
        self.file.validate(bot, protocol, false)?;
        if !emojis_valid(&self.emojis)
            || !keywords_valid(&self.keywords, protocol)
            || (kind == Kind::Mask && !self.keywords.is_empty())
            || (kind != Kind::Mask && self.mask_position.is_some())
        {
            return Err(invalid("invalid sticker emojis, keywords or mask metadata"));
        }
        if let Some(mask) = &self.mask_position {
            mask.validate()?;
        }
        Ok(())
    }
}

/// Metadata changes are individual operations: the HTTP API does not provide an
/// atomic combined emoji/keyword/mask edit. Ownership is enforced by Telegram.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Action {
    Upload {
        owner: UserId,
        file: File,
    },
    Create {
        owner: UserId,
        name: String,
        bot_username: String,
        title: String,
        kind: Kind,
        needs_repainting: bool,
        stickers: Vec<Input>,
    },
    Add {
        owner: UserId,
        set: Set,
        sticker: Input,
    },
    Replace {
        owner: UserId,
        set: Set,
        old: Remote,
        sticker: Input,
    },
    Move {
        sticker: Remote,
        position: u32,
    },
    Remove {
        sticker: Remote,
    },
    SetEmoji {
        sticker: Remote,
        emojis: Vec<String>,
    },
    SetKeywords {
        sticker: Remote,
        keywords: Vec<String>,
    },
    SetMask {
        sticker: Remote,
        position: Option<MaskPosition>,
    },
    Rename {
        set: SetId,
        title: String,
    },
    DeleteSet {
        set: SetId,
    },
    Thumbnail {
        owner: UserId,
        set: Set,
        format: Format,
        source: Option<MediaSource>,
    },
    CustomEmojiThumbnail {
        set: SetId,
        emoji: Option<CustomEmojiId>,
    },
    /// Assign a supergroup's sticker set; None removes the association, not the set.
    ChatSet {
        chat: Peer,
        set: Option<SetId>,
    },
}
impl Action {
    pub fn owner(&self) -> Option<UserId> {
        match self {
            Self::Upload { owner, .. }
            | Self::Create { owner, .. }
            | Self::Add { owner, .. }
            | Self::Replace { owner, .. }
            | Self::Thumbnail { owner, .. } => Some(*owner),
            _ => None,
        }
    }
    /// The set directly managed by the action, excluding chat assignment.
    pub fn set(&self) -> Option<SetIdRef<'_>> {
        match self {
            Self::Create { name, .. } => Some(SetIdRef::Name(name)),
            Self::Add { set, .. } | Self::Replace { set, .. } | Self::Thumbnail { set, .. } => {
                Some(set.id.as_ref())
            }
            Self::Rename { set, .. }
            | Self::DeleteSet { set }
            | Self::CustomEmojiThumbnail { set, .. } => Some(set.as_ref()),
            _ => None,
        }
    }
    pub fn target(&self) -> Option<&Remote> {
        match self {
            Self::Replace { old, .. } => Some(old),
            Self::Move { sticker, .. }
            | Self::Remove { sticker }
            | Self::SetEmoji { sticker, .. }
            | Self::SetKeywords { sticker, .. }
            | Self::SetMask { sticker, .. } => Some(sticker),
            _ => None,
        }
    }
    pub fn inputs(&self) -> &[Input] {
        match self {
            Self::Create { stickers, .. } => stickers,
            Self::Add { sticker, .. } | Self::Replace { sticker, .. } => {
                std::slice::from_ref(sticker)
            }
            _ => &[],
        }
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    pub action: Action,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.id.0.is_nil()
            || bot.0 <= 0
            || self.bot != bot
            || self.protocol != protocol
            || self.action.owner().is_some_and(|id| id.0 <= 0)
        {
            return Err(invalid("invalid sticker operation identity"));
        }
        if let Some(set) = self.action.set() {
            set.validate(protocol)?;
        }
        if let Some(target) = self.action.target() {
            target.validate(bot, protocol)?;
        }
        match &self.action {
            Action::ChatSet { chat, set } => {
                if !matches!(chat, Peer::Channel(id) if *id > 0) {
                    return Err(invalid("group sticker assignment requires a supergroup"));
                }
                if let Some(set) = set {
                    set.validate(protocol)?;
                }
            }
            Action::Upload { file, .. } => {
                file.validate(bot, protocol, false)?;
                if !file.fresh() {
                    return Err(invalid("sticker upload requires fresh bytes or an asset"));
                }
            }
            Action::Create {
                name,
                bot_username,
                title,
                kind,
                needs_repainting,
                stickers,
                ..
            } => {
                if !(5..=32).contains(&bot_username.len())
                    || !bot_username
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_')
                    || !bot_username.as_bytes()[bot_username.len() - 3..]
                        .eq_ignore_ascii_case(b"bot")
                    || !name
                        .len()
                        .checked_sub(bot_username.len() + 4)
                        .is_some_and(|at| {
                            name.as_bytes()[at..at + 4].eq_ignore_ascii_case(b"_by_")
                                && name.as_bytes()[at + 4..]
                                    .eq_ignore_ascii_case(bot_username.as_bytes())
                        })
                    || !title_valid(title)
                    || !(1..=50).contains(&stickers.len())
                    || (*needs_repainting && *kind != Kind::CustomEmoji)
                {
                    return Err(invalid("invalid new sticker-set definition"));
                }
                for item in stickers {
                    item.validate(bot, protocol, *kind)?;
                }
            }
            Action::Add { set, sticker, .. } | Action::Replace { set, sticker, .. } => {
                sticker.validate(bot, protocol, set.kind)?
            }
            Action::Remove {
                sticker: Remote::Native { set: None, .. },
            } => {
                return Err(invalid("native sticker removal requires its set identity"));
            }
            Action::Move { position, .. } if *position > i32::MAX as u32 => {
                return Err(invalid("sticker position exceeds protocol range"));
            }
            Action::SetEmoji { emojis, .. } if !emojis_valid(emojis) => {
                return Err(invalid("stickers require one to twenty emojis"));
            }
            Action::SetKeywords { keywords, .. } if !keywords_valid(keywords, protocol) => {
                return Err(invalid("invalid sticker keywords"));
            }
            Action::SetMask {
                position: Some(v), ..
            } => v.validate()?,
            Action::Rename { title, .. } if !title_valid(title) => {
                return Err(invalid("invalid sticker-set title"));
            }
            Action::Thumbnail {
                set,
                format,
                source,
                ..
            } => {
                if set.kind == Kind::CustomEmoji {
                    return Err(invalid("custom emoji sets use an emoji thumbnail identity"));
                }
                if let Some(source) = source {
                    FileRef::new(*format, source).validate(bot, protocol, true)?;
                }
            }
            Action::CustomEmojiThumbnail {
                emoji: Some(id), ..
            } => validate_emoji_id_with_sign(id, protocol)?,
            _ => {}
        }
        Ok(())
    }
}
pub(crate) fn validate_emoji_id(
    id: &CustomEmojiId,
    protocol: Protocol,
) -> Result<(), TransportError> {
    let valid = match id {
        CustomEmojiId::Mtproto(id) => protocol == Protocol::Native && *id != 0,
        CustomEmojiId::BotApi(id) => {
            protocol == Protocol::BotApi
                && !id.is_empty()
                && id.len() <= 32
                && id.bytes().all(|b| b.is_ascii_digit())
                && id.parse::<u64>().is_ok_and(|v| v != 0)
        }
    };
    if valid {
        Ok(())
    } else {
        Err(invalid("invalid sticker custom emoji identity"))
    }
}

fn validate_queried_emoji_id(id: &CustomEmojiId, protocol: Protocol) -> Result<(), TransportError> {
    // getCustomEmojiStickers uses TDLib's to_integer_safe<int64>, not the
    // permissive to_integer<int64> used by thumbnail and emoji-status setters.
    if let CustomEmojiId::BotApi(id) = id {
        let digits = id.strip_prefix('-').unwrap_or(id);
        if protocol == Protocol::BotApi
            && id.len() <= 20
            && matches!(digits.as_bytes().first(), Some(b'1'..=b'9'))
            && digits.bytes().all(|b| b.is_ascii_digit())
            && id.parse::<i64>().is_ok()
        {
            return Ok(());
        }
        return Err(invalid("invalid sticker custom emoji identity"));
    }
    validate_emoji_id(id, protocol)
}

fn validate_emoji_id_with_sign(
    id: &CustomEmojiId,
    protocol: Protocol,
) -> Result<(), TransportError> {
    if matches!(id, CustomEmojiId::BotApi(id) if id.starts_with('-')) {
        validate_queried_emoji_id(id, protocol)
    } else {
        validate_emoji_id(id, protocol)
    }
}

impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "sticker:";
    const VIEWPORT: &'static str = "sticker";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 6 + 128 * 1024;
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
    fn validate_at(&self, _now: u64) -> Result<(), TransportError> {
        Ok(())
    }
}

/// Missing HTTP associations are `None`, never invented from the primary emoji.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Sticker {
    pub file: Remote,
    pub format: Option<Format>,
    pub kind: Kind,
    pub emoji: Option<String>,
    pub emojis: Option<Vec<String>>,
    pub keywords: Option<Vec<String>>,
    pub mask_position: Option<MaskPosition>,
    pub custom_emoji_id: Option<CustomEmojiId>,
    pub width: Option<i32>,
    pub height: Option<i32>,
}
impl Sticker {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.file.validate(bot, protocol)?;
        if self
            .emoji
            .as_ref()
            .is_some_and(|s| s.len() > MAX_STICKER_LABEL_BYTES)
            || self
                .emojis
                .as_ref()
                .is_some_and(|v| !observed_associations_valid(v))
            || self
                .keywords
                .as_ref()
                .is_some_and(|v| !observed_associations_valid(v))
            || self.width.is_some_and(|v| v <= 0)
            || self.height.is_some_and(|v| v <= 0)
            || (self.kind == Kind::CustomEmoji) != self.custom_emoji_id.is_some()
            || (self.kind != Kind::Mask && self.mask_position.is_some())
        {
            return Err(invalid("invalid sticker metadata"));
        }
        if let Some(mask) = &self.mask_position {
            mask.validate()?;
        }
        if let Some(id) = &self.custom_emoji_id {
            validate_emoji_id_with_sign(id, protocol)?;
            if let (CustomEmojiId::Mtproto(id), Remote::Native { reference, .. }) = (id, &self.file)
                && *id != reference.id
            {
                return Err(invalid("custom emoji and document identities disagree"));
            }
        }
        Ok(())
    }
}

pub(crate) fn observed_associations_valid(values: &[String]) -> bool {
    values.len() <= MAX_STICKER_ASSOCIATIONS
        && values.iter().all(|s| s.len() <= MAX_STICKER_LABEL_BYTES)
}

#[derive(Default)]
struct StickerIdentities<'a> {
    native_ids: BTreeSet<i64>,
    file_ids: BTreeSet<&'a str>,
    unique_ids: BTreeSet<&'a str>,
    emoji_ids: BTreeSet<&'a CustomEmojiId>,
}

impl<'a> StickerIdentities<'a> {
    fn insert(&mut self, sticker: &'a Sticker) -> bool {
        match &sticker.file {
            Remote::Native { reference, .. } => self.native_ids.insert(reference.id),
            Remote::BotApi(file) => {
                self.file_ids.insert(&file.file_id)
                    && file
                        .file_unique_id
                        .as_deref()
                        .is_none_or(|id| self.unique_ids.insert(id))
                    && sticker
                        .custom_emoji_id
                        .as_ref()
                        .is_none_or(|id| self.emoji_ids.insert(id))
            }
        }
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SetSnapshot {
    pub bot: BotId,
    pub protocol: Protocol,
    pub name: String,
    pub title: String,
    pub native_id: Option<(i64, i64)>,
    pub kind: Kind,
    pub needs_repainting: Option<bool>,
    pub hash: Option<i32>,
    pub stickers: Vec<Sticker>,
    pub raw: RawResponse,
}
pub(crate) fn raw_valid(raw: &RawResponse, protocol: Protocol) -> bool {
    !raw.bytes.is_empty()
        && raw.bytes.len() <= MAX_RESPONSE_BYTES
        && matches!(
            (&raw.format, protocol),
            (RawFormat::BotApi, Protocol::BotApi)
                | (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
        )
}
impl SetSnapshot {
    pub fn matches(&self, id: SetIdRef<'_>) -> bool {
        match id {
            SetIdRef::Name(name) => name.eq_ignore_ascii_case(&self.name),
            SetIdRef::Native { id, access_hash } => self.native_id == Some((id, access_hash)),
        }
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.bot.0 <= 0
            || !name_valid(&self.name)
            || !title_valid(&self.title)
            || self.stickers.len() > MAX_SET_STICKERS
            || !raw_valid(&self.raw, self.protocol)
            || (self.protocol == Protocol::Native
                && (self.native_id.is_none_or(|(id, hash)| id == 0 || hash == 0)
                    || self.hash.is_none()))
            || (self.protocol == Protocol::BotApi
                && (self.native_id.is_some() || self.hash.is_some()))
        {
            return Err(invalid("invalid sticker-set observation"));
        }
        let mut identities = StickerIdentities::default();
        for sticker in &self.stickers {
            sticker.validate(self.bot, self.protocol)?;
            if let Remote::Native { set: Some(id), .. } = &sticker.file
                && !self.matches(id.as_ref())
            {
                return Err(invalid("sticker origin disagrees with observed set"));
            }
            if !identities.insert(sticker) {
                return Err(invalid("duplicate sticker in observed set"));
            }
            if sticker.kind != self.kind {
                return Err(invalid("sticker kind disagrees with set"));
            }
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Confirmation {
    Uploaded {
        file: Remote,
        raw: RawResponse,
    },
    /// HTTP mutations and native deletion/chat assignment return only an acknowledgement.
    Accepted {
        raw: RawResponse,
    },
    Set(Box<SetSnapshot>),
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub confirmation: Confirmation,
}
impl Outcome {
    /// Typed native upload and set receipts require a matching TL decoder.
    pub fn validate(&self) -> Result<(), TransportError> {
        self.validate_projection()?;
        match &self.confirmation {
            #[cfg(feature = "telegram")]
            Confirmation::Uploaded {
                file: file @ Remote::Native { .. },
                raw,
            } => crate::telegram::sticker::validate_upload_evidence(self.command.bot, file, raw),
            #[cfg(feature = "telegram")]
            Confirmation::Set(set) => {
                crate::telegram::sticker::validate_set_evidence(&self.command, set)
            }
            #[cfg(not(feature = "telegram"))]
            Confirmation::Uploaded {
                file: Remote::Native { .. },
                ..
            }
            | Confirmation::Set(_) => Err(uncertain()),
            _ => Ok(()),
        }
    }

    pub(crate) fn validate_projection(&self) -> Result<(), TransportError> {
        let c = &self.command;
        c.validate(c.bot, c.protocol).map_err(|_| uncertain())?;
        match &self.confirmation {
            Confirmation::Uploaded { file, raw }
                if matches!(c.action, Action::Upload { .. }) && raw_valid(raw, c.protocol) =>
            {
                file.validate(c.bot, c.protocol).map_err(|_| uncertain())?;
                if let Remote::BotApi(file) = file {
                    let HttpObject(evidence) = http_result::<HttpObject<HttpFile>>(&raw.bytes)?;
                    if file.file_id != evidence.file_id
                        || file.file_unique_id.as_ref() != Some(&evidence.file_unique_id)
                    {
                        return Err(uncertain());
                    }
                }
                Ok(())
            }
            Confirmation::Accepted { raw }
                if !matches!(c.action, Action::Upload { .. })
                    && (c.protocol == Protocol::BotApi
                        || matches!(
                            c.action,
                            Action::DeleteSet { .. } | Action::ChatSet { .. }
                        ))
                    && raw_valid(raw, c.protocol) =>
            {
                if match c.protocol {
                    Protocol::BotApi => http_result::<bool>(&raw.bytes)?,
                    Protocol::Native => raw.bytes.as_ref() == 0x9972_75b5u32.to_le_bytes(), // boolTrue
                } {
                    Ok(())
                } else {
                    Err(uncertain())
                }
            }
            Confirmation::Set(set)
                if c.protocol == Protocol::Native
                    && !matches!(
                        c.action,
                        Action::Upload { .. } | Action::DeleteSet { .. } | Action::ChatSet { .. }
                    ) =>
            {
                set.validate().map_err(|_| uncertain())?;
                if set.bot != c.bot
                    || set.protocol != c.protocol
                    || c.action.set().is_some_and(|id| !set.matches(id))
                {
                    return Err(uncertain());
                }
                let expected_kind = match &c.action {
                    Action::Create { kind, .. } => Some(*kind),
                    Action::Add { set, .. }
                    | Action::Replace { set, .. }
                    | Action::Thumbnail { set, .. } => Some(set.kind),
                    Action::CustomEmojiThumbnail { .. } => Some(Kind::CustomEmoji),
                    _ => None,
                };
                if expected_kind.is_some_and(|kind| kind != set.kind) {
                    return Err(uncertain());
                }
                if let Action::Create { title, .. } | Action::Rename { title, .. } = &c.action
                    && title != &set.title
                {
                    return Err(uncertain());
                }
                let native_id = |sticker: &Sticker| match &sticker.file {
                    Remote::Native { reference, .. } => reference.id,
                    Remote::BotApi(_) => unreachable!("validated native sticker set"),
                };
                match &c.action {
                    Action::Create {
                        needs_repainting,
                        stickers,
                        ..
                    } => {
                        if set.needs_repainting != Some(*needs_repainting)
                            || set.stickers.len() != stickers.len()
                            || stickers.iter().zip(&set.stickers).any(|(input, observed)| {
                                matches!(&input.file.source, MediaSource::Reference(reference)
                                    if reference.id != native_id(observed))
                            })
                        {
                            return Err(uncertain());
                        }
                    }
                    Action::Add { sticker, .. } | Action::Replace { sticker, .. }
                        if matches!(&sticker.file.source, MediaSource::Reference(reference)
                            if !set.stickers.iter().any(|observed| native_id(observed) == reference.id)) =>
                    {
                        return Err(uncertain());
                    }
                    _ => {}
                }
                if let Some(Remote::Native {
                    reference: target,
                    set: origin,
                }) = c.action.target()
                {
                    if origin.as_ref().is_some_and(|id| !set.matches(id.as_ref())) {
                        return Err(uncertain());
                    }
                    let index = set.stickers.iter().position(|s| native_id(s) == target.id);
                    match &c.action {
                        Action::Remove { .. } if index.is_some() => return Err(uncertain()),
                        Action::Move { position, .. } if index != Some(*position as usize) => {
                            return Err(uncertain());
                        }
                        Action::Replace { sticker, .. }
                            if index.is_some()
                                && matches!(&sticker.file.source, MediaSource::Reference(reference)
                                    if reference.id != target.id) =>
                        {
                            return Err(uncertain());
                        }
                        Action::SetMask { position, .. }
                            if !index.is_some_and(|i| {
                                let observed = &set.stickers[i];
                                observed.kind == Kind::Mask && &observed.mask_position == position
                            }) =>
                        {
                            return Err(uncertain());
                        }
                        Action::SetEmoji { emojis, .. }
                            if !index.is_some_and(|i| {
                                matches_metadata(&set.stickers[i].emojis, emojis)
                            }) =>
                        {
                            return Err(uncertain());
                        }
                        Action::SetKeywords { keywords, .. }
                            if !index.is_some_and(|i| {
                                let observed = &set.stickers[i];
                                observed.kind != Kind::Mask
                                    && matches_metadata(&observed.keywords, keywords)
                            }) =>
                        {
                            return Err(uncertain());
                        }
                        _ => {}
                    }
                }
                Ok(())
            }
            _ => Err(uncertain()),
        }
    }
}

// Telegram groups associations by emoji rather than preserving command order.
fn matches_metadata(observed: &Option<Vec<String>>, expected: &[String]) -> bool {
    observed.as_ref().is_some_and(|observed| {
        expected.iter().all(|value| observed.contains(value))
            && observed.iter().all(|value| expected.contains(value))
    })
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
        true
    }
    fn has_deliveries(&self) -> bool {
        true
    }
    fn preserves(&self, previous: &Self) -> bool {
        self == previous
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetQuery {
    pub bot: BotId,
    pub protocol: Protocol,
    pub set: SetId,
    pub hash: Option<i32>,
}
impl SetQuery {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0
            || self.bot != bot
            || self.protocol != protocol
            || (protocol == Protocol::BotApi && self.hash.is_some())
        {
            return Err(invalid("invalid sticker-set query"));
        }
        self.set.validate(protocol)
    }
}

pub(crate) fn conditional_hash(hash: Option<i32>) -> bool {
    hash.is_some_and(|hash| hash != 0)
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SetResult {
    Full(Box<SetSnapshot>),
    NotModified { query: SetQuery, raw: RawResponse },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmojiQuery {
    pub bot: BotId,
    pub protocol: Protocol,
    pub ids: Vec<CustomEmojiId>,
}
impl EmojiQuery {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0
            || self.bot != bot
            || self.protocol != protocol
            || self.ids.len() > MAX_EMOJI_IDS
        {
            return Err(invalid("invalid custom emoji query"));
        }
        for id in &self.ids {
            validate_queried_emoji_id(id, protocol)?;
        }
        Ok(())
    }

    pub(crate) fn validate_emoji_stickers(
        &self,
        requested: &BTreeSet<&CustomEmojiId>,
        stickers: &[Sticker],
    ) -> Result<(), TransportError> {
        let mut identities = StickerIdentities::default();
        for sticker in stickers {
            sticker.validate(self.bot, self.protocol)?;
            let id = sticker
                .custom_emoji_id
                .as_ref()
                .ok_or_else(|| invalid("custom emoji identity missing"))?;
            if !requested.contains(id) || !identities.insert(sticker) {
                return Err(invalid("unrequested or duplicate custom emoji"));
            }
        }
        Ok(())
    }

    #[cfg(feature = "telegram")]
    pub(crate) fn distinct_ids(&self) -> impl Iterator<Item = &CustomEmojiId> {
        let mut seen = BTreeSet::new();
        self.ids.iter().filter(move |id| seen.insert(*id))
    }
}
/// Only usable stickers are projected; omissions do not establish deletion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EmojiResult {
    pub query: EmojiQuery,
    pub stickers: Vec<Sticker>,
    pub raw: RawResponse,
}
impl EmojiResult {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.query.validate(self.query.bot, self.query.protocol)?;
        if self.stickers.len() > self.query.ids.len() || !raw_valid(&self.raw, self.query.protocol)
        {
            return Err(invalid("invalid custom emoji observation"));
        }
        if self.stickers.is_empty() {
            return Ok(());
        }
        self.query
            .validate_emoji_stickers(&self.query.ids.iter().collect(), &self.stickers)
    }
}
#[async_trait::async_trait]
pub trait ReadTransport: Send + Sync {
    async fn forum_topic_icons(
        &self,
        query: &TopicIconsQuery,
        cancel: &CancellationToken,
    ) -> Result<TopicIconsResult, TransportError>;
    async fn sticker_set(
        &self,
        query: &SetQuery,
        cancel: &CancellationToken,
    ) -> Result<SetResult, TransportError>;
    async fn custom_emoji(
        &self,
        query: &EmojiQuery,
        cancel: &CancellationToken,
    ) -> Result<EmojiResult, TransportError>;
}
