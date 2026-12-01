//! Sticker management using the published Grammers TL schema.
use super::{GrammersTransport, io, mapping, references};
use crate::{
    event::RawFormat,
    model::{BotId, MediaKind, MediaReference, MediaSource, Peer},
    operation::Transport,
    reaction::CustomEmojiId,
    receipt::{Protocol, split_tl_bytes},
    sticker::{
        self, Action, Command, Confirmation, EmojiQuery, EmojiResult, FileRef, Format, Kind,
        MaskPoint, MaskPosition, Outcome, ReadTransport, Remote, SetId, SetIdRef, SetQuery,
        SetResult, SetSnapshot, Sticker, TopicIconsQuery, TopicIconsResult, conditional_hash,
        invalid, uncertain,
    },
    transport::{RawResponse, TransportError},
};
use grammers_client::tl::{self, Deserializable, Identifiable};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map::Entry},
    sync::Arc,
};
use tokio_util::sync::CancellationToken;

pub fn set_id(id: &SetId) -> Result<tl::enums::InputStickerSet, TransportError> {
    id.validate(Protocol::Native)?;
    Ok(match id {
        SetId::Name(name) => tl::types::InputStickerSetShortName {
            short_name: name.clone(),
        }
        .into(),
        SetId::Native { id, access_hash } => tl::types::InputStickerSetId {
            id: *id,
            access_hash: *access_hash,
        }
        .into(),
    })
}
pub fn document(bot: BotId, file: &Remote) -> Result<tl::enums::InputDocument, TransportError> {
    file.validate(bot, Protocol::Native)?;
    let Remote::Native { reference: v, .. } = file else {
        return Err(invalid("native sticker reference required"));
    };
    Ok(tl::types::InputDocument {
        id: v.id,
        access_hash: v.access_hash,
        file_reference: v.file_reference.to_vec(),
    }
    .into())
}
pub(super) fn mask(v: &MaskPosition) -> tl::enums::MaskCoords {
    tl::types::MaskCoords {
        n: match v.point {
            MaskPoint::Forehead => 0,
            MaskPoint::Eyes => 1,
            MaskPoint::Mouth => 2,
            MaskPoint::Chin => 3,
        },
        x: v.x_shift,
        y: v.y_shift,
        zoom: v.scale,
    }
    .into()
}
fn mask_response(v: &tl::enums::MaskCoords) -> Result<MaskPosition, TransportError> {
    let tl::enums::MaskCoords::Coords(v) = v;
    let position = MaskPosition {
        point: match v.n {
            0 => MaskPoint::Forehead,
            1 => MaskPoint::Eyes,
            2 => MaskPoint::Mouth,
            3 => MaskPoint::Chin,
            _ => return Err(uncertain()),
        },
        x_shift: v.x,
        y_shift: v.y,
        scale: v.zoom,
    };
    position.validate().map_err(|_| uncertain())?;
    Ok(position)
}
fn item(
    input: &sticker::Input,
    document: tl::enums::InputDocument,
) -> tl::enums::InputStickerSetItem {
    tl::types::InputStickerSetItem {
        document,
        emoji: input.emojis.concat(),
        mask_coords: input.mask_position.as_ref().map(mask),
        keywords: (!input.keywords.is_empty()).then(|| input.keywords.join(",")),
    }
    .into()
}

fn prepared_document_id(document: &tl::enums::InputDocument) -> Option<i64> {
    match document {
        tl::enums::InputDocument::Document(d)
            if d.id != 0
                && d.access_hash != 0
                && !d.file_reference.is_empty()
                && d.file_reference.len() <= 4096 =>
        {
            Some(d.id)
        }
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub enum Request {
    Create(tl::functions::stickers::CreateStickerSet),
    Add(tl::functions::stickers::AddStickerToSet),
    Replace(tl::functions::stickers::ReplaceSticker),
    Move(tl::functions::stickers::ChangeStickerPosition),
    Remove(tl::functions::stickers::RemoveStickerFromSet),
    Change(tl::functions::stickers::ChangeSticker),
    Rename(tl::functions::stickers::RenameStickerSet),
    Delete(tl::functions::stickers::DeleteStickerSet),
    Thumbnail(tl::functions::stickers::SetStickerSetThumb),
}
/// Final mutation mapping. Prepared documents must correspond to the command's
/// inputs. Owner resolution is mandatory when creating a set.
pub fn request(
    bot: BotId,
    c: &Command,
    owner: Option<tl::enums::InputPeer>,
    mut documents: Vec<tl::enums::InputDocument>,
    thumbnail: Option<tl::enums::InputDocument>,
) -> Result<Request, TransportError> {
    c.validate(bot, Protocol::Native)?;
    if documents.len() != c.action.inputs().len() {
        return Err(invalid("prepared sticker documents do not match command"));
    }
    let mut seen = BTreeSet::new();
    for (input, document) in c.action.inputs().iter().zip(&documents) {
        let id = prepared_document_id(document)
            .ok_or_else(|| invalid("invalid prepared sticker document"))?;
        if let MediaSource::Reference(old) = &input.file.source
            && old.id != id
        {
            return Err(invalid("prepared sticker identity changed"));
        }
        if documents.len() > 1 && !seen.insert(id) {
            return Err(invalid("duplicate prepared sticker document"));
        }
    }
    match (&c.action, &thumbnail) {
        (
            Action::Thumbnail {
                source: Some(source),
                ..
            },
            Some(document),
        ) => {
            let id = prepared_document_id(document)
                .ok_or_else(|| invalid("invalid prepared thumbnail document"))?;
            if let MediaSource::Reference(old) = source
                && old.id != id
            {
                return Err(invalid("prepared thumbnail identity changed"));
            }
        }
        (
            Action::Thumbnail {
                source: Some(_), ..
            },
            _,
        )
        | (_, Some(_)) => {
            return Err(invalid("prepared thumbnail does not match command"));
        }
        _ => {}
    }
    let target = || {
        document(
            bot,
            c.action
                .target()
                .ok_or_else(|| invalid("sticker target missing"))?,
        )
    };
    Ok(match &c.action {
        Action::Create {
            owner: id,
            name,
            title,
            kind,
            needs_repainting,
            stickers,
            ..
        } => Request::Create(tl::functions::stickers::CreateStickerSet {
            masks: *kind == Kind::Mask,
            emojis: *kind == Kind::CustomEmoji,
            text_color: *needs_repainting,
            user_id: mapping::input_user(
                owner.ok_or_else(|| invalid("sticker owner resolution missing"))?,
                *id,
            )?,
            title: title.clone(),
            short_name: name.clone(),
            thumb: None,
            stickers: stickers
                .iter()
                .zip(documents)
                .map(|(i, d)| item(i, d))
                .collect(),
            software: Some("uigram".into()),
        }),
        Action::Add { set, sticker, .. } => {
            Request::Add(tl::functions::stickers::AddStickerToSet {
                stickerset: set_id(&set.id)?,
                sticker: item(
                    sticker,
                    documents.pop().expect("validated sticker document"),
                ),
            })
        }
        Action::Replace { sticker, .. } => {
            Request::Replace(tl::functions::stickers::ReplaceSticker {
                sticker: target()?,
                new_sticker: item(
                    sticker,
                    documents.pop().expect("validated sticker document"),
                ),
            })
        }
        Action::Move { position, .. } => {
            Request::Move(tl::functions::stickers::ChangeStickerPosition {
                sticker: target()?,
                position: *position as i32,
            })
        }
        Action::Remove { .. } => {
            Request::Remove(tl::functions::stickers::RemoveStickerFromSet { sticker: target()? })
        }
        Action::SetEmoji { emojis, .. } => {
            Request::Change(tl::functions::stickers::ChangeSticker {
                sticker: target()?,
                emoji: Some(emojis.concat()),
                mask_coords: None,
                keywords: None,
            })
        }
        Action::SetKeywords { keywords, .. } => {
            Request::Change(tl::functions::stickers::ChangeSticker {
                sticker: target()?,
                emoji: None,
                mask_coords: None,
                keywords: Some(keywords.join(",")),
            })
        }
        // TDLib clears mask coordinates with all optional change fields absent.
        Action::SetMask { position, .. } => {
            Request::Change(tl::functions::stickers::ChangeSticker {
                sticker: target()?,
                emoji: None,
                mask_coords: position.as_ref().map(mask),
                keywords: None,
            })
        }
        Action::Rename { set, title } => {
            Request::Rename(tl::functions::stickers::RenameStickerSet {
                stickerset: set_id(set)?,
                title: title.clone(),
            })
        }
        Action::DeleteSet { set } => Request::Delete(tl::functions::stickers::DeleteStickerSet {
            stickerset: set_id(set)?,
        }),
        Action::Thumbnail { set, source, .. } => {
            Request::Thumbnail(tl::functions::stickers::SetStickerSetThumb {
                stickerset: set_id(&set.id)?,
                thumb: Some(if source.is_some() {
                    thumbnail.ok_or_else(|| invalid("thumbnail document missing"))?
                } else {
                    tl::enums::InputDocument::Empty
                }),
                thumb_document_id: None,
            })
        }
        Action::CustomEmojiThumbnail { set, emoji } => {
            Request::Thumbnail(tl::functions::stickers::SetStickerSetThumb {
                stickerset: set_id(set)?,
                thumb: None,
                thumb_document_id: Some(match emoji {
                    Some(CustomEmojiId::Mtproto(id)) => *id,
                    None => 0,
                    _ => return Err(invalid("native emoji ID required")),
                }),
            })
        }
        Action::Upload { .. } => return Err(invalid("sticker upload has no set mutation")),
        Action::ChatSet { .. } => {
            return Err(invalid("chat sticker assignment requires chat_request"));
        }
    })
}
fn native_raw(bytes: bytes::Bytes) -> RawResponse {
    RawResponse {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes,
    }
}

fn raw(value: &impl tl::Serializable) -> Result<RawResponse, TransportError> {
    let bytes = io::encoded(value, sticker::MAX_RESPONSE_BYTES).map_err(|_| uncertain())?;
    Ok(native_raw(bytes))
}

// The generated decoder materializes every pack, keyword, and document before
// exposing the declared counts. Check outer framing and budgets first.
struct SetWire<'a>(&'a [u8]);

impl<'a> SetWire<'a> {
    fn read<T>(
        &mut self,
        decode: impl FnOnce(&mut tl::Cursor<'a>) -> Option<T>,
    ) -> Result<T, TransportError> {
        let mut cursor = tl::Cursor::from_slice(self.0);
        let value = decode(&mut cursor).ok_or_else(io::unusable_read)?;
        self.0 = &self.0[cursor.pos()..];
        Ok(value)
    }

    fn field<T: Deserializable>(&mut self) -> Result<T, TransportError> {
        self.read(|cursor| T::deserialize(cursor).ok())
    }

    fn row<T: Deserializable + tl::Serializable>(&mut self) -> Result<T, TransportError> {
        let bytes = self.0;
        self.read(|cursor| io::decode_canonical_row(bytes, cursor).ok())
    }

    fn vector(&mut self, max: usize, min_row: usize) -> Result<usize, TransportError> {
        let count = self.read(io::boxed_vector_count)?;
        if count > max {
            return Err(uncertain());
        }
        if count > self.0.len() / min_row {
            return Err(io::unusable_read());
        }
        Ok(count)
    }

    fn label(&mut self) -> Result<&'a str, TransportError> {
        let (label, tail) = split_tl_bytes(self.0).ok_or_else(io::unusable_read)?;
        if label.len() > sticker::MAX_STICKER_LABEL_BYTES {
            return Err(uncertain());
        }
        let label = std::str::from_utf8(label).map_err(|_| io::unusable_read())?;
        self.0 = tail;
        Ok(label)
    }
}

fn decode_set_wire(
    bytes: &[u8],
    limit: usize,
) -> Result<tl::enums::messages::StickerSet, TransportError> {
    if bytes.len() > sticker::MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let mut wire = SetWire(bytes);
    let response = match wire.field()? {
        tl::types::messages::StickerSetNotModified::CONSTRUCTOR_ID => {
            tl::enums::messages::StickerSet::NotModified
        }
        tl::types::messages::StickerSet::CONSTRUCTOR_ID => {
            let set = wire.row()?;
            let count = set_row_count(&set, limit)?;
            let mut remaining = count * sticker::MAX_STICKER_ASSOCIATIONS;
            // Empty packs do not contribute associations, but still require canonical framing.
            let mut packs = Vec::new();
            for _ in 0..wire.vector(usize::MAX, 16)? {
                if wire.field::<u32>()? != tl::types::StickerPack::CONSTRUCTOR_ID {
                    return Err(io::unusable_read());
                }
                let emoticon = wire.label()?;
                if emoticon.is_empty() {
                    return Err(uncertain());
                }
                let len = wire.vector(count.min(remaining), 8)?;
                remaining -= len;
                if len != 0 {
                    let mut documents = Vec::with_capacity(len);
                    for _ in 0..len {
                        documents.push(wire.field()?);
                    }
                    packs.push(
                        tl::types::StickerPack {
                            emoticon: emoticon.into(),
                            documents,
                        }
                        .into(),
                    );
                }
            }
            let keyword_rows = wire.vector(count, 20)?;
            let mut keywords = Vec::with_capacity(keyword_rows);
            for _ in 0..keyword_rows {
                if wire.field::<u32>()? != tl::types::StickerKeyword::CONSTRUCTOR_ID {
                    return Err(io::unusable_read());
                }
                let document_id = wire.field()?;
                let len = wire.vector(sticker::MAX_STICKER_ASSOCIATIONS, 4)?;
                let mut keyword = Vec::with_capacity(len);
                for _ in 0..len {
                    keyword.push(wire.label()?.into());
                }
                keywords.push(
                    tl::types::StickerKeyword {
                        document_id,
                        keyword,
                    }
                    .into(),
                );
            }
            let len = wire.vector(count, 12)?;
            if len != count {
                return Err(uncertain());
            }
            let mut documents = Vec::with_capacity(len);
            for _ in 0..len {
                documents.push(wire.row()?);
            }
            tl::types::messages::StickerSet {
                set,
                packs,
                keywords,
                documents,
            }
            .into()
        }
        _ => return Err(io::unusable_read()),
    };
    if !wire.0.is_empty() {
        return Err(io::unusable_read());
    }
    Ok(response)
}

async fn read_wire<R: tl::RemoteCall>(
    client: &grammers_client::Client,
    request: &R,
    cancel: &CancellationToken,
) -> Result<bytes::Bytes, TransportError> {
    io::read(
        io::invoke_wire::<{ sticker::MAX_RESPONSE_BYTES }, _>(client, request, None),
        cancel,
    )
    .await?
    .ok_or_else(|| sticker::read_error(uncertain()))
}

pub(super) async fn mutate_wire<R: tl::RemoteCall>(
    client: &grammers_client::Client,
    request: &R,
    cancel: &CancellationToken,
) -> Result<bytes::Bytes, TransportError> {
    io::mutate(
        io::invoke_wire::<{ sticker::MAX_RESPONSE_BYTES }, _>(client, request, None),
        cancel,
    )
    .await?
    .ok_or_else(uncertain)
}

fn remote(bot: BotId, v: &tl::types::Document) -> Result<Remote, TransportError> {
    let reference = Remote::Native {
        reference: MediaReference {
            bot,
            kind: MediaKind::Sticker,
            id: v.id,
            access_hash: v.access_hash,
            file_reference: v.file_reference.clone().into(),
            dc_id: v.dc_id,
            photo_size: None,
            origin: None,
        },
        set: None,
    };
    reference
        .validate(bot, Protocol::Native)
        .map_err(|_| uncertain())?;
    Ok(reference)
}
fn origin(set: &tl::enums::InputStickerSet) -> Option<SetId> {
    match set {
        tl::enums::InputStickerSet::Id(v) => Some(SetId::Native {
            id: v.id,
            access_hash: v.access_hash,
        }),
        tl::enums::InputStickerSet::ShortName(v) => Some(SetId::Name(v.short_name.clone())),
        _ => None,
    }
}
pub(crate) fn sticker(bot: BotId, doc: &tl::enums::Document) -> Result<Sticker, TransportError> {
    let result = project_sticker(bot, doc, false)?;
    result
        .validate(bot, Protocol::Native)
        .map_err(|_| uncertain())?;
    Ok(result)
}

fn project_sticker(
    bot: BotId,
    doc: &tl::enums::Document,
    topic_icons: bool,
) -> Result<Sticker, TransportError> {
    let tl::enums::Document::Document(v) = doc else {
        return Err(uncertain());
    };
    let mut result = Sticker {
        file: remote(bot, v)?,
        format: match v.mime_type.as_str() {
            "image/webp" | "image/png" => Some(Format::Static),
            "application/x-tgsticker" => Some(Format::Animated),
            "video/webm" => Some(Format::Video),
            _ => None,
        },
        kind: Kind::Regular,
        emoji: None,
        emojis: None,
        keywords: None,
        mask_position: None,
        custom_emoji_id: None,
        width: None,
        height: None,
    };
    let mut identity = false;
    let mut dimensions = None;
    for attribute in &v.attributes {
        let size = match attribute {
            tl::enums::DocumentAttribute::Sticker(v) => {
                if identity {
                    return Err(uncertain());
                }
                identity = true;
                if let Remote::Native { set, .. } = &mut result.file {
                    *set = origin(&v.stickerset);
                }
                result.kind = if v.mask { Kind::Mask } else { Kind::Regular };
                result.emoji = Some(v.alt.clone());
                result.mask_position = v.mask_coords.as_ref().map(mask_response).transpose()?;
                continue;
            }
            tl::enums::DocumentAttribute::CustomEmoji(v) => {
                if identity {
                    return Err(uncertain());
                }
                identity = true;
                if topic_icons
                    && !matches!(
                        v.stickerset,
                        tl::enums::InputStickerSet::Empty
                            | tl::enums::InputStickerSet::Id(_)
                            | tl::enums::InputStickerSet::ShortName(_)
                            | tl::enums::InputStickerSet::EmojiDefaultTopicIcons
                    )
                {
                    return Err(uncertain());
                }
                if let Remote::Native { set, .. } = &mut result.file {
                    *set = origin(&v.stickerset);
                }
                result.kind = Kind::CustomEmoji;
                result.emoji = Some(v.alt.clone());
                result.custom_emoji_id = Some(CustomEmojiId::Mtproto(match &result.file {
                    Remote::Native { reference: v, .. } => v.id,
                    _ => unreachable!(),
                }));
                continue;
            }
            tl::enums::DocumentAttribute::ImageSize(v) => (v.w, v.h),
            tl::enums::DocumentAttribute::Video(v) => (v.w, v.h),
            _ => continue,
        };
        if dimensions.replace(size).is_some_and(|old| old != size) {
            return Err(uncertain());
        }
    }
    if !identity {
        return Err(uncertain());
    }
    if let Some((width, height)) = dimensions {
        result.width = Some(width);
        result.height = Some(height);
    }
    Ok(result)
}

fn set_row_count(set: &tl::enums::StickerSet, limit: usize) -> Result<usize, TransportError> {
    let tl::enums::StickerSet::Set(set) = set;
    let count = usize::try_from(set.count).map_err(|_| uncertain())?;
    if count > limit || set.id == 0 || set.access_hash == 0 || (set.masks && set.emojis) {
        return Err(uncertain());
    }
    Ok(count)
}

fn checked_set_rows(
    response: &tl::enums::messages::StickerSet,
    limit: usize,
) -> Result<&tl::types::messages::StickerSet, TransportError> {
    let tl::enums::messages::StickerSet::Set(v) = response else {
        return Err(uncertain());
    };
    let count = set_row_count(&v.set, limit)?;
    if v.documents.len() != count || v.keywords.len() > count {
        return Err(uncertain());
    }
    let mut remaining = count * sticker::MAX_STICKER_ASSOCIATIONS;
    for tl::enums::StickerPack::Pack(pack) in &v.packs {
        if pack.documents.len() > count
            || pack.documents.len() > remaining
            || pack.emoticon.is_empty()
            || pack.emoticon.len() > sticker::MAX_STICKER_LABEL_BYTES
        {
            return Err(uncertain());
        }
        remaining -= pack.documents.len();
    }
    for tl::enums::StickerKeyword::Keyword(row) in &v.keywords {
        if !sticker::observed_associations_valid(&row.keyword) {
            return Err(uncertain());
        }
    }
    Ok(v)
}

fn set_kind(set: &tl::types::StickerSet) -> Kind {
    if set.emojis {
        Kind::CustomEmoji
    } else if set.masks {
        Kind::Mask
    } else {
        Kind::Regular
    }
}

// Journal validation compares against the retained projection without allocating
// another sticker vector or copying the wire association strings.
enum SetRows<'a> {
    Build(&'a mut Vec<Sticker>),
    Compare(&'a [Sticker]),
}

fn set_stickers(
    bot: BotId,
    value: &tl::types::messages::StickerSet,
    topic_icons: bool,
    mut rows: SetRows<'_>,
) -> Result<(), TransportError> {
    struct Position {
        row: usize,
        emojis: usize,
        has_keywords: bool,
    }

    let tl::enums::StickerSet::Set(set) = &value.set;
    let mut indices = HashMap::with_capacity(value.documents.len());
    for (row, doc) in value.documents.iter().enumerate() {
        let mut sticker = project_sticker(bot, doc, topic_icons)?;
        let Remote::Native {
            reference,
            set: origin,
        } = &mut sticker.file
        else {
            unreachable!()
        };
        if origin.as_ref().is_some_and(|origin| match origin {
            SetId::Name(name) => !name.eq_ignore_ascii_case(&set.short_name),
            SetId::Native { id, access_hash } => (*id, *access_hash) != (set.id, set.access_hash),
        }) {
            return Err(uncertain());
        }
        *origin = Some(SetId::Native {
            id: set.id,
            access_hash: set.access_hash,
        });
        let position = Position {
            row,
            emojis: 0,
            has_keywords: false,
        };
        if indices.insert(reference.id, position).is_some() {
            return Err(uncertain());
        }
        match &mut rows {
            SetRows::Build(stickers) => {
                sticker.emojis = Some(Vec::new());
                sticker.keywords = Some(Vec::new());
                stickers.push(sticker);
            }
            SetRows::Compare(expected) => {
                let expected = &expected[row];
                let Sticker {
                    file,
                    format,
                    kind,
                    emoji,
                    emojis: _,
                    keywords: _,
                    mask_position,
                    custom_emoji_id,
                    width,
                    height,
                } = sticker;
                if file != expected.file
                    || format != expected.format
                    || kind != expected.kind
                    || emoji != expected.emoji
                    || mask_position != expected.mask_position
                    || custom_emoji_id != expected.custom_emoji_id
                    || width != expected.width
                    || height != expected.height
                {
                    return Err(uncertain());
                }
            }
        }
    }

    let mut membership = HashSet::new();
    for tl::enums::StickerPack::Pack(pack) in &value.packs {
        for id in &pack.documents {
            let position = indices.get_mut(id).ok_or_else(uncertain)?;
            // The same emoji may occur in multiple packs, but only once per document.
            if position.emojis == sticker::MAX_STICKER_ASSOCIATIONS
                || !membership.insert((*id, pack.emoticon.as_str()))
            {
                return Err(uncertain());
            }
            match &mut rows {
                SetRows::Build(stickers) => stickers[position.row]
                    .emojis
                    .as_mut()
                    .expect("projected emojis")
                    .push(pack.emoticon.clone()),
                SetRows::Compare(expected) => {
                    if expected[position.row]
                        .emojis
                        .as_ref()
                        .and_then(|emojis| emojis.get(position.emojis))
                        != Some(&pack.emoticon)
                    {
                        return Err(uncertain());
                    }
                }
            }
            position.emojis += 1;
        }
    }
    for tl::enums::StickerKeyword::Keyword(keyword) in &value.keywords {
        let position = indices
            .get_mut(&keyword.document_id)
            .ok_or_else(uncertain)?;
        if position.has_keywords {
            return Err(uncertain());
        }
        position.has_keywords = true;
        match &mut rows {
            SetRows::Build(stickers) => {
                stickers[position.row].keywords = Some(keyword.keyword.clone());
            }
            SetRows::Compare(expected) => {
                if expected[position.row].keywords.as_ref() != Some(&keyword.keyword) {
                    return Err(uncertain());
                }
            }
        }
    }
    if let SetRows::Compare(expected) = rows {
        for position in indices.values() {
            let sticker = &expected[position.row];
            if sticker.emojis.as_ref().map(Vec::len) != Some(position.emojis)
                || (!position.has_keywords && sticker.keywords.as_deref() != Some(&[]))
            {
                return Err(uncertain());
            }
        }
    }
    Ok(())
}

// Special Telegram catalogs may lack a public short name. Their callers validate
// the catalog contract instead of the ordinary named-set contract.
fn snapshot_parts(
    bot: BotId,
    response: &tl::enums::messages::StickerSet,
    topic_icons: bool,
    raw: impl FnOnce() -> Result<RawResponse, TransportError>,
) -> Result<SetSnapshot, TransportError> {
    let limit = if topic_icons {
        sticker::MAX_TOPIC_ICONS
    } else {
        sticker::MAX_SET_STICKERS
    };
    let value = checked_set_rows(response, limit)?;
    let tl::enums::StickerSet::Set(set) = &value.set;
    let kind = set_kind(set);
    if topic_icons && kind != Kind::CustomEmoji {
        return Err(uncertain());
    }
    let raw = raw()?;
    let mut stickers = Vec::with_capacity(value.documents.len());
    set_stickers(bot, value, topic_icons, SetRows::Build(&mut stickers))?;
    Ok(SetSnapshot {
        bot,
        protocol: Protocol::Native,
        name: set.short_name.clone(),
        title: set.title.clone(),
        native_id: Some((set.id, set.access_hash)),
        kind,
        needs_repainting: Some(set.text_color),
        hash: Some(set.hash),
        stickers,
        raw,
    })
}

fn set_request(
    set: &SetId,
    hash: Option<i32>,
) -> Result<tl::functions::messages::GetStickerSet, TransportError> {
    Ok(tl::functions::messages::GetStickerSet {
        stickerset: set_id(set)?,
        hash: hash.unwrap_or(0),
    })
}

fn custom_emoji_request(q: &EmojiQuery) -> tl::functions::messages::GetCustomEmojiDocuments {
    let document_id = q
        .distinct_ids()
        .map(|id| match id {
            CustomEmojiId::Mtproto(id) => *id,
            _ => unreachable!("validated native emoji"),
        })
        .collect();
    tl::functions::messages::GetCustomEmojiDocuments { document_id }
}

pub fn topic_icons_request(
    query: &TopicIconsQuery,
) -> Result<tl::functions::messages::GetStickerSet, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    Ok(tl::functions::messages::GetStickerSet {
        stickerset: tl::enums::InputStickerSet::EmojiDefaultTopicIcons,
        hash: query.hash.unwrap_or(0),
    })
}
/// Project a complete, canonical reply, retaining the original TL bytes.
pub fn topic_icons_response(
    query: &TopicIconsQuery,
    bytes: bytes::Bytes,
) -> Result<TopicIconsResult, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    let response = decode_set_wire(&bytes, sticker::MAX_TOPIC_ICONS)?;
    let raw = native_raw(bytes);
    let result = if matches!(response, tl::enums::messages::StickerSet::NotModified) {
        TopicIconsResult::NotModified {
            query: query.clone(),
            raw,
        }
    } else {
        let snapshot = snapshot_parts(query.bot, &response, true, || Ok(raw))?;
        TopicIconsResult::Full {
            query: query.clone(),
            hash: snapshot.hash,
            stickers: snapshot.stickers,
            raw: snapshot.raw,
        }
    };
    result.validate().map_err(|_| uncertain())?;
    Ok(result)
}

/// Project a complete, canonical reply, retaining the original TL bytes.
pub fn set_response(query: &SetQuery, bytes: bytes::Bytes) -> Result<SetResult, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    let response = decode_set_wire(&bytes, sticker::MAX_SET_STICKERS)?;
    let raw = native_raw(bytes);
    if matches!(response, tl::enums::messages::StickerSet::NotModified) {
        if !conditional_hash(query.hash) {
            return Err(uncertain());
        }
        return Ok(SetResult::NotModified {
            query: query.clone(),
            raw,
        });
    }
    let set = checked_set_snapshot(query.bot, query.set.as_ref(), &response, || Ok(raw))?;
    Ok(SetResult::Full(Box::new(set)))
}

fn checked_set_snapshot(
    bot: BotId,
    requested: SetIdRef<'_>,
    response: &tl::enums::messages::StickerSet,
    raw: impl FnOnce() -> Result<RawResponse, TransportError>,
) -> Result<SetSnapshot, TransportError> {
    let set = snapshot_parts(bot, response, false, raw)?;
    set.validate().map_err(|_| uncertain())?;
    if !set.matches(requested) {
        return Err(uncertain());
    }
    Ok(set)
}

/// Project a complete, canonical vector, retaining the original TL bytes.
pub fn emoji_response(
    query: &EmojiQuery,
    bytes: bytes::Bytes,
) -> Result<EmojiResult, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    if bytes.len() > sticker::MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let mut cursor = tl::Cursor::from_slice(&bytes);
    let count = io::boxed_vector_count(&mut cursor).ok_or_else(io::unusable_read)?;
    if count > query.ids.len() {
        return Err(uncertain());
    }
    if count > (bytes.len() - cursor.pos()) / 12 {
        return Err(io::unusable_read());
    }

    let mut stickers = Vec::new();
    if count != 0 {
        let mut requested: HashSet<_> = query
            .ids
            .iter()
            .map(|id| match id {
                CustomEmojiId::Mtproto(id) => *id,
                _ => unreachable!("validated native emoji"),
            })
            .collect();
        if count > requested.len() {
            return Err(uncertain());
        }
        // Check and project one document at a time; no intermediate TL vector.
        for index in 0..count {
            let doc =
                io::decode_canonical_row(&bytes, &mut cursor).map_err(|_| io::unusable_read())?;
            let id = match &doc {
                tl::enums::Document::Empty(doc) if doc.id == 0 => continue,
                tl::enums::Document::Empty(doc) => doc.id,
                tl::enums::Document::Document(doc) => doc.id,
            };
            if !requested.remove(&id) {
                return Err(uncertain());
            }
            if matches!(doc, tl::enums::Document::Document(_)) {
                let sticker = sticker(query.bot, &doc)?;
                if sticker.kind != Kind::CustomEmoji {
                    return Err(uncertain());
                }
                if stickers.is_empty() {
                    stickers.reserve_exact(count - index);
                }
                stickers.push(sticker);
            }
        }
    }
    if cursor.pos() != bytes.len() {
        return Err(io::unusable_read());
    }
    Ok(EmojiResult {
        query: query.clone(),
        stickers,
        raw: native_raw(bytes),
    })
}
pub fn response(
    command: &Command,
    response: &tl::enums::messages::StickerSet,
    prepared: &[tl::enums::InputDocument],
) -> Result<Outcome, TransportError> {
    if prepared.len() != command.action.inputs().len() {
        return Err(uncertain());
    }
    let mut ids = Vec::with_capacity(prepared.len());
    for (input, doc) in command.action.inputs().iter().zip(prepared) {
        let id = prepared_document_id(doc).ok_or_else(uncertain)?;
        if matches!(&input.file.source, MediaSource::Reference(old) if old.id != id) {
            return Err(uncertain());
        }
        ids.push(id);
    }
    response_with_ids(command, response, &ids, || raw(response))
}

fn set_mutation_response(
    command: &Command,
    bytes: bytes::Bytes,
    prepared: &[i64],
) -> Result<Outcome, TransportError> {
    let response = decode_set_wire(&bytes, sticker::MAX_SET_STICKERS).map_err(|_| uncertain())?;
    response_with_ids(command, &response, prepared, || Ok(native_raw(bytes)))
}

fn response_with_ids(
    command: &Command,
    response: &tl::enums::messages::StickerSet,
    prepared: &[i64],
    raw: impl FnOnce() -> Result<RawResponse, TransportError>,
) -> Result<Outcome, TransportError> {
    let set = snapshot_parts(command.bot, response, false, raw)?;
    let ids = || {
        set.stickers.iter().map(|s| match &s.file {
            Remote::Native { reference, .. } => reference.id,
            Remote::BotApi(_) => unreachable!("projected native set"),
        })
    };
    match &command.action {
        Action::Create { .. } if !ids().eq(prepared.iter().copied()) => return Err(uncertain()),
        Action::Add { .. } | Action::Replace { .. } => {
            let new = *prepared.first().ok_or_else(uncertain)?;
            if !ids().any(|id| id == new)
                || matches!(&command.action, Action::Replace { old: Remote::Native { reference, .. }, .. }
                    if reference.id != new && ids().any(|id| id == reference.id))
            {
                return Err(uncertain());
            }
        }
        _ => {}
    }
    validate_thumbnail(command, response, &set)?;
    let outcome = Outcome {
        command: command.clone(),
        confirmation: Confirmation::Set(Box::new(set)),
    };
    outcome.validate_projection()?;
    Ok(outcome)
}

fn validate_thumbnail(
    command: &Command,
    response: &tl::enums::messages::StickerSet,
    snapshot: &SetSnapshot,
) -> Result<(), TransportError> {
    let Action::CustomEmojiThumbnail { emoji, .. } = &command.action else {
        return Ok(());
    };
    let tl::enums::messages::StickerSet::Set(value) = response else {
        return Err(uncertain());
    };
    let tl::enums::StickerSet::Set(value) = &value.set;
    let returned = value.thumb_document_id.unwrap_or_default();
    let matched = match emoji {
        Some(emoji @ CustomEmojiId::Mtproto(id)) => {
            returned == *id
                && snapshot
                    .stickers
                    .iter()
                    .any(|s| s.custom_emoji_id.as_ref() == Some(emoji))
        }
        None => {
            returned == 0
                || snapshot
                    .stickers
                    .first()
                    .is_some_and(|s| s.custom_emoji_id == Some(CustomEmojiId::Mtproto(returned)))
        }
        _ => false,
    };
    matched.then_some(()).ok_or_else(uncertain)
}

pub(crate) fn validate_upload_evidence(
    bot: BotId,
    expected: &Remote,
    raw: &RawResponse,
) -> Result<(), TransportError> {
    if raw.format
        != (RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        })
    {
        return Err(uncertain());
    }
    let value = io::decode_canonical(&raw.bytes).map_err(|_| uncertain())?;
    (upload_response(bot, &value)? == *expected)
        .then_some(())
        .ok_or_else(uncertain)
}

pub(crate) fn validate_set_evidence(
    command: &Command,
    expected: &SetSnapshot,
) -> Result<(), TransportError> {
    if expected.raw.format
        != (RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        })
    {
        return Err(uncertain());
    }
    let value =
        decode_set_wire(&expected.raw.bytes, sticker::MAX_SET_STICKERS).map_err(|_| uncertain())?;
    let rows = checked_set_rows(&value, sticker::MAX_SET_STICKERS)?;
    let tl::enums::StickerSet::Set(set) = &rows.set;
    if expected.bot != command.bot
        || expected.protocol != Protocol::Native
        || expected.name != set.short_name
        || expected.title != set.title
        || expected.native_id != Some((set.id, set.access_hash))
        || expected.kind != set_kind(set)
        || expected.needs_repainting != Some(set.text_color)
        || expected.hash != Some(set.hash)
        || expected.stickers.len() != rows.documents.len()
    {
        return Err(uncertain());
    }
    set_stickers(
        command.bot,
        rows,
        false,
        SetRows::Compare(&expected.stickers),
    )?;
    validate_thumbnail(command, &value, expected)
}
pub fn deleted(command: &Command, accepted: bool) -> Result<Outcome, TransportError> {
    if !matches!(command.action, Action::DeleteSet { .. }) {
        return Err(uncertain());
    }
    acknowledged(command, accepted)
}
pub fn acknowledged(command: &Command, accepted: bool) -> Result<Outcome, TransportError> {
    if !accepted
        || !matches!(
            command.action,
            Action::DeleteSet { .. } | Action::ChatSet { .. }
        )
    {
        return Err(uncertain());
    }
    accepted_response(command, raw(&accepted)?)
}

fn accepted_response(command: &Command, raw: RawResponse) -> Result<Outcome, TransportError> {
    let outcome = Outcome {
        command: command.clone(),
        confirmation: Confirmation::Accepted { raw },
    };
    outcome.validate_projection()?;
    Ok(outcome)
}
/// Resolved supergroup identity must match the command, including from-message peers.
pub fn chat_request(
    bot: BotId,
    command: &Command,
    peer: tl::enums::InputPeer,
) -> Result<tl::functions::channels::SetStickers, TransportError> {
    command.validate(bot, Protocol::Native)?;
    let Action::ChatSet { chat, set } = &command.action else {
        return Err(invalid("chat sticker assignment required"));
    };
    if !mapping::matches_peer(&peer, *chat) {
        return Err(invalid("resolved sticker chat differs from command"));
    }
    let channel = match peer {
        tl::enums::InputPeer::Channel(v) => tl::types::InputChannel {
            channel_id: v.channel_id,
            access_hash: v.access_hash,
        }
        .into(),
        tl::enums::InputPeer::ChannelFromMessage(v) => tl::types::InputChannelFromMessage {
            peer: v.peer,
            msg_id: v.msg_id,
            channel_id: v.channel_id,
        }
        .into(),
        _ => return Err(invalid("sticker assignment requires a supergroup")),
    };
    Ok(tl::functions::channels::SetStickers {
        channel,
        stickerset: set
            .as_ref()
            .map(set_id)
            .transpose()?
            .unwrap_or(tl::enums::InputStickerSet::Empty),
    })
}
pub fn upload_response(
    bot: BotId,
    response: &tl::enums::MessageMedia,
) -> Result<Remote, TransportError> {
    let tl::enums::MessageMedia::Document(media) = response else {
        return Err(uncertain());
    };
    let Some(tl::enums::Document::Document(doc)) = &media.document else {
        return Err(uncertain());
    };
    remote(bot, doc)
}

fn upload_mutation_response(
    bot: BotId,
    bytes: bytes::Bytes,
) -> Result<(Remote, RawResponse), TransportError> {
    let response = io::decode_canonical(&bytes).map_err(|_| uncertain())?;
    Ok((upload_response(bot, &response)?, native_raw(bytes)))
}

pub fn upload_request(
    owner: tl::enums::InputPeer,
    file: FileRef<'_>,
    uploaded: Option<tl::enums::InputFile>,
) -> Result<tl::functions::messages::UploadMedia, TransportError> {
    let media = if let MediaSource::Url(url) = file.source {
        tl::types::InputMediaDocumentExternal {
            spoiler: false,
            url: url.clone(),
            ttl_seconds: None,
            video_cover: None,
            video_timestamp: None,
        }
        .into()
    } else {
        let filename = file
            .filename()
            .ok_or_else(|| invalid("fresh sticker filename missing"))?;
        tl::types::InputMediaUploadedDocument {
            nosound_video: false,
            force_file: false,
            spoiler: false,
            file: uploaded.ok_or_else(|| invalid("sticker upload missing"))?,
            thumb: None,
            mime_type: file.format.mime_type(filename).into(),
            attributes: vec![
                tl::types::DocumentAttributeFilename {
                    file_name: filename.into(),
                }
                .into(),
            ],
            stickers: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        }
        .into()
    };
    Ok(tl::functions::messages::UploadMedia {
        business_connection_id: None,
        peer: owner,
        media,
    })
}

struct Upload<'a> {
    inner: &'a GrammersTransport,
    cancel: &'a CancellationToken,
    #[cfg(feature = "assets")]
    assets: Option<&'a crate::assets::Assets>,
}
impl Upload<'_> {
    async fn prepare_file(
        &self,
        file: FileRef<'_>,
        owner: tl::enums::InputPeer,
        thumbnail: bool,
        explicit: bool,
        progress: &mut crate::transfer::upload::Batch,
    ) -> Result<(Remote, Option<RawResponse>), TransportError> {
        let inner = self.inner;
        let cancel = self.cancel;
        #[cfg(feature = "assets")]
        let assets = self.assets;
        if let MediaSource::Reference(reference) = file.source {
            let value = io::read(inner.references.cached(reference), cancel)
                .await?
                .unwrap_or_else(|| reference.clone());
            return Ok((
                Remote::Native {
                    reference: value,
                    set: file.origin_set.cloned(),
                },
                None,
            ));
        }
        let prepared = io::read(
            sticker::upload::prepare(
                file.source,
                #[cfg(feature = "assets")]
                assets,
            ),
            cancel,
        )
        .await?;
        let uploaded = if file.fresh() {
            Some(
                io::read(
                    inner.sticker_file(
                        &prepared.source,
                        file.filename(),
                        file.format.max_bytes(thumbnail),
                        progress,
                    ),
                    cancel,
                )
                .await?,
            )
        } else {
            None
        };
        let request = upload_request(owner, file, uploaded)?;
        if explicit {
            let bytes = mutate_wire(&inner.client, &request, cancel).await?;
            let (reference, raw) = upload_mutation_response(inner.bot, bytes)?;
            Ok((reference, Some(raw)))
        } else {
            let response = io::read(
                io::invoke_canonical_read::<{ sticker::MAX_RESPONSE_BYTES }, _>(
                    &inner.client,
                    &request,
                ),
                cancel,
            )
            .await?;
            let reference = upload_response(inner.bot, &response).map_err(sticker::read_error)?;
            Ok((reference, None))
        }
    }
}
async fn permit<'a>(
    inner: &'a GrammersTransport,
    cancel: &CancellationToken,
) -> Result<tokio::sync::SemaphorePermit<'a>, TransportError> {
    io::read(
        async {
            inner
                .permits
                .acquire()
                .await
                .map_err(|_| invalid("adapter closed"))
        },
        cancel,
    )
    .await
}

struct SetSource {
    bot: BotId,
    client: grammers_client::Client,
    origins: BTreeMap<i64, SetId>,
    fallback: Arc<dyn references::Refresher>,
    cancel: CancellationToken,
}
#[async_trait::async_trait]
impl references::Refresher for SetSource {
    async fn refresh(&self, old: &MediaReference) -> Result<MediaReference, TransportError> {
        if old.bot != self.bot {
            return Err(invalid("sticker source belongs to another bot"));
        }
        let Some(set) = self.origins.get(&old.id) else {
            return io::read(self.fallback.refresh(old), &self.cancel).await;
        };
        let request = set_request(set, None)?;
        let bytes = read_wire(&self.client, &request, &self.cancel).await?;
        refreshed_reference(old, set, bytes)
    }
}

/// Extract renewed credentials only from the exact set and original document.
/// This read does not confirm that any prior sticker mutation succeeded.
pub fn refreshed_reference(
    old: &MediaReference,
    set: &SetId,
    bytes: bytes::Bytes,
) -> Result<MediaReference, TransportError> {
    if old.bot.0 <= 0 {
        return Err(invalid("invalid sticker-set query"));
    }
    set.validate(Protocol::Native)?;
    let response =
        decode_set_wire(&bytes, sticker::MAX_SET_STICKERS).map_err(sticker::read_error)?;
    let observed = checked_set_snapshot(old.bot, set.as_ref(), &response, || Ok(native_raw(bytes)))
        .map_err(sticker::read_error)?;
    let mut fresh = observed
        .stickers
        .into_iter()
        .find_map(|sticker| match sticker.file {
            Remote::Native { reference, .. }
                if reference.id == old.id && reference.kind == old.kind =>
            {
                Some(reference)
            }
            _ => None,
        })
        .ok_or_else(|| invalid("sticker source no longer contains the original document"))?;
    fresh.origin = old.origin;
    Ok(fresh)
}

fn refresh_sources<'a>(
    c: &'a Command,
) -> Result<(Vec<&'a MediaReference>, BTreeMap<i64, SetId>), TransportError> {
    let mut sources = Vec::new();
    let mut origins = BTreeMap::new();
    let mut add = |reference: &'a MediaReference, origin: Option<SetIdRef<'_>>| {
        sources.push(reference);
        if let Some(origin) = origin {
            match origins.entry(reference.id) {
                Entry::Vacant(entry) => {
                    entry.insert(origin.into_owned());
                }
                Entry::Occupied(entry) if entry.get().as_ref() != origin => {
                    return Err(invalid("conflicting sticker reference origins"));
                }
                Entry::Occupied(_) => {}
            }
        }
        Ok(())
    };
    for input in c.action.inputs() {
        if let MediaSource::Reference(reference) = &input.file.source {
            add(reference, input.file.origin_set.as_ref().map(SetId::as_ref))?;
        }
    }
    if let Some(Remote::Native { reference, set }) = c.action.target() {
        add(
            reference,
            set.as_ref().map(SetId::as_ref).or_else(|| c.action.set()),
        )?;
    }
    if let Action::Thumbnail {
        source: Some(MediaSource::Reference(reference)),
        ..
    } = &c.action
    {
        add(reference, None)?;
    }
    Ok((sources, origins))
}

async fn execute(
    inner: &GrammersTransport,
    c: &Command,
    cancel: &CancellationToken,
    #[cfg(feature = "assets")] assets: Option<&crate::assets::Assets>,
) -> Result<Outcome, TransportError> {
    c.validate(inner.bot, Protocol::Native)?;
    let _permit = permit(inner, cancel).await?;
    if let Action::ChatSet { chat, .. } = &c.action {
        let peer = io::resolve(inner.resolver.as_ref(), *chat, cancel).await?;
        let request = chat_request(inner.bot, c, peer)?;
        let bytes = mutate_wire(&inner.client, &request, cancel).await?;
        return accepted_response(c, native_raw(bytes));
    }
    let owner = if let Some(owner) = c.action.owner() {
        Some(io::resolve(inner.resolver.as_ref(), Peer::User(owner.0), cancel).await?)
    } else {
        None
    };
    if let Some((set, _)) = preflight_set(&c.action) {
        let request = set_request(set, None)?;
        let bytes = read_wire(&inner.client, &request, cancel).await?;
        let response =
            decode_set_wire(&bytes, sticker::MAX_SET_STICKERS).map_err(sticker::read_error)?;
        let observed =
            checked_set_snapshot(c.bot, set.as_ref(), &response, || Ok(native_raw(bytes)))
                .map_err(sticker::read_error)?;
        bind_preflight(c, &observed)?;
    }
    let upload = Upload {
        inner,
        cancel,
        #[cfg(feature = "assets")]
        assets,
    };
    let mut progress = inner.upload_batch(Some(c.id));
    if let Action::Upload { file, .. } = &c.action {
        let (file, raw) = upload
            .prepare_file(
                file.as_ref(),
                owner.expect("upload owner"),
                false,
                true,
                &mut progress,
            )
            .await?;
        let outcome = Outcome {
            command: c.clone(),
            confirmation: Confirmation::Uploaded {
                file,
                raw: raw.expect("explicit upload raw"),
            },
        };
        outcome.validate_projection()?;
        progress.succeeded();
        return Ok(outcome);
    }
    let (sources, origins) = refresh_sources(c)?;
    let refresher = SetSource {
        bot: inner.bot,
        client: inner.client.clone(),
        origins,
        fallback: inner.reference_source.clone(),
        cancel: cancel.clone(),
    };
    let mut documents = Vec::with_capacity(c.action.inputs().len());
    for input in c.action.inputs() {
        let (file, _) = upload
            .prepare_file(
                input.file.as_ref(),
                owner.clone().expect("sticker input owner"),
                false,
                false,
                &mut progress,
            )
            .await?;
        documents.push(document(c.bot, &file)?);
    }
    let thumbnail = if let Action::Thumbnail {
        format,
        source: Some(source),
        ..
    } = &c.action
    {
        let (file, _) = upload
            .prepare_file(
                FileRef::new(*format, source),
                owner.clone().expect("thumbnail owner"),
                true,
                false,
                &mut progress,
            )
            .await?;
        Some(document(c.bot, &file)?)
    } else {
        None
    };
    let ids = documents
        .iter()
        .map(|doc| prepared_document_id(doc).ok_or_else(uncertain))
        .collect::<Result<Vec<_>, _>>()?;
    let request = request(inner.bot, c, owner, documents, thumbnail)?;
    macro_rules! invoke {
        ($request:expr) => {
            inner
                .references
                .execute(
                    inner.bot,
                    sources,
                    $request,
                    &refresher,
                    super::references::Sticker(&inner.client, cancel),
                )
                .await?
        };
    }
    let result = match request {
        Request::Delete(r) => accepted_response(c, native_raw(invoke!(r))),
        Request::Create(r) => set_mutation_response(c, invoke!(r), &ids),
        Request::Add(r) => set_mutation_response(c, invoke!(r), &ids),
        Request::Replace(r) => set_mutation_response(c, invoke!(r), &ids),
        Request::Move(r) => set_mutation_response(c, invoke!(r), &ids),
        Request::Remove(r) => set_mutation_response(c, invoke!(r), &ids),
        Request::Change(r) => set_mutation_response(c, invoke!(r), &ids),
        Request::Rename(r) => set_mutation_response(c, invoke!(r), &ids),
        Request::Thumbnail(r) => set_mutation_response(c, invoke!(r), &ids),
    }?;
    progress.succeeded();
    Ok(result)
}

/// Bind replacement and set metadata to a full observation before uploading or mutating.
pub fn validate_preflight(c: &Command, observed: &SetSnapshot) -> Result<(), TransportError> {
    c.validate(c.bot, Protocol::Native)?;
    observed.validate()?;
    bind_preflight(c, observed)
}

fn preflight_set(action: &Action) -> Option<(&SetId, Kind)> {
    match action {
        Action::Add { set, .. } | Action::Replace { set, .. } | Action::Thumbnail { set, .. } => {
            Some((&set.id, set.kind))
        }
        Action::CustomEmojiThumbnail { set, .. } => Some((set, Kind::CustomEmoji)),
        _ => None,
    }
}

fn bind_preflight(c: &Command, observed: &SetSnapshot) -> Result<(), TransportError> {
    let (expected_set, expected_kind) = preflight_set(&c.action)
        .ok_or_else(|| invalid("sticker action does not use set preflight"))?;
    if observed.bot != c.bot
        || observed.protocol != c.protocol
        || !observed.matches(expected_set.as_ref())
        || observed.kind != expected_kind
    {
        return Err(invalid("sticker preflight belongs to another set or bot"));
    }
    if let Action::Replace {
        old: Remote::Native { reference, set },
        ..
    } = &c.action
        && (set
            .as_ref()
            .is_some_and(|id| !observed.matches(id.as_ref()))
            || !observed.stickers.iter().any(
                |s| matches!(&s.file, Remote::Native { reference: v, .. } if v.id == reference.id),
            ))
    {
        return Err(invalid("replacement sticker belongs to another set"));
    }
    if let Action::CustomEmojiThumbnail {
        emoji: Some(emoji), ..
    } = &c.action
        && !observed
            .stickers
            .iter()
            .any(|s| s.custom_emoji_id.as_ref() == Some(emoji))
    {
        return Err(invalid(
            "thumbnail emoji does not belong to the requested set",
        ));
    }
    Ok(())
}
#[derive(Clone)]
pub struct Adapter {
    inner: std::sync::Arc<GrammersTransport>,
    #[cfg(feature = "assets")]
    assets: Option<std::sync::Arc<crate::assets::Assets>>,
}
impl Adapter {
    pub fn new(inner: std::sync::Arc<GrammersTransport>) -> Self {
        Self {
            inner,
            #[cfg(feature = "assets")]
            assets: None,
        }
    }
    #[cfg(feature = "assets")]
    pub fn with_assets(mut self, assets: std::sync::Arc<crate::assets::Assets>) -> Self {
        self.assets = Some(assets);
        self
    }
}
#[async_trait::async_trait]
impl Transport<Command> for Adapter {
    fn bot(&self) -> BotId {
        self.inner.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn execute(
        &self,
        c: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        execute(
            &self.inner,
            c,
            cancel,
            #[cfg(feature = "assets")]
            self.assets.as_deref(),
        )
        .await
    }
}
#[async_trait::async_trait]
impl Transport<Command> for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn execute(
        &self,
        c: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        execute(
            self,
            c,
            cancel,
            #[cfg(feature = "assets")]
            None,
        )
        .await
    }
}
#[async_trait::async_trait]
impl ReadTransport for GrammersTransport {
    async fn forum_topic_icons(
        &self,
        q: &TopicIconsQuery,
        cancel: &CancellationToken,
    ) -> Result<TopicIconsResult, TransportError> {
        q.validate(self.bot, Protocol::Native)?;
        let _permit = permit(self, cancel).await?;
        let request = topic_icons_request(q)?;
        let bytes = read_wire(&self.client, &request, cancel).await?;
        topic_icons_response(q, bytes).map_err(sticker::read_error)
    }
    async fn sticker_set(
        &self,
        q: &SetQuery,
        cancel: &CancellationToken,
    ) -> Result<SetResult, TransportError> {
        q.validate(self.bot, Protocol::Native)?;
        let _permit = permit(self, cancel).await?;
        let request = set_request(&q.set, q.hash)?;
        let bytes = read_wire(&self.client, &request, cancel).await?;
        set_response(q, bytes).map_err(sticker::read_error)
    }
    async fn custom_emoji(
        &self,
        q: &EmojiQuery,
        cancel: &CancellationToken,
    ) -> Result<EmojiResult, TransportError> {
        q.validate(self.bot, Protocol::Native)?;
        let _permit = permit(self, cancel).await?;
        let request = custom_emoji_request(q);
        let bytes = read_wire(&self.client, &request, cancel).await?;
        emoji_response(q, bytes).map_err(sticker::read_error)
    }
}
#[async_trait::async_trait]
impl ReadTransport for Adapter {
    async fn forum_topic_icons(
        &self,
        q: &TopicIconsQuery,
        cancel: &CancellationToken,
    ) -> Result<TopicIconsResult, TransportError> {
        self.inner.forum_topic_icons(q, cancel).await
    }
    async fn sticker_set(
        &self,
        q: &SetQuery,
        c: &CancellationToken,
    ) -> Result<SetResult, TransportError> {
        self.inner.sticker_set(q, c).await
    }
    async fn custom_emoji(
        &self,
        q: &EmojiQuery,
        c: &CancellationToken,
    ) -> Result<EmojiResult, TransportError> {
        self.inner.custom_emoji(q, c).await
    }
}
