//! HTTP sticker management. Fresh batch inputs are uploaded one at a time before
//! the set mutation, so bounded asset admission cannot deadlock on a large set.
use super::{Client, render};
use crate::{
    event::RawFormat,
    model::{BotApiFile, BotId, MediaKind, MediaSource, UserId},
    operation::Transport,
    reaction::CustomEmojiId,
    receipt::{BoundedSequence, HttpObject, Protocol, http_some},
    sticker::{
        self, Action, Command, Confirmation, EmojiQuery, EmojiResult, File, FileRef, Format,
        HttpFile, Kind, MaskPosition, Outcome, ReadTransport, Remote, SetIdRef, SetQuery,
        SetResult, SetSnapshot, Sticker, TopicIconsQuery, TopicIconsResult, http_result, invalid,
        read_error, uncertain,
    },
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize, de::DeserializeSeed};
use serde_json::{Value, json, value::RawValue};
use std::collections::BTreeSet;
use tokio_util::sync::CancellationToken;

const GET_ICONS: &str = "getForumTopicIconStickers";
const GET_SET: &str = "getStickerSet";
const GET_EMOJI: &str = "getCustomEmojiStickers";
const UPLOAD: &str = "uploadStickerFile";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    [
        GET_ICONS,
        GET_SET,
        GET_EMOJI,
        UPLOAD,
        "setChatStickerSet",
        "deleteChatStickerSet",
        "createNewStickerSet",
        "addStickerToSet",
        "replaceStickerInSet",
        "setStickerPositionInSet",
        "deleteStickerFromSet",
        "setStickerEmojiList",
        "setStickerKeywords",
        "setStickerMaskPosition",
        "setStickerSetTitle",
        "deleteStickerSet",
        "setStickerSetThumbnail",
        "setCustomEmojiStickerSetThumbnail",
    ]
    .iter()
    .any(|known| known.eq_ignore_ascii_case(method))
    .then_some(sticker::MAX_RESPONSE_BYTES)
}

fn name(set: SetIdRef<'_>) -> Result<&str, TransportError> {
    match set {
        SetIdRef::Name(name) => Ok(name),
        _ => Err(invalid("HTTP sticker sets require a short name")),
    }
}
fn remote(file: &Remote) -> Result<&str, TransportError> {
    match file {
        Remote::BotApi(file) => Ok(&file.file_id),
        _ => Err(invalid("HTTP sticker operation requires an HTTP file ID")),
    }
}
fn input(item: &sticker::Input, file: &str) -> Value {
    let mut v = json!({"sticker":file,"format":item.file.format.as_str(),"emoji_list":item.emojis,"keywords":item.keywords});
    if let Some(mask) = &item.mask_position {
        v["mask_position"] = json!(mask);
    }
    v
}
fn prepared_source(source: &MediaSource, value: &str) -> bool {
    match source {
        MediaSource::BotApi(file) => value == file.file_id,
        MediaSource::Url(url) => value == url,
        MediaSource::Bytes { .. } | MediaSource::Stored(_) => {
            value.strip_prefix("attach://").is_some_and(|name| {
                !name.is_empty()
                    && name.len() <= 64
                    && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            })
        }
        _ => false,
    }
}
/// Inspect a final request after fresh files have been converted to reusable IDs.
/// The optional upload/thumbnail source is a multipart attachment or remote string.
pub fn request(
    bot: BotId,
    command: &Command,
    files: &[String],
    attachment: Option<&str>,
) -> Result<(&'static str, Value), TransportError> {
    command.validate(bot, Protocol::BotApi)?;
    if files.len() != command.action.inputs().len()
        || files
            .iter()
            .any(|s| s.is_empty() || s.len() > 8192 || s.chars().any(char::is_control))
    {
        return Err(invalid(
            "sticker preparation count or file identity mismatch",
        ));
    }
    let mut seen = BTreeSet::new();
    for (input, file) in command.action.inputs().iter().zip(files) {
        if !input.file.fresh() && !prepared_source(&input.file.source, file) {
            return Err(invalid("prepared sticker identity changed"));
        }
        if files.len() > 1 && !seen.insert(file) {
            return Err(invalid("duplicate prepared sticker file"));
        }
    }
    let source = match &command.action {
        Action::Upload { file, .. } => Some(&file.source),
        Action::Thumbnail { source, .. } => source.as_ref(),
        _ => None,
    };
    match (source, attachment) {
        (Some(source), Some(value)) if prepared_source(source, value) => {}
        (None, None) => {}
        _ => return Err(invalid("sticker attachment does not match command")),
    }
    let mut p = json!({});
    if let Some(owner) = command.action.owner() {
        p["user_id"] = json!(owner.0);
    }
    if let Some(set) = command.action.set() {
        p["name"] = json!(name(set)?);
    }
    if !matches!(command.action, Action::Replace { .. })
        && let Some(file) = command.action.target()
    {
        p["sticker"] = json!(remote(file)?);
    }
    let method = match &command.action {
        Action::ChatSet { chat, set } => {
            p["chat_id"] =
                json!(super::updates::chat_id(*chat).map_err(|_| invalid("invalid sticker chat"))?);
            if let Some(set) = set {
                p["sticker_set_name"] = json!(name(set.as_ref())?);
                "setChatStickerSet"
            } else {
                "deleteChatStickerSet"
            }
        }
        Action::Upload { file, .. } => {
            p["sticker"] =
                json!(attachment.ok_or_else(|| invalid("sticker upload attachment missing"))?);
            p["sticker_format"] = json!(file.format.as_str());
            UPLOAD
        }
        Action::Create {
            title,
            kind,
            needs_repainting,
            stickers,
            ..
        } => {
            p["title"] = json!(title);
            p["sticker_type"] = json!(kind.as_str());
            if *kind == Kind::CustomEmoji {
                p["needs_repainting"] = json!(needs_repainting);
            }
            p["stickers"] = Value::Array(
                stickers
                    .iter()
                    .zip(files)
                    .map(|(i, f)| input(i, f))
                    .collect(),
            );
            "createNewStickerSet"
        }
        Action::Add { sticker, .. } => {
            p["sticker"] = input(sticker, &files[0]);
            "addStickerToSet"
        }
        Action::Replace { old, sticker, .. } => {
            p["old_sticker"] = json!(remote(old)?);
            p["sticker"] = input(sticker, &files[0]);
            "replaceStickerInSet"
        }
        Action::Move { position, .. } => {
            p["position"] = json!(position);
            "setStickerPositionInSet"
        }
        Action::Remove { .. } => "deleteStickerFromSet",
        Action::SetEmoji { emojis, .. } => {
            p["emoji_list"] = json!(emojis);
            "setStickerEmojiList"
        }
        Action::SetKeywords { keywords, .. } => {
            p["keywords"] = json!(keywords);
            "setStickerKeywords"
        }
        Action::SetMask { position, .. } => {
            if let Some(mask) = position {
                p["mask_position"] = json!(mask);
            }
            "setStickerMaskPosition"
        }
        Action::Rename { title, .. } => {
            p["title"] = json!(title);
            "setStickerSetTitle"
        }
        Action::DeleteSet { .. } => "deleteStickerSet",
        Action::Thumbnail { format, source, .. } => {
            p["format"] = json!(format.as_str());
            if source.is_some() {
                p["thumbnail"] =
                    json!(attachment.ok_or_else(|| invalid("thumbnail attachment missing"))?);
            }
            "setStickerSetThumbnail"
        }
        Action::CustomEmojiThumbnail { emoji, .. } => {
            p["custom_emoji_id"] = json!(match emoji {
                Some(CustomEmojiId::BotApi(id)) => id.as_str(),
                None => "",
                _ => return Err(invalid("HTTP custom emoji ID required")),
            });
            "setCustomEmojiStickerSetThumbnail"
        }
    };
    Ok((method, p))
}
fn raw(bytes: bytes::Bytes) -> RawResponse {
    RawResponse {
        format: RawFormat::BotApi,
        bytes,
    }
}

fn result_slice(
    bytes: &[u8],
    result: Option<core::range::Range<usize>>,
) -> Result<&[u8], TransportError> {
    match result {
        Some(range) => Ok(&bytes[range]),
        None => Ok(http_result::<&RawValue>(bytes)?.get().as_bytes()),
    }
}

pub fn topic_icons_response(
    query: &TopicIconsQuery,
    bytes: bytes::Bytes,
) -> Result<TopicIconsResult, TransportError> {
    topic_icons_with_result(query, bytes, None)
}

fn topic_icons_with_result(
    query: &TopicIconsQuery,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
) -> Result<TopicIconsResult, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    let stickers = project_stickers(
        query.bot,
        result_slice(&bytes, result)?,
        sticker::MAX_TOPIC_ICONS,
        None,
    )?;
    let observed = TopicIconsResult::Full {
        query: query.clone(),
        hash: None,
        stickers,
        raw: raw(bytes),
    };
    observed.validate().map_err(|_| uncertain())?;
    Ok(observed)
}
fn project_file(bot: BotId, file: HttpFile) -> BotApiFile {
    BotApiFile {
        bot,
        kind: MediaKind::Sticker,
        file_id: file.file_id,
        file_unique_id: Some(file.file_unique_id),
    }
}

fn uploaded_file(bot: BotId, result: &[u8]) -> Result<BotApiFile, TransportError> {
    let HttpObject(file) = serde_json::from_slice(result).map_err(|_| uncertain())?;
    let file = project_file(bot, file);
    sticker::validate_http_file(&file, bot, Protocol::BotApi).map_err(|_| uncertain())?;
    Ok(file)
}
pub fn response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::BotApi)?;
    response_with_result(command, bytes, None)
}

fn response_with_result(
    command: &Command,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
) -> Result<Outcome, TransportError> {
    let result = result_slice(&bytes, result)?;
    let confirmation = if matches!(command.action, Action::Upload { .. }) {
        let file = uploaded_file(command.bot, result)?;
        Confirmation::Uploaded {
            file: Remote::BotApi(file),
            raw: raw(bytes),
        }
    } else {
        if result != b"true" {
            return Err(uncertain());
        }
        Confirmation::Accepted { raw: raw(bytes) }
    };
    Ok(Outcome {
        command: command.clone(),
        confirmation,
    })
}
#[derive(Deserialize)]
struct HttpSticker {
    file_id: String,
    file_unique_id: String,
    #[serde(rename = "type")]
    kind: Kind,
    is_animated: bool,
    is_video: bool,
    width: i32,
    height: i32,
    emoji: Option<String>,
    mask_position: Option<HttpObject<MaskPosition>>,
    custom_emoji_id: Option<String>,
    #[serde(default, deserialize_with = "http_some")]
    set_name: Option<String>,
}

impl HttpSticker {
    fn project(self, bot: BotId) -> Sticker {
        Sticker {
            file: Remote::BotApi(project_file(
                bot,
                HttpFile {
                    file_id: self.file_id,
                    file_unique_id: self.file_unique_id,
                },
            )),
            kind: self.kind,
            format: match (self.is_animated, self.is_video) {
                (true, true) => None,
                (true, false) => Some(Format::Animated),
                (false, true) => Some(Format::Video),
                (false, false) => Some(Format::Static),
            },
            emoji: self.emoji,
            emojis: None,
            keywords: None,
            mask_position: self.mask_position.map(|HttpObject(position)| position),
            custom_emoji_id: self.custom_emoji_id.map(CustomEmojiId::BotApi),
            width: Some(self.width),
            height: Some(self.height),
        }
    }
}

fn project_stickers(
    bot: BotId,
    stickers: &[u8],
    limit: usize,
    set_name: Option<&str>,
) -> Result<Vec<Sticker>, TransportError> {
    let mut decoder = serde_json::Deserializer::from_slice(stickers);
    let rows = BoundedSequence::try_new(limit, |HttpObject(s): HttpObject<HttpSticker>| {
        let matching_origin = set_name.is_none_or(|requested| {
            s.set_name
                .as_deref()
                .is_none_or(|origin| origin.eq_ignore_ascii_case(requested))
        });
        if !matching_origin {
            return Err(uncertain());
        }
        project_sticker(bot, s)
    })
    .deserialize(&mut decoder)
    .map_err(|_| uncertain())?;
    decoder.end().map_err(|_| uncertain())?;
    Ok(rows)
}

pub(crate) fn sticker(bot: BotId, v: &Value) -> Result<Sticker, TransportError> {
    let HttpObject(s) = HttpObject::<HttpSticker>::deserialize(v).map_err(|_| uncertain())?;
    let sticker = project_sticker(bot, s)?;
    sticker
        .validate(bot, Protocol::BotApi)
        .map_err(|_| uncertain())?;
    Ok(sticker)
}

pub(super) fn profile_sticker(bot: BotId, raw: &RawValue) -> Result<Sticker, TransportError> {
    super::updates::payload::check_unique_fields(raw.get()).map_err(|_| uncertain())?;
    let HttpObject(s) = serde_json::from_str(raw.get()).map_err(|_| uncertain())?;
    project_sticker(bot, s)
}

fn project_sticker(bot: BotId, s: HttpSticker) -> Result<Sticker, TransportError> {
    let s = s.project(bot);
    if s.format.is_none() {
        return Err(uncertain());
    }
    Ok(s)
}

#[derive(Deserialize)]
struct HttpSet<'a> {
    name: String,
    title: String,
    sticker_type: Kind,
    #[serde(borrow)]
    stickers: &'a RawValue,
}

pub fn set_response(query: &SetQuery, bytes: bytes::Bytes) -> Result<SetResult, TransportError> {
    set_with_result(query, bytes, None)
}

fn set_with_result(
    query: &SetQuery,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
) -> Result<SetResult, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    let HttpObject(v): HttpObject<HttpSet<'_>> =
        serde_json::from_slice(result_slice(&bytes, result)?).map_err(|_| uncertain())?;
    if !v.name.eq_ignore_ascii_case(name(query.set.as_ref())?) {
        return Err(uncertain());
    }
    let stickers = project_stickers(
        query.bot,
        v.stickers.get().as_bytes(),
        sticker::MAX_SET_STICKERS,
        Some(&v.name),
    )?;
    let set = SetSnapshot {
        bot: query.bot,
        protocol: Protocol::BotApi,
        name: v.name,
        title: v.title,
        native_id: None,
        kind: v.sticker_type,
        needs_repainting: None,
        hash: None,
        stickers,
        raw: raw(bytes),
    };
    set.validate().map_err(|_| uncertain())?;
    Ok(SetResult::Full(Box::new(set)))
}
pub fn emoji_response(
    query: &EmojiQuery,
    bytes: bytes::Bytes,
) -> Result<EmojiResult, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    emoji_with_result(query, bytes, None, &query.ids.iter().collect())
}

fn emoji_with_result(
    query: &EmojiQuery,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
    requested: &BTreeSet<&CustomEmojiId>,
) -> Result<EmojiResult, TransportError> {
    let source = result_slice(&bytes, result)?;
    let stickers = project_stickers(query.bot, source, requested.len(), None)?;
    query
        .validate_emoji_stickers(requested, &stickers)
        .map_err(|_| uncertain())?;
    Ok(EmojiResult {
        query: query.clone(),
        stickers,
        raw: raw(bytes),
    })
}

async fn prepare<'a>(
    source: &MediaSource,
    cancel: &CancellationToken,
    #[cfg(feature = "assets")] assets: Option<&'a crate::assets::Assets>,
) -> Result<sticker::upload::Prepared<'a>, TransportError> {
    tokio::select! {biased;
        _=cancel.cancelled()=>Err(TransportError::Retryable("sticker preparation cancelled".into())),
        result=sticker::upload::prepare(source,#[cfg(feature="assets")] assets)=>result.map_err(read_error),
    }
}
async fn upload(
    client: &Client,
    owner: UserId,
    file: &File,
    cancel: &CancellationToken,
    #[cfg(feature = "assets")] assets: Option<&crate::assets::Assets>,
) -> Result<(bytes::Bytes, core::range::Range<usize>), TransportError> {
    let prepared = prepare(
        &file.source,
        cancel,
        #[cfg(feature = "assets")]
        assets,
    )
    .await?;
    let mut uploads = vec![];
    let filename = file.as_ref().filename();
    let attachment = render::source(
        &prepared.source,
        "sticker",
        filename,
        Some(file.format.mime_type(filename.unwrap_or(""))),
        &mut uploads,
    )?;
    client
        .request_raw_result_with_uploads(
            UPLOAD,
            &json!({"user_id":owner.0,"sticker":attachment,"sticker_format":file.format.as_str()}),
            uploads,
        )
        .await
        .map_err(|e| e.transport_error())
}
async fn execute(
    client: &Client,
    command: &Command,
    cancel: &CancellationToken,
    #[cfg(feature = "assets")] assets: Option<&crate::assets::Assets>,
) -> Result<Outcome, TransportError> {
    command.validate(client.bot(), Protocol::BotApi)?;
    let client = client
        .with_cancellation(cancel.clone())
        .with_upload_operation(Some(command.id));
    if let Action::Upload { owner, file } = &command.action {
        let (bytes, result) = upload(
            &client,
            *owner,
            file,
            cancel,
            #[cfg(feature = "assets")]
            assets,
        )
        .await?;
        return response_with_result(command, bytes, Some(result));
    }
    let mut files = Vec::with_capacity(command.action.inputs().len());
    for input in command.action.inputs() {
        if input.file.fresh() {
            let (bytes, result) = upload(
                &client,
                command.action.owner().expect("sticker input owner"),
                &input.file,
                cancel,
                #[cfg(feature = "assets")]
                assets,
            )
            .await
            .map_err(read_error)?;
            files.push(
                uploaded_file(command.bot, &bytes[result])
                    .map_err(read_error)?
                    .file_id,
            );
        } else {
            files.push(match &input.file.source {
                MediaSource::BotApi(v) => v.file_id.clone(),
                MediaSource::Url(v) => v.clone(),
                _ => return Err(invalid("invalid prepared HTTP sticker source")),
            });
        }
    }
    let mut uploads = vec![];
    let prepared = if let Action::Thumbnail {
        format,
        source: Some(source),
        ..
    } = &command.action
    {
        Some((
            FileRef::new(*format, source),
            prepare(
                source,
                cancel,
                #[cfg(feature = "assets")]
                assets,
            )
            .await?,
        ))
    } else {
        None
    };
    let attachment = if let Some((file, prepared)) = &prepared {
        let name = file.filename();
        Some(render::source(
            &prepared.source,
            "thumbnail",
            name,
            Some(file.format.mime_type(name.unwrap_or(""))),
            &mut uploads,
        )?)
    } else {
        None
    };
    let (method, params) = request(
        client.bot(),
        command,
        &files,
        attachment.as_ref().and_then(Value::as_str),
    )?;
    let (bytes, result) = client
        .request_raw_result_with_uploads(method, &params, uploads)
        .await
        .map_err(|e| e.transport_error())?;
    response_with_result(command, bytes, Some(result))
}

#[derive(Clone)]
pub struct Adapter {
    client: Client,
    #[cfg(feature = "assets")]
    assets: Option<std::sync::Arc<crate::assets::Assets>>,
}
impl Adapter {
    pub fn new(client: Client) -> Self {
        Self {
            client,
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
        self.client.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
    }
    async fn execute(
        &self,
        c: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        execute(
            &self.client,
            c,
            cancel,
            #[cfg(feature = "assets")]
            self.assets.as_deref(),
        )
        .await
    }
}
#[async_trait::async_trait]
impl Transport<Command> for Client {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        Protocol::BotApi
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
impl ReadTransport for Client {
    async fn forum_topic_icons(
        &self,
        q: &TopicIconsQuery,
        cancel: &CancellationToken,
    ) -> Result<TopicIconsResult, TransportError> {
        q.validate(self.bot(), Protocol::BotApi)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(GET_ICONS, &json!({}))
            .await
            .map_err(|e| read_error(e.transport_error()))?;
        topic_icons_with_result(q, bytes, Some(result)).map_err(read_error)
    }
    async fn sticker_set(
        &self,
        q: &SetQuery,
        cancel: &CancellationToken,
    ) -> Result<SetResult, TransportError> {
        q.validate(self.bot(), Protocol::BotApi)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(GET_SET, &json!({"name":name(q.set.as_ref())?}))
            .await
            .map_err(|e| read_error(e.transport_error()))?;
        set_with_result(q, bytes, Some(result)).map_err(read_error)
    }
    async fn custom_emoji(
        &self,
        q: &EmojiQuery,
        cancel: &CancellationToken,
    ) -> Result<EmojiResult, TransportError> {
        q.validate(self.bot(), Protocol::BotApi)?;
        #[derive(Serialize)]
        struct Request<'a> {
            custom_emoji_ids: Vec<&'a str>,
        }

        let mut requested = BTreeSet::new();
        let request = Request {
            custom_emoji_ids: q
                .ids
                .iter()
                .filter(|id| requested.insert(*id))
                .map(|id| match id {
                    CustomEmojiId::BotApi(v) => v.as_str(),
                    _ => unreachable!("validated HTTP emoji"),
                })
                .collect(),
        };
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(GET_EMOJI, &request)
            .await
            .map_err(|e| read_error(e.transport_error()))?;
        emoji_with_result(q, bytes, Some(result), &requested).map_err(read_error)
    }
}
#[async_trait::async_trait]
impl ReadTransport for Adapter {
    async fn forum_topic_icons(
        &self,
        q: &TopicIconsQuery,
        cancel: &CancellationToken,
    ) -> Result<TopicIconsResult, TransportError> {
        self.client.forum_topic_icons(q, cancel).await
    }
    async fn sticker_set(
        &self,
        q: &SetQuery,
        c: &CancellationToken,
    ) -> Result<SetResult, TransportError> {
        self.client.sticker_set(q, c).await
    }
    async fn custom_emoji(
        &self,
        q: &EmojiQuery,
        c: &CancellationToken,
    ) -> Result<EmojiResult, TransportError> {
        self.client.custom_emoji(q, c).await
    }
}
