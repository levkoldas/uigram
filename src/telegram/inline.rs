//! Native inline answer mapping through the published Grammers schema.
use super::{GrammersTransport, io, mapping, media};
use crate::{
    inline::{self, Answer, Prepare, Prepared, Query, ResultItem, ResultsButton},
    model::*,
    preview::{LinkPreview, PreviewSize},
    receipt::split_tl_bytes,
    transport::TransportError,
};
use async_trait::async_trait;
use grammers_client::tl::{self, Deserializable, Identifiable};
use tokio_util::sync::CancellationToken;

// messages.botPreparedInlineMessage id:string expire_date:int
// Boxed constructor, padded long-form string and one TL int.
const PREPARED_REPLY_LIMIT: usize = 4 + (4 + inline::MAX_PREPARED_ID_BYTES).next_multiple_of(4) + 4;
const PREPARED_CONSTRUCTOR: [u8; 4] =
    tl::types::messages::BotPreparedInlineMessage::CONSTRUCTOR_ID.to_le_bytes();
const INVALID_PREPARED_REPLY: &str = "invalid prepared message response";

struct PreparedReply(Result<Prepared, &'static str>);

impl Deserializable for PreparedReply {
    fn from_bytes(bytes: &[u8]) -> tl::deserialize::Result<Self> {
        // The SDK sender pool and RenderRpc both pass the original complete body.
        Ok(Self(decode_prepared_reply(bytes)))
    }

    fn deserialize(_: &mut tl::Cursor<'_>) -> tl::deserialize::Result<Self> {
        // This decoder requires the whole body, not a nested TL cursor.
        Err(tl::deserialize::Error::UnexpectedEof)
    }
}

fn decode_prepared_reply(bytes: &[u8]) -> Result<Prepared, &'static str> {
    if bytes.len() > PREPARED_REPLY_LIMIT {
        return Err("native response exceeds resource bound");
    }
    let fields = bytes
        .strip_prefix(&PREPARED_CONSTRUCTOR)
        .ok_or(INVALID_PREPARED_REPLY)?;
    let (id, expiry) = split_tl_bytes(fields).ok_or(INVALID_PREPARED_REPLY)?;
    let expire_date = i32::from_le_bytes(expiry.try_into().map_err(|_| INVALID_PREPARED_REPLY)?);
    let expires_at = u64::try_from(expire_date).map_err(|_| "negative prepared message expiry")?;
    if id.is_empty() || id.len() > inline::MAX_PREPARED_ID_BYTES || id.contains(&0) {
        return Err(INVALID_PREPARED_REPLY);
    }
    let id = std::str::from_utf8(id).map_err(|_| INVALID_PREPARED_REPLY)?;
    if expires_at == 0 {
        return Err("prepared message response lacks expiry");
    }
    Ok(Prepared {
        id: id.to_owned(),
        expires_at,
    })
}

fn native_kind(kind: MediaKind) -> &'static str {
    match kind {
        MediaKind::Photo => "photo",
        MediaKind::Video => "video",
        MediaKind::Animation => "gif",
        MediaKind::Document => "file",
        MediaKind::Audio => "audio",
        MediaKind::Voice => "voice",
        MediaKind::Sticker => "sticker",
        _ => unreachable!("validated inline media kind"),
    }
}

fn before_dispatch(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(reason) => TransportError::Retryable(reason),
        TransportError::NotFound | TransportError::NotModified => {
            inline::invalid("inline preparation lookup did not return usable input")
        }
        other => other,
    }
}
fn thumbnail(value: &inline::Thumbnail) -> Result<tl::enums::InputWebDocument, TransportError> {
    let attributes = match (value.width, value.height) {
        (Some(w), Some(h)) => vec![tl::types::DocumentAttributeImageSize { w, h }.into()],
        (None, None) => vec![],
        _ => {
            return Err(inline::unsupported(
                "native inline thumbnails need both dimensions or neither",
            ));
        }
    };
    Ok(tl::types::InputWebDocument {
        url: value.url.clone(),
        size: 0,
        mime_type: value.mime_type.clone(),
        attributes,
    }
    .into())
}
impl GrammersTransport {
    /// Resolve users and login bots, then return the exact inspectable request.
    /// No inline answer is sent and no media is uploaded by this method.
    pub async fn inline_result(
        &self,
        result: &ResultItem,
    ) -> Result<tl::enums::InputBotInlineResult, TransportError> {
        result.validate_definition(self.bot)?;
        self.lower_inline_result(&inline::scope(self.bot), result)
            .await
    }

    // The caller has checked the definition. Recheck dates at lowering, which
    // can follow awaited peer or earlier result resolution.
    async fn lower_inline_result(
        &self,
        scope: &Scope,
        result: &ResultItem,
    ) -> Result<tl::enums::InputBotInlineResult, TransportError> {
        result.validate_dates_at(crate::text::unix_now())?;
        match &result.presentation {
            Some(inline::Presentation::Contact(contact)) if contact.vcard.is_some() => {
                return Err(inline::unsupported(
                    "native contact previews cannot carry a vCard; put it in the posted message",
                ));
            }
            Some(inline::Presentation::Venue(venue))
                if venue.foursquare.is_some() || venue.google_place.is_some() =>
            {
                return Err(inline::unsupported(
                    "native venue previews cannot carry provider metadata; put it in the posted message",
                ));
            }
            _ => {}
        }
        let markup = self.logins.markup(&result.message.keyboard).await?;
        let send_message = match &result.message.content {
            Content::Widget(value) => super::widget::inline_message(
                self.bot,
                value,
                Some(self.entities(&value.caption).await?),
                markup,
            )?,
            Content::Geo(value) => super::location::inline(value, markup)?,
            Content::Game(game) => {
                return Ok(tl::types::InputBotInlineResultGame {
                    id: result.id.clone(),
                    short_name: game.short_name.clone(),
                    send_message: tl::types::InputBotInlineMessageGame {
                        reply_markup: markup,
                    }
                    .into(),
                }
                .into());
            }
            Content::Invoice(value) => super::invoice::inline_message(value, markup)?.into(),
            Content::Poll(_) | Content::PaidMedia(_) | Content::Checklist(_) => {
                return Err(TransportError::Unsupported(
                    "polls, paid media and checklists are not inline result content".into(),
                ));
            }
            Content::Contact(value) => {
                let value = media::contact(value)?;
                tl::types::InputBotInlineMessageMediaContact {
                    phone_number: value.phone_number,
                    first_name: value.first_name,
                    last_name: value.last_name,
                    vcard: value.vcard,
                    reply_markup: markup,
                }
                .into()
            }
            Content::Venue(value) => {
                let value = media::venue(value)?;
                tl::types::InputBotInlineMessageMediaVenue {
                    geo_point: value.geo_point,
                    title: value.title,
                    address: value.address,
                    provider: value.provider,
                    venue_id: value.venue_id,
                    venue_type: value.venue_type,
                    reply_markup: markup,
                }
                .into()
            }
            Content::Text { text, link_preview } => {
                let entities = Some(self.entities(text).await?);
                match link_preview {
                    LinkPreview::Url {
                        url,
                        size,
                        above_text,
                    } => tl::types::InputBotInlineMessageMediaWebPage {
                        invert_media: *above_text,
                        force_large_media: *size == Some(PreviewSize::Large),
                        force_small_media: *size == Some(PreviewSize::Small),
                        optional: true,
                        message: text.plain.clone(),
                        entities,
                        url: url.clone(),
                        reply_markup: markup,
                    }
                    .into(),
                    _ => tl::types::InputBotInlineMessageText {
                        no_webpage: link_preview.is_disabled(),
                        invert_media: link_preview.above_text(),
                        message: text.plain.clone(),
                        entities,
                        reply_markup: markup,
                    }
                    .into(),
                }
            }
            Content::Rich(rich) => {
                let rich_message = self
                    .rich_input(scope, rich, &mut self.upload_batch(None))
                    .await?;
                tl::types::InputBotInlineMessageRichMessage {
                    reply_markup: markup,
                    rich_message,
                }
                .into()
            }
            Content::Location {
                latitude,
                longitude,
            } => tl::types::InputBotInlineMessageMediaGeo {
                geo_point: tl::types::InputGeoPoint {
                    lat: *latitude,
                    long: *longitude,
                    accuracy_radius: None,
                }
                .into(),
                heading: None,
                period: None,
                proximity_notification_radius: None,
                reply_markup: markup,
            }
            .into(),
            Content::Media {
                caption,
                caption_above,
                ..
            } => tl::types::InputBotInlineMessageMediaAuto {
                invert_media: *caption_above,
                message: caption.plain.clone(),
                entities: Some(self.entities(caption).await?),
                reply_markup: markup,
            }
            .into(),
        };
        let mut content = None;
        let kind = match result.display() {
            inline::Display::Media(media) => {
                let kind = native_kind(media.kind);
                match &media.source {
                    MediaSource::Reference(reference) if media.kind == MediaKind::Photo => {
                        if result.title.is_some() || result.description.is_some() {
                            return Err(inline::unsupported(
                                "native cached inline photos have no title/description fields",
                            ));
                        }
                        return Ok(tl::types::InputBotInlineResultPhoto {
                            id: result.id.clone(),
                            r#type: kind.into(),
                            photo: tl::types::InputPhoto {
                                id: reference.id,
                                access_hash: reference.access_hash,
                                file_reference: reference.file_reference.to_vec(),
                            }
                            .into(),
                            send_message,
                        }
                        .into());
                    }
                    MediaSource::Reference(reference) => {
                        return Ok(tl::types::InputBotInlineResultDocument {
                            id: result.id.clone(),
                            r#type: kind.into(),
                            title: result.title.clone(),
                            description: result.description.clone(),
                            document: tl::types::InputDocument {
                                id: reference.id,
                                access_hash: reference.access_hash,
                                file_reference: reference.file_reference.to_vec(),
                            }
                            .into(),
                            send_message,
                        }
                        .into());
                    }
                    MediaSource::Url(url) => {
                        if matches!(media.kind, MediaKind::Audio | MediaKind::Voice)
                            && media
                                .duration_seconds
                                .is_some_and(|seconds| seconds.ceil() > i32::MAX as f64)
                        {
                            return Err(inline::invalid(
                                "native inline audio duration exceeds i32 seconds",
                            ));
                        }
                        let mut attributes = media::attributes(media);
                        if media.kind == MediaKind::Photo {
                            match (media.width, media.height) {
                                (Some(w), Some(h)) => attributes
                                    .push(tl::types::DocumentAttributeImageSize { w, h }.into()),
                                (None, None) => {}
                                _ => {
                                    return Err(inline::unsupported(
                                        "native inline photos need both dimensions or neither",
                                    ));
                                }
                            }
                        }
                        content = Some(
                            tl::types::InputWebDocument {
                                url: url.clone(),
                                size: 0,
                                mime_type: media.mime_type.clone(),
                                attributes,
                            }
                            .into(),
                        );
                    }
                    _ => {
                        return Err(inline::unsupported(
                            "native inline results require native references or URLs",
                        ));
                    }
                }
                kind
            }
            inline::Display::Location { .. } => "geo",
            inline::Display::Contact(_) => "contact",
            inline::Display::Venue(_) => "venue",
            _ => "article",
        };
        Ok(tl::types::InputBotInlineResult {
            id: result.id.clone(),
            r#type: kind.into(),
            title: result.title.clone().or_else(|| match result.display() {
                inline::Display::Venue(venue) => Some(venue.title.clone()),
                inline::Display::Contact(contact) => Some(match &contact.last_name {
                    Some(last) => format!("{} {last}", contact.first_name),
                    None => contact.first_name.clone(),
                }),
                _ => None,
            }),
            description: result
                .description
                .clone()
                .or_else(|| match result.display() {
                    inline::Display::Venue(venue) => Some(venue.address.clone()),
                    inline::Display::Contact(contact) => Some(contact.phone_number.clone()),
                    inline::Display::Location {
                        latitude,
                        longitude,
                    } => Some(format!("{latitude} {longitude}")),
                    _ => None,
                }),
            url: result.url.clone(),
            thumb: result.thumbnail.as_ref().map(thumbnail).transpose()?,
            content,
            send_message,
        }
        .into())
    }
    pub async fn inline_answer_request(
        &self,
        query: &Query<'_>,
        answer: &Answer,
    ) -> Result<tl::functions::messages::SetInlineBotResults, TransportError> {
        query.validate()?;
        answer.validate(self.bot)?;
        if query.bot != self.bot {
            return Err(inline::invalid("inline query belongs to another bot"));
        }
        let query_id = query.id.as_mtproto().ok_or_else(|| {
            inline::unsupported("native inline answers require an MTProto query ID")
        })?;
        let mut results = Vec::with_capacity(answer.results.len());
        if !answer.results.is_empty() {
            let scope = inline::scope(self.bot);
            for result in &answer.results {
                results.push(self.lower_inline_result(&scope, result).await?);
            }
        }
        let (switch_pm, switch_webview) = match &answer.button {
            Some(ResultsButton::Start { text, parameter }) => (
                Some(
                    tl::types::InlineBotSwitchPm {
                        text: text.clone(),
                        start_param: parameter.clone(),
                    }
                    .into(),
                ),
                None,
            ),
            Some(ResultsButton::WebApp { text, url }) => (
                None,
                Some(
                    tl::types::InlineBotWebView {
                        text: text.clone(),
                        url: url.clone(),
                    }
                    .into(),
                ),
            ),
            None => (None, None),
        };
        Ok(tl::functions::messages::SetInlineBotResults {
            gallery: answer.gallery.unwrap_or(false),
            private: answer.personal,
            query_id,
            results,
            cache_time: answer.cache_time as i32,
            next_offset: Some(answer.next_offset.clone()),
            switch_pm,
            switch_webview,
        })
    }
    pub async fn inline_prepare_request(
        &self,
        request: &Prepare,
    ) -> Result<tl::functions::messages::SavePreparedInlineMessage, TransportError> {
        request.validate()?;
        if request.bot != self.bot {
            return Err(inline::invalid("prepared message belongs to another bot"));
        }
        let user_id = mapping::input_user(
            self.resolver.resolve(Peer::User(request.user.0)).await?,
            request.user,
        )?;
        use tl::enums::InlineQueryPeerType as P;
        let mut peer_types = Vec::new();
        if request.chats.users {
            peer_types.push(P::Pm);
        }
        if request.chats.bots {
            peer_types.push(P::BotPm);
        }
        if request.chats.groups {
            peer_types.extend([P::Chat, P::Megagroup]);
        }
        if request.chats.channels {
            peer_types.push(P::Broadcast);
        }
        Ok(tl::functions::messages::SavePreparedInlineMessage {
            user_id,
            peer_types: Some(peer_types),
            result: self
                .lower_inline_result(&inline::scope(self.bot), &request.result)
                .await?,
        })
    }
}
#[async_trait]
impl inline::Transport for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> crate::receipt::Protocol {
        crate::receipt::Protocol::Native
    }
    async fn answer(
        &self,
        query: &Query<'_>,
        answer: &Answer,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let _permit = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(TransportError::Retryable("inline answer cancelled before dispatch".into())),
            permit = self.permits.acquire() => permit.map_err(|_| inline::invalid("adapter closed"))?,
        };
        let request = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(TransportError::Retryable("inline answer cancelled before dispatch".into())),
            request = self.inline_answer_request(query, answer) => request.map_err(before_dispatch)?,
        };
        let accepted = io::mutate(self.invoke_render_rpc(None, &request), cancel).await?;
        if !accepted {
            return Err(TransportError::Uncertain(
                "Telegram did not confirm inline answer".into(),
            ));
        }
        Ok(())
    }
    async fn prepare(
        &self,
        request: &Prepare,
        cancel: &CancellationToken,
    ) -> Result<Prepared, TransportError> {
        let _permit = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(TransportError::Retryable("prepared message cancelled before dispatch".into())),
            permit = self.permits.acquire() => permit.map_err(|_| inline::invalid("adapter closed"))?,
        };
        let request = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(TransportError::Retryable("prepared message cancelled before dispatch".into())),
            request = self.inline_prepare_request(request) => request.map_err(before_dispatch)?,
        };
        let PreparedReply(result) =
            io::mutate(self.invoke_render_reply(None, &request), cancel).await?;
        result.map_err(|reason| TransportError::Uncertain(reason.into()))
    }
}
