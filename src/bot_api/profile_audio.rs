//! HTTP profile-audio pages and the first audio in account snapshots.
use super::{
    ApiError, Client,
    profile_photo::{PageField, WireSize, project_rows},
};
use crate::{
    event::RawFormat,
    model::{BotApiFile, BotId, MediaKind},
    profile::audio::{self, Audio, HttpAudio, Page, Query, ReadTransport, invalid},
    receipt::{HttpObject, Protocol, http_some, http_success},
    transport::{RawResponse, TransportError},
};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use tokio_util::sync::CancellationToken;

const METHOD: &str = "getUserProfileAudios";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    method
        .eq_ignore_ascii_case(METHOD)
        .then_some(audio::MAX_RESPONSE_BYTES)
}

pub fn request(bot: BotId, query: &Query) -> Result<(&'static str, Value), TransportError> {
    query.validate(bot, Protocol::BotApi)?;
    Ok((
        METHOD,
        json!({"user_id":query.user.0,"offset":query.offset,"limit":query.limit}),
    ))
}
#[derive(Deserialize)]
pub(crate) struct WireAudio {
    file_id: String,
    file_unique_id: String,
    duration: u32,
    title: Option<String>,
    performer: Option<String>,
    file_name: Option<String>,
    mime_type: Option<String>,
    file_size: Option<u64>,
    #[serde(default, deserialize_with = "http_some")]
    thumbnail: Option<HttpObject<WireSize>>,
}
impl WireAudio {
    pub(crate) fn observation(self, bot: BotId) -> Audio {
        Audio::Http(HttpAudio {
            file: BotApiFile {
                bot,
                kind: MediaKind::Audio,
                file_id: self.file_id,
                file_unique_id: Some(self.file_unique_id),
            },
            duration: self.duration,
            title: self.title,
            performer: self.performer,
            filename: self.file_name,
            mime_type: self.mime_type,
            bytes: self.file_size,
            thumbnail: self.thumbnail.map(|HttpObject(v)| v.observation(bot)),
        })
    }
}
pub fn response(query: &Query, bytes: bytes::Bytes) -> Result<Page, TransportError> {
    query.validate(query.bot, Protocol::BotApi)?;
    response_with_result(query, bytes, None)
}

fn response_with_result(
    query: &Query,
    bytes: bytes::Bytes,
    result: Option<core::range::Range<usize>>,
) -> Result<Page, TransportError> {
    if bytes.is_empty() || bytes.len() > audio::MAX_RESPONSE_BYTES {
        return Err(invalid("invalid profile audio response size"));
    }
    let invalid_response = || invalid("invalid HTTP profile audio response");
    let result = match result {
        Some(range) => &bytes[range],
        None => http_success::<&RawValue>(&bytes)
            .ok_or_else(invalid_response)?
            .get()
            .as_bytes(),
    };
    let (total, audios) = project_rows(
        result,
        PageField::Audios,
        usize::from(query.limit),
        |HttpObject(v): HttpObject<WireAudio>| v.observation(query.bot),
    )
    .map_err(|_| invalid_response())?;
    let page = Page {
        query: query.clone(),
        total,
        audios: Some(audios),
        raw: RawResponse {
            format: RawFormat::BotApi,
            bytes,
        },
    };
    page.validate()?;
    Ok(page)
}
#[async_trait::async_trait]
impl ReadTransport for Client {
    async fn profile_audios(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Page, TransportError> {
        let (method, params) = request(self.bot(), query)?;
        let (bytes, result) = self
            .with_cancellation(cancel.clone())
            .request_raw_result(method, &params)
            .await
            .map_err(|error| match error {
                ApiError::MethodResponseTooLarge { .. } => {
                    invalid("invalid profile audio response size")
                }
                other => audio::read_error(other.transport_error()),
            })?;
        response_with_result(query, bytes, Some(result))
    }
}
