//! Ordinary HTTP user photo listings. Native identity filters are unsupported.
use super::{ApiError, Client};
use crate::{
    event::RawFormat,
    model::{BotApiFile, BotId, MediaKind},
    profile::photo::{self, HttpSize, Page, Photo, Query, ReadTransport, Selection, invalid},
    receipt::{BoundedSequence, BoundedVec, HttpObject, Protocol, http_success},
    transport::{RawResponse, TransportError},
};
use serde::{
    Deserialize, Deserializer,
    de::{Error, IgnoredAny, MapAccess, Visitor},
};
use serde_json::{Value, json, value::RawValue};
use tokio_util::sync::CancellationToken;

const METHOD: &str = "getUserProfilePhotos";

pub(super) fn success_response_limit(method: &str) -> Option<usize> {
    method
        .eq_ignore_ascii_case(METHOD)
        .then_some(photo::MAX_RESPONSE_BYTES)
}

pub fn request(bot: BotId, query: &Query) -> Result<(&'static str, Value), TransportError> {
    query.validate(bot, Protocol::BotApi)?;
    let Selection::Page { offset, limit, .. } = query.selection else {
        return Err(TransportError::Unsupported(
            "exact profile-photo lookup requires native Telegram".into(),
        ));
    };
    Ok((
        METHOD,
        json!({"user_id":query.user.0,"offset":offset,"limit":limit}),
    ))
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(field_identifier, rename_all = "snake_case")]
pub(super) enum PageField {
    TotalCount,
    Audios,
    Photos,
    #[serde(other)]
    Other,
}

pub(super) fn project_rows<'de, T, U, F>(
    result: &'de [u8],
    field: PageField,
    limit: usize,
    project: F,
) -> Result<(u32, Vec<U>), serde_json::Error>
where
    T: Deserialize<'de>,
    F: FnMut(T) -> U,
{
    struct PageRows<S> {
        field: PageField,
        rows: S,
    }
    impl<'de, U, S: serde::de::DeserializeSeed<'de, Value = Vec<U>>> Visitor<'de> for PageRows<S> {
        type Value = (u32, Vec<U>);

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a profile page object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut total = None;
            let mut rows = None;
            let mut seed = Some(self.rows);
            while let Some(field) = map.next_key::<PageField>()? {
                if field == PageField::TotalCount {
                    if total.is_some() {
                        return Err(A::Error::duplicate_field("total_count"));
                    }
                    total = Some(map.next_value()?);
                } else if field == self.field {
                    let seed = seed
                        .take()
                        .ok_or_else(|| A::Error::custom("duplicate profile collection"))?;
                    rows = Some(map.next_value_seed(seed)?);
                } else {
                    map.next_value::<IgnoredAny>()?;
                }
            }
            Ok((
                total.ok_or_else(|| A::Error::missing_field("total_count"))?,
                rows.ok_or_else(|| A::Error::custom("missing profile collection"))?,
            ))
        }
    }

    let mut decoder = serde_json::Deserializer::from_slice(result);
    let page = decoder.deserialize_map(PageRows {
        field,
        rows: BoundedSequence::new(limit, project),
    })?;
    decoder.end()?;
    Ok(page)
}
#[derive(Deserialize)]
pub(super) struct WireSize {
    file_id: String,
    file_unique_id: String,
    width: u32,
    height: u32,
    file_size: Option<u64>,
}
impl WireSize {
    pub(super) fn observation(self, bot: BotId) -> HttpSize {
        HttpSize {
            file: BotApiFile {
                bot,
                kind: MediaKind::Photo,
                file_id: self.file_id,
                file_unique_id: Some(self.file_unique_id),
            },
            width: self.width,
            height: self.height,
            bytes: self.file_size,
        }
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
    if bytes.is_empty() || bytes.len() > photo::MAX_RESPONSE_BYTES {
        return Err(invalid("oversized or empty profile-photo response"));
    }
    let invalid_response = || invalid("invalid HTTP profile-photo response");
    let result = match result {
        Some(range) => &bytes[range],
        None => http_success::<&RawValue>(&bytes)
            .ok_or_else(invalid_response)?
            .get()
            .as_bytes(),
    };
    let (total, photos) = project_rows(
        result,
        PageField::Photos,
        query.selection.limit(),
        |BoundedVec::<HttpObject<WireSize>, 4>(sizes)| Photo::Http {
            sizes: sizes
                .into_iter()
                .map(|HttpObject(size)| size.observation(query.bot))
                .collect(),
        },
    )
    .map_err(|_| invalid_response())?;
    let page = Page {
        query: query.clone(),
        total: Some(total),
        photos,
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
    async fn profile_photos(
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
                    invalid("oversized or empty profile-photo response")
                }
                other => photo::read_error(other.transport_error()),
            })?;
        response_with_result(query, bytes, Some(result))
    }
}
