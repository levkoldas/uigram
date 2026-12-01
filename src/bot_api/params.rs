//! Corrected parameters for verified Frankenstein 0.53 schema mismatches.
//! Other methods use the published SDK types re-exported by the parent module.
use super::{
    ApiError, AsyncTelegramApi, Client, FieldNames, Upload, UploadSource, WireText,
    upload::{Part, Payload},
};
use bytes::Bytes;
use frankenstein::{
    ParseMode,
    payments::StarTransactions,
    response::MethodResponse,
    types::{ChatAdministratorRights, ChatId, MessageEntity, ReactionType},
};
use futures_util::{StreamExt, stream};
use reqwest::Body;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, MapAccess, Visitor},
};
use serde_json::value::RawValue;
use std::{borrow::Cow, collections::BTreeMap, fmt, num::NonZeroI64};

pub(super) fn normalize(
    method: &str,
    mut bytes: Vec<u8>,
    max_bytes: usize,
    files: &mut [Upload],
) -> Result<Vec<u8>, ApiError> {
    let named = |name| method.eq_ignore_ascii_case(name);
    let live_photo = named("sendLivePhoto");
    let alias = if named("convertGiftToStars") || named("upgradeGift") || named("transferGift") {
        Some(("owner_gift_id", "owned_gift_id"))
    } else if named("transferBusinessAccountStars") {
        Some(("start_count", "star_count"))
    } else if live_photo {
        Some(("media", "live_photo"))
    } else {
        None
    };
    if let Some((sdk, current)) = alias {
        let mut parts = files
            .iter_mut()
            .filter(|file| live_photo && file.sdk_file && file.field == sdk);
        let part = parts.next();
        let [sdk_value, canonical, photo] = if part.is_some() {
            select(&bytes, [sdk, current, "photo"])?
        } else {
            let [sdk_value, canonical] = select(&bytes, [sdk, current])?;
            [sdk_value, canonical, None]
        };
        let conflict = || ApiError::Invalid("conflicting SDK/current parameter aliases".into());
        if sdk_value.is_some() && canonical.is_some() {
            return Err(conflict());
        }
        if let Some(part) = part
            && sdk_value.is_some_and(|value| sdk_file(value.get(), part))
        {
            if let Some(photo) = photo
                && wire_text(photo.get())?.as_deref() == Some("attach://media")
            {
                // The direct SDK video and the still would claim the same file.
                return Err(conflict());
            }
            for part in std::iter::once(part).chain(parts) {
                part.field = current.into();
            }
        }
        if let Some(value) = sdk_value {
            let offset = value.get().as_ptr().addr() - bytes.as_ptr().addr();
            rename_field(&mut bytes, offset, current, max_bytes)?;
        }
    } else if named("sendMessageDraft") || named("sendRichMessageDraft") {
        let [draft_id] = select(&bytes, ["draft_id"])?;
        if draft_id.is_none_or(|value| serde_json::from_str::<NonZeroI64>(value.get()).is_err()) {
            return Err(ApiError::Invalid(
                "draft_id is required and must be non-zero".into(),
            ));
        }
    } else if named("declineSuggestedPost") {
        let [send_date] = select(&bytes, ["send_date"])?;
        if send_date.is_some() {
            return Err(ApiError::Invalid(
                "declineSuggestedPost takes comment, not send_date; use bot_api::params".into(),
            ));
        }
    } else if named("getStarTransactions") {
        let [limit] = select(&bytes, ["limit"])?;
        if limit
            .is_some_and(|value| !matches!(serde_json::from_str::<u8>(value.get()), Ok(1..=100)))
        {
            return Err(ApiError::Invalid(
                "transaction limit must be between 1 and 100".into(),
            ));
        }
    }
    Ok(bytes)
}

// Check names without rebuilding the object or decoding unrelated values.
fn select<'a, const N: usize>(
    bytes: &'a [u8],
    names: [&str; N],
) -> Result<[Option<&'a RawValue>; N], ApiError> {
    let mut selected = [None; N];
    let mut seen = FieldNames::default();
    visit_fields(bytes, |key, value| {
        if let Some(i) = names.iter().position(|name| *name == key) {
            selected[i] = Some(value);
        }
        seen.insert(key)
    })?;
    Ok(selected)
}

fn rename_field(
    bytes: &mut Vec<u8>,
    value_offset: usize,
    name: &str,
    max_bytes: usize,
) -> Result<(), ApiError> {
    // The value was borrowed from this object's input. The selected SDK name
    // is ASCII and cannot contain an escaped quote, even if spelled with
    // Unicode escapes. Leave all unrelated bytes and raw values untouched.
    let key = bytes[..value_offset]
        .trim_ascii_end()
        .strip_suffix(b":")
        .expect("object field has a colon")
        .trim_ascii_end()
        .strip_suffix(b"\"")
        .expect("object field name is quoted");
    let end = key.len();
    let start = key.iter().rposition(|&b| b == b'"').expect("opening quote") + 1;
    let len = bytes.len() - (end - start) + name.len();
    if len > max_bytes {
        return Err(ApiError::Invalid(
            "normalized request exceeds size limit".into(),
        ));
    }
    crate::codec::reserve_buffer(bytes, len, max_bytes)
        .map_err(|_| ApiError::Invalid("could not reserve normalized request buffer".into()))?;
    bytes.splice(start..end, name.bytes());
    Ok(())
}

fn wire_text(raw: &str) -> Result<Option<Cow<'_, str>>, ApiError> {
    if raw.starts_with('"') {
        let WireText(text) = serde_json::from_str(raw)
            .map_err(|_| ApiError::Invalid("invalid multipart parameter string".into()))?;
        Ok(Some(text))
    } else {
        Ok(None)
    }
}

fn sdk_file(raw: &str, file: &Upload) -> bool {
    // Frankenstein supplies a file part separately from its serialized
    // {"path":"..."} placeholder. Match both the name and the path before
    // treating an object as that placeholder rather than a real argument.
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SdkFile<'a> {
        #[serde(borrow)]
        path: WireText<'a>,
    }
    let UploadSource::File(path) = &file.source else {
        return false;
    };
    file.sdk_file
        && raw.starts_with('{')
        && serde_json::from_str::<SdkFile<'_>>(raw)
            .is_ok_and(|value| path.to_str() == Some(value.path.0.as_ref()))
}

fn visit_fields<'a>(
    bytes: &'a [u8],
    field: impl FnMut(Cow<'a, str>, &'a RawValue) -> bool,
) -> Result<(), ApiError> {
    struct Fields<F>(F);
    impl<'de, F: FnMut(Cow<'de, str>, &'de RawValue) -> bool> Visitor<'de> for Fields<F> {
        type Value = ();

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a method parameter object")
        }

        fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
            while let Some((WireText(name), value)) = map.next_entry()? {
                if !(self.0)(name, value) {
                    return Err(de::Error::custom("duplicate parameter field"));
                }
            }
            Ok(())
        }
    }

    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    decoder
        .deserialize_map(Fields(field))
        .and_then(|()| decoder.end())
        .map_err(|_| {
            ApiError::Invalid("expected a parameter object with unique field names".into())
        })
}

pub(super) fn multipart_form(bytes: Vec<u8>, files: &[Upload]) -> Result<Multipart, ApiError> {
    let bytes = Bytes::from(bytes);
    let mut fields = BTreeMap::new();
    visit_fields(&bytes, |name, value| fields.insert(name, value).is_none())?;
    for file in files {
        if fields
            .get(file.field.as_str())
            .is_some_and(|value| sdk_file(value.get(), file))
        {
            fields.remove(file.field.as_str());
        }
    }
    let mut form = Multipart {
        boundary: uuid::Uuid::new_v4().simple().to_string(),
        parts: Vec::with_capacity(fields.len() + files.len()),
        length: 0,
    };
    for (name, value) in fields {
        if name.chars().any(char::is_control) {
            return Err(ApiError::Invalid("invalid multipart parameter name".into()));
        }
        let raw = value.get();
        let payload = if let Some(text) = wire_text(raw)? {
            // Even when a file has the same name, the text argument can
            // belong to a new parameter or select a different attachment.
            match text {
                Cow::Borrowed(text) => bytes.slice_ref(text.as_bytes()),
                Cow::Owned(text) => Bytes::from(text),
            }
        } else {
            // Transfer JSON-valued fields verbatim, without rounding numbers
            // through Value or allocating a second copy of the field body.
            bytes.slice_ref(raw.as_bytes())
        };
        let length = payload.len() as u64;
        form.push(&name, None, None, length, Payload::Bytes(payload))?;
    }
    Ok(form)
}

pub(super) struct Multipart {
    boundary: String,
    parts: Vec<(Bytes, Payload)>,
    length: u64,
}

impl Multipart {
    pub(super) fn add_upload(&mut self, part: Part) -> Result<(), ApiError> {
        self.push(
            &part.name,
            Some(&part.filename),
            part.mime.as_ref().map(AsRef::as_ref),
            part.length,
            part.payload,
        )
    }

    fn push(
        &mut self,
        name: &str,
        filename: Option<&str>,
        mime: Option<&str>,
        length: u64,
        payload: Payload,
    ) -> Result<(), ApiError> {
        const DISPOSITION: &[u8] = b"\r\nContent-Disposition: form-data; name=";
        const FILENAME: &[u8] = b"; filename=";
        const CONTENT_TYPE: &[u8] = b"\r\nContent-Type: ";
        const HEADER_END: &[u8] = b"\r\n\r\n";

        let prefix = self.boundary_prefix();
        let header_len = prefix.len()
            + self.boundary.len()
            + DISPOSITION.len()
            + quoted_len(name)
            + filename.map_or(0, |value| FILENAME.len() + quoted_len(value))
            + mime.map_or(0, |value| CONTENT_TYPE.len() + value.len())
            + HEADER_END.len();
        self.length = add_length(add_length(self.length, header_len as u64)?, length)?;
        let mut header = Vec::with_capacity(header_len);
        header.extend_from_slice(prefix);
        header.extend_from_slice(self.boundary.as_bytes());
        header.extend_from_slice(DISPOSITION);
        append_quoted(&mut header, name);
        if let Some(filename) = filename {
            header.extend_from_slice(FILENAME);
            append_quoted(&mut header, filename);
        }
        if let Some(mime) = mime {
            header.extend_from_slice(CONTENT_TYPE);
            header.extend_from_slice(mime.as_bytes());
        }
        header.extend_from_slice(HEADER_END);
        self.parts.push((header.into(), payload));
        Ok(())
    }

    fn boundary_prefix(&self) -> &'static [u8] {
        if self.parts.is_empty() {
            b"--"
        } else {
            b"\r\n--"
        }
    }

    pub(super) fn finish(self) -> Result<(String, u64, Body), ApiError> {
        let end = format!(
            "{}--{}--\r\n",
            if self.parts.is_empty() { "" } else { "\r\n" },
            self.boundary
        );
        let length = add_length(self.length, end.len() as u64)?;
        let content_type = format!("multipart/form-data; boundary={}", self.boundary);
        // Only one part stream is active at a time. Folding parts into nested
        // stream chains makes both polling and dropping use O(part count) stack.
        let parts = stream::iter(self.parts)
            .flat_map(|(header, payload)| stream::iter([Ok(header)]).chain(payload));
        let body = Body::wrap_stream(parts.chain(stream::iter([Ok(Bytes::from(end))])));
        Ok((content_type, length, body))
    }
}

fn add_length(length: u64, bytes: u64) -> Result<u64, ApiError> {
    length
        .checked_add(bytes)
        .ok_or_else(|| ApiError::Invalid("multipart body length exceeds HTTP size limit".into()))
}

fn quoted_len(value: &str) -> usize {
    2 + value.len() + value.bytes().filter(|b| matches!(b, b'\\' | b'"')).count()
}

fn append_quoted(header: &mut Vec<u8>, value: &str) {
    // Use a quoted parameter, not filename*= (RFC 7578 §4.2). Keep
    // UTF-8 intact and escape the two MIME quoted-pair delimiters.
    header.push(b'"');
    for byte in value.bytes() {
        if matches!(byte, b'\\' | b'"') {
            header.push(b'\\');
        }
        header.push(byte);
    }
    header.push(b'"');
}

#[derive(Debug, Clone, Serialize)]
pub struct SendMessageDraft {
    pub chat_id: i64,
    pub draft_id: NonZeroI64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_thread_id: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parse_mode: Option<ParseMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entities: Option<Vec<MessageEntity>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub can_stop: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keep_on_stop: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DeclineSuggestedPost {
    pub chat_id: i64,
    pub message_id: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct GetStarTransactions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SetMessageReaction {
    pub chat_id: ChatId,
    pub message_id: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reaction: Option<Vec<ReactionType>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_big: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SetMyDefaultAdministratorRights {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rights: Option<ChatAdministratorRights>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub for_channels: Option<bool>,
}

impl Client {
    pub async fn send_message_draft(
        &self,
        params: &SendMessageDraft,
    ) -> Result<MethodResponse<bool>, ApiError> {
        self.request("sendMessageDraft", Some(params)).await
    }
    pub async fn decline_suggested_post(
        &self,
        params: &DeclineSuggestedPost,
    ) -> Result<MethodResponse<bool>, ApiError> {
        if params
            .comment
            .as_ref()
            .is_some_and(|c| c.chars().count() > 128)
        {
            return Err(ApiError::Invalid(
                "suggested-post comment exceeds 128 characters".into(),
            ));
        }
        self.request("declineSuggestedPost", Some(params)).await
    }
    pub async fn get_star_transactions(
        &self,
        params: &GetStarTransactions,
    ) -> Result<MethodResponse<StarTransactions>, ApiError> {
        self.request("getStarTransactions", Some(params)).await
    }
    pub async fn set_message_reaction(
        &self,
        params: &SetMessageReaction,
    ) -> Result<MethodResponse<bool>, ApiError> {
        self.request("setMessageReaction", Some(params)).await
    }
    pub async fn set_my_default_administrator_rights(
        &self,
        params: &SetMyDefaultAdministratorRights,
    ) -> Result<MethodResponse<bool>, ApiError> {
        self.request("setMyDefaultAdministratorRights", Some(params))
            .await
    }
}
