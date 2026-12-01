//! Message and optional media identities returned after confirmed Telegram delivery.
use crate::model::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Protocol {
    Native,
    BotApi,
}

impl Protocol {
    pub(crate) const fn inline_prefix(self) -> &'static str {
        match self {
            Self::Native => "mtproto:",
            Self::BotApi => "botapi:",
        }
    }

    /// Borrow the payload of a valid adapter-qualified inline identity.
    pub(crate) fn inline_id_payload(self, id: &str) -> Option<&str> {
        let payload = id.strip_prefix(self.inline_prefix())?;
        let valid = match self {
            Self::Native => valid_native_inline_id(payload),
            Self::BotApi => valid_inline_id(payload),
        };
        valid.then_some(payload)
    }
}

pub(crate) const MAX_INLINE_ID_BYTES: usize = 4096;
/// Constructor tag and fields of inputBotInlineMessageID64, the larger variant.
pub(crate) const MAX_INLINE_TL_BYTES: usize = 4 + 4 + 8 + 4 + 8;
pub(crate) const MAX_NATIVE_INLINE_ID_ENCODED: usize =
    base64::encoded_len(MAX_INLINE_TL_BYTES, false).unwrap();

/// The two Telegram inline ID constructors contain only fixed-width fields.
pub(crate) fn valid_native_inline_id_bytes(bytes: &[u8]) -> bool {
    let Some((tag, rest)) = bytes.split_first_chunk::<4>() else {
        return false;
    };
    let Some((dc, rest)) = rest.split_first_chunk::<4>() else {
        return false;
    };
    let Some((identity, rest)) = rest.split_first_chunk::<8>() else {
        return false;
    };
    if i32::from_le_bytes(*dc) <= 0 || i64::from_le_bytes(*identity) == 0 {
        return false;
    }
    match u32::from_le_bytes(*tag) {
        0x890c_3d89 => rest.len() == 8, // packed legacy ID and access hash
        0xb6d9_15d7 => {
            rest.len() == 12
                && rest
                    .first_chunk::<4>()
                    .is_some_and(|id| i32::from_le_bytes(*id) > 0)
        }
        _ => false,
    }
}

fn valid_native_inline_id(encoded: &str) -> bool {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    if encoded.len() > MAX_NATIVE_INLINE_ID_ENCODED {
        return false;
    }
    let mut bytes = [0; MAX_INLINE_TL_BYTES];
    URL_SAFE_NO_PAD
        .decode_slice(encoded, &mut bytes)
        .is_ok_and(|len| valid_native_inline_id_bytes(&bytes[..len]))
}

#[cfg(feature = "telegram")]
pub(crate) fn qualify_native_inline_id(bytes: &[u8]) -> String {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    let prefix = Protocol::Native.inline_prefix();
    let encoded_len =
        base64::encoded_len(bytes.len(), false).expect("bounded native inline identifier");
    let mut encoded = String::with_capacity(prefix.len() + encoded_len);
    encoded.push_str(prefix);
    URL_SAFE_NO_PAD.encode_string(bytes, &mut encoded);
    encoded
}

pub(crate) fn valid_inline_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_INLINE_ID_BYTES && !id.contains('\0')
}

/// A named wire object, never Serde's positional struct representation.
#[derive(Deserialize)]
#[serde(transparent, bound(deserialize = "T: Deserialize<'de>"))]
pub(crate) struct HttpObject<T>(
    #[serde(deserialize_with = "crate::model::deserialize_tagged_map")] pub(crate) T,
);

/// Cap wire collections during decoding rather than after allocating all items.
pub(crate) struct BoundedVec<T, const LIMIT: usize>(pub(crate) Vec<T>);

impl<T, const LIMIT: usize> BoundedVec<T, LIMIT> {
    pub(crate) fn read<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Vec<T>, D::Error>
    where
        T: Deserialize<'de>,
    {
        serde::de::DeserializeSeed::deserialize(
            BoundedSequence::new(LIMIT, std::convert::identity::<T>),
            de,
        )
    }
}

impl<'de, T: Deserialize<'de>, const LIMIT: usize> Deserialize<'de> for BoundedVec<T, LIMIT> {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        Self::read(de).map(Self)
    }
}

/// Decode at most the selected number of rows, projecting them as they arrive.
pub(crate) struct BoundedSequence<T, F> {
    limit: usize,
    project: F,
    item: std::marker::PhantomData<fn(T)>,
}

impl<T, F> BoundedSequence<T, F> {
    pub(crate) fn new<U>(
        limit: usize,
        mut project: F,
    ) -> BoundedSequence<T, impl FnMut(T) -> Result<U, std::convert::Infallible>>
    where
        F: FnMut(T) -> U,
    {
        BoundedSequence::try_new(limit, move |item| Ok(project(item)))
    }

    pub(crate) fn try_new(limit: usize, project: F) -> Self {
        Self {
            limit,
            project,
            item: std::marker::PhantomData,
        }
    }
}

impl<'de, T: Deserialize<'de>, U, E: std::fmt::Display, F: FnMut(T) -> Result<U, E>>
    serde::de::DeserializeSeed<'de> for BoundedSequence<T, F>
{
    type Value = Vec<U>;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Vec<U>, D::Error> {
        de.deserialize_seq(self)
    }
}

impl<'de, T: Deserialize<'de>, U, E: std::fmt::Display, F: FnMut(T) -> Result<U, E>>
    serde::de::Visitor<'de> for BoundedSequence<T, F>
{
    type Value = Vec<U>;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "an array of at most {} items", self.limit)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(mut self, mut seq: A) -> Result<Vec<U>, A::Error> {
        let limit = self.limit;
        let hint = seq.size_hint().unwrap_or(0);
        if hint > limit {
            return Err(serde::de::Error::custom(format_args!(
                "invalid length {hint}, expected an array of at most {limit} items"
            )));
        }
        // Use array lengths without trusting them to reserve the entire
        // decoded footprint before seeing an item.
        let mut items = Vec::with_capacity(hint.min(4096 / size_of::<U>().max(1)));
        while items.len() < limit {
            let Some(item) = seq.next_element()? else {
                return Ok(items);
            };
            items.push((self.project)(item).map_err(serde::de::Error::custom)?);
        }
        let _ = seq.next_element_seed(crate::codec::RejectExtra(None))?;
        Ok(items)
    }
}

pub(crate) fn http_present<'de, D: serde::Deserializer<'de>>(de: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(de).map(|_| true)
}

/// Missing is None; present values must satisfy T, including when they are null.
pub(crate) fn http_some<'de, D, T>(de: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(de).map(Some)
}

/// Check the retained JSON, before duplicates or contradictory fields can be lost.
pub(crate) fn http_success<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Option<T> {
    // Check the optional description without allocating a retained string.
    fn description<'de, D: serde::Deserializer<'de>>(de: D) -> Result<(), D::Error> {
        struct Description;

        impl serde::de::Visitor<'_> for Description {
            type Value = ();

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a Bot API description string")
            }

            fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<(), E> {
                Ok(())
            }
        }

        de.deserialize_str(Description)
    }

    #[derive(Deserialize)]
    #[serde(bound(deserialize = "T: Deserialize<'de>"))]
    struct Ack<T> {
        ok: bool,
        #[serde(default, deserialize_with = "http_present")]
        error_code: bool,
        #[serde(default, deserialize_with = "http_present")]
        parameters: bool,
        #[serde(default, rename = "description", deserialize_with = "description")]
        _description: (),
        #[serde(deserialize_with = "T::deserialize")]
        result: T,
    }

    // A slice decoder can skip unknown JSON strings without checking their
    // encoding. Validate even unprojected fields before accepting evidence.
    let text = std::str::from_utf8(bytes).ok()?;
    let HttpObject(ack): HttpObject<Ack<T>> = serde_json::from_str(text).ok()?;
    (ack.ok && !ack.error_code && !ack.parameters).then_some(ack.result)
}

pub(crate) fn http_boolean_acknowledged(bytes: &[u8]) -> bool {
    http_success::<bool>(bytes) == Some(true)
}

pub(crate) const TL_VECTOR: u32 = 0x1cb5_c415;

/// Borrow one canonical TL bytes/string field and the following input.
pub(crate) fn split_tl_bytes(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (header_len, len) = match bytes {
        [len @ 0..=253, ..] => (1, usize::from(*len)),
        [254, lo, mid, hi, ..] => {
            let len = u32::from_le_bytes([*lo, *mid, *hi, 0]) as usize;
            if len < 254 {
                return None;
            }
            (4, len)
        }
        _ => return None,
    };
    let end = header_len + len;
    let (field, rest) = bytes.split_at_checked(end.next_multiple_of(4))?;
    field[end..]
        .iter()
        .all(|&byte| byte == 0)
        .then_some((&field[header_len..end], rest))
}

/// Fully checkable `Updates` acknowledgements when a matching TL decoder is unavailable.
pub(crate) fn native_portable_updates(bytes: &[u8]) -> bool {
    const EMPTY_VECTOR: [u8; 8] = (TL_VECTOR as u64).to_le_bytes();
    let Some((tag, rest)) = bytes.split_first_chunk::<4>() else {
        return false;
    };
    let fields = match u32::from_le_bytes(*tag) {
        0xe317_af7e => return rest.is_empty(), // updatesTooLong
        0x74ae_4240 => 8,                      // updates
        0x725b_04c3 => 12,                     // updatesCombined
        _ => return false,
    };
    rest.len() == 24 + fields && rest[..24].as_chunks::<8>().0 == [EMPTY_VECTOR; 3]
}

/// A receipt can contain reusable credentials, never mutable files or upload bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReusableMedia {
    Native(MediaReference),
    BotApi(BotApiFile),
}
impl ReusableMedia {
    pub fn protocol(&self) -> Protocol {
        match self {
            Self::Native(_) => Protocol::Native,
            Self::BotApi(_) => Protocol::BotApi,
        }
    }
    pub fn bot(&self) -> BotId {
        match self {
            Self::Native(v) => v.bot,
            Self::BotApi(v) => v.bot,
        }
    }
    pub fn kind(&self) -> MediaKind {
        match self {
            Self::Native(v) => v.kind,
            Self::BotApi(v) => v.kind,
        }
    }
    pub fn source(&self) -> MediaSource {
        match self {
            Self::Native(v) => MediaSource::Reference(v.clone()),
            Self::BotApi(v) => MediaSource::BotApi(v.clone()),
        }
    }
    /// Check the credential's shape and issuing bot, not its remote validity or
    /// suitability for a particular operation.
    pub fn is_reusable_by(&self, bot: BotId) -> bool {
        match self {
            Self::Native(reference) => reference.is_reusable_by(bot),
            Self::BotApi(file) => file.is_reusable_by(bot),
        }
    }
}

/// `attachment` names a rich attachment or a poll slot (`description`,
/// `explanation`, `option:N`) or a paid-media position (`paid:N`); `video` selects a Live Photo companion.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MediaSlot {
    pub attachment: Option<String>,
    pub video: bool,
    #[serde(default, skip_serializing_if = "MediaPart::is_main")]
    pub part: MediaPart,
}

/// Distinguishes auxiliary files without changing named attachment identities.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub enum MediaPart {
    #[default]
    Main,
    Thumbnail,
    Cover,
}
impl MediaPart {
    pub fn is_main(&self) -> bool {
        *self == Self::Main
    }
}

pub(crate) fn reusable_kind(
    protocol: Protocol,
    kind: MediaKind,
    video: bool,
    part: MediaPart,
) -> Option<MediaKind> {
    match (part, video, kind) {
        (MediaPart::Cover, false, MediaKind::Video) => Some(MediaKind::Photo),
        (MediaPart::Main, true, MediaKind::LivePhoto) => Some(MediaKind::Video),
        (MediaPart::Main, false, MediaKind::LivePhoto) if protocol == Protocol::BotApi => {
            Some(MediaKind::Photo)
        }
        (MediaPart::Main, false, kind) => Some(kind),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaReceipt {
    pub slot: MediaSlot,
    pub media: ReusableMedia,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendReceipt {
    pub widget: Option<crate::widget::Id>,
    /// Returned by Telegram; creation requests never invent this identifier.
    pub poll: Option<crate::poll::Id>,
    pub remote: RemoteMessage,
    pub media: Vec<MediaReceipt>,
}
