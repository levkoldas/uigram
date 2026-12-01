use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, VecDeque},
    convert::Infallible,
    marker::PhantomData,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll as TaskPoll},
    time::Duration,
};

use http_body_util::{Either, Full};
use hyper::{
    StatusCode,
    body::{Body, Bytes, Frame, SizeHint},
};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{Error as _, MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer},
    ser::SerializeMap,
};
use serde_json::{Map, Value};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, timeout_at},
};

use crate::{Error, MAX_BODY, Reply, Result, json_reply, success};

const MAX_QUEUE: usize = 256;
const MAX_PENDING_CALLBACKS: usize = 256;
// IDs are opaque. Keep a bounded lifetime registry so even a reinjected ID
// cannot be answered twice; report exhaustion instead of forgetting evidence.
const MAX_CALLBACK_IDS: usize = 4096;
const MAX_MESSAGES: usize = 1024;
const MAX_TEXT_CHARS: usize = 4096;
const MAX_LONG_POLL_SECONDS: u64 = 30;
const POLL_REPLACED: Error = Error(
    StatusCode::CONFLICT,
    "Conflict: terminated by other getUpdates request; make sure that only one bot instance is running",
);
// Keep every page within the showcase client's default response limit.
const MAX_POLL_BYTES: usize = 8 * 1024 * 1024;
const POLL_PREFIX: &[u8] = br#"{"ok":true,"result":["#;
const POLL_SUFFIX: &[u8] = b"]}";
// Even the largest admitted update must make progress in an otherwise empty page.
const _: () = assert!(MAX_BODY + POLL_PREFIX.len() + POLL_SUFFIX.len() <= MAX_POLL_BYTES);
const EDIT_NOT_FOUND: &str = "Bad Request: message to edit not found";
const EDIT_NOT_MODIFIED: &str = concat!(
    "Bad Request: message is not modified: specified new message content and reply markup ",
    "are exactly the same as a current content and reply markup of the message"
);
const DATE: u64 = 1_700_000_000;
const BOT: Bot = Bot {
    id: 424242,
    is_bot: true,
    first_name: "Uigram Simulator",
    username: "uigram_sim_bot",
};

#[derive(Clone, Copy, Serialize)]
struct Bot {
    id: i64,
    is_bot: bool,
    first_name: &'static str,
    username: &'static str,
}

#[derive(Clone, Copy)]
pub(super) enum BotMethod {
    GetMe,
    GetUpdates,
    SendMessage,
    EditMessageText,
    EditMessageReplyMarkup,
    DeleteMessage,
    AnswerCallbackQuery,
}

impl BotMethod {
    const ALL: [Self; 7] = [
        Self::AnswerCallbackQuery,
        Self::DeleteMessage,
        Self::EditMessageReplyMarkup,
        Self::EditMessageText,
        Self::GetMe,
        Self::GetUpdates,
        Self::SendMessage,
    ];

    pub(super) fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|method| method.name().eq_ignore_ascii_case(name))
    }

    fn name(self) -> &'static str {
        match self {
            Self::GetMe => "getMe",
            Self::GetUpdates => "getUpdates",
            Self::SendMessage => "sendMessage",
            Self::EditMessageText => "editMessageText",
            Self::EditMessageReplyMarkup => "editMessageReplyMarkup",
            Self::DeleteMessage => "deleteMessage",
            Self::AnswerCallbackQuery => "answerCallbackQuery",
        }
    }
}

#[derive(Clone, Copy, Default)]
struct CallCounts([u64; BotMethod::ALL.len()]);

impl Serialize for CallCounts {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        for method in BotMethod::ALL {
            let count = self.0[method as usize];
            if count != 0 {
                map.serialize_entry(method.name(), &count)?;
            }
        }
        map.end()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetMe {}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Poll {
    offset: Option<i64>,
    limit: Option<usize>,
    timeout: Option<u64>,
    allowed_updates: Option<Arc<[String]>>,
}

struct AllowedUpdates {
    original: Arc<[String]>,
    sorted: Vec<usize>,
}

impl AllowedUpdates {
    fn new(original: Arc<[String]>) -> Self {
        // Keep the diagnostic array unchanged, including order and duplicates,
        // without copying update names into the lookup index.
        let sorted = if original.len() > 1 {
            let mut sorted: Vec<_> = (0..original.len()).collect();
            sorted.sort_unstable_by(|&a, &b| original[a].cmp(&original[b]));
            sorted
        } else {
            Vec::new()
        };
        Self { original, sorted }
    }

    fn contains(&self, kind: &str) -> bool {
        match self.original.as_ref() {
            [] => default_allows(kind),
            [only] => only == kind,
            _ => self
                .sorted
                .binary_search_by(|&i| self.original[i].as_str().cmp(kind))
                .is_ok(),
        }
    }
}

fn default_allows(kind: &str) -> bool {
    !matches!(
        kind,
        "chat_member" | "message_reaction" | "message_reaction_count"
    )
}

struct QueuedUpdate {
    id: i64,
    json: Bytes,
    unoffered_callback: Option<Arc<str>>,
}

#[derive(Deserialize)]
struct JsonString<'a>(#[serde(borrow)] Cow<'a, str>);

struct Update<'a> {
    id: i64,
    kind: Cow<'a, str>,
    query: Option<Cow<'a, str>>,
}

impl<'de> Deserialize<'de> for Update<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;

        impl<'de> Visitor<'de> for Fields {
            type Value = Update<'de>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an update_id and exactly one update type object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut id = None;
                let mut kind = None;
                let mut query = None;
                while let Some(JsonString(key)) = map.next_key()? {
                    if key == "update_id" {
                        if id.is_some() {
                            return Err(A::Error::duplicate_field("update_id"));
                        }
                        id = Some(map.next_value()?);
                    } else {
                        if kind.is_some() || key.is_empty() {
                            return Err(A::Error::custom(
                                "exactly one update type object is required",
                            ));
                        }
                        query = if key == "callback_query" {
                            map.next_value::<EventObject<true>>()?.0
                        } else {
                            map.next_value::<EventObject<false>>()?;
                            None
                        };
                        kind = Some(key);
                    }
                }
                Ok(Update {
                    id: id.ok_or_else(|| A::Error::missing_field("update_id"))?,
                    kind: kind.ok_or_else(|| A::Error::custom("update type is missing"))?,
                    query,
                })
            }
        }

        deserializer.deserialize_map(Fields)
    }
}

struct EventObject<'a, const CALLBACK: bool>(Option<Cow<'a, str>>);

impl<'de, const CALLBACK: bool> Deserialize<'de> for EventObject<'de, CALLBACK> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields<const CALLBACK: bool>;

        impl<'de, const CALLBACK: bool> Visitor<'de> for Fields<CALLBACK> {
            type Value = EventObject<'de, CALLBACK>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an update type object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut query = None;
                while let Some(JsonString(key)) = map.next_key()? {
                    if CALLBACK && key == "id" {
                        if query.is_some() {
                            return Err(A::Error::duplicate_field("id"));
                        }
                        query = Some(map.next_value::<JsonString<'de>>()?.0);
                    } else {
                        map.next_value::<Discard>()?;
                    }
                }
                Ok(EventObject(query))
            }
        }

        deserializer.deserialize_map(Fields::<CALLBACK>)
    }
}

// Unlike IgnoredAny, deserialize_any validates strings and numbers and keeps
// serde_json's normal nesting limit, without retaining a value tree.
struct Discard;

impl<'de> Deserialize<'de> for Discard {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for Discard {
    type Value = Self;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self, A::Error> {
        while seq.next_element::<Self>()?.is_some() {}
        Ok(self)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        while map.next_entry::<Self, Self>()?.is_some() {}
        Ok(self)
    }
}

// A named struct's derived deserializer also accepts positional arrays.
// Bot API objects require named fields even inside another request object.
#[derive(Serialize, PartialEq)]
#[serde(transparent)]
struct JsonObject<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for JsonObject<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Object<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
            type Value = JsonObject<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(JsonObject)
            }
        }

        deserializer.deserialize_map(Object(PhantomData))
    }
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct InlineKeyboard {
    inline_keyboard: Vec<Vec<JsonObject<InlineButton>>>,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct InlineButton {
    text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    callback_data: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    style: Option<ButtonStyle>,
    #[serde(skip_serializing_if = "Option::is_none")]
    icon_custom_emoji_id: Option<String>,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum ButtonStyle {
    Primary,
    Success,
    Danger,
}

fn markup(input: Option<JsonObject<InlineKeyboard>>) -> Result<Option<InlineKeyboard>> {
    let Some(JsonObject(input)) = input else {
        return Ok(None);
    };
    if input.inline_keyboard.is_empty() {
        return Ok(None);
    }
    for row in &input.inline_keyboard {
        if row.is_empty() {
            return Err(Error::bad("inline keyboard rows cannot be empty"));
        }
        for JsonObject(button) in row {
            if button.text.is_empty() || button.text.contains('\0') {
                return Err(Error::bad("invalid inline button text"));
            }
            match (&button.callback_data, &button.url) {
                (Some(data), None) if (1..=64).contains(&data.len()) => {}
                (None, Some(url))
                    if ["http://", "https://", "tg://"].iter().any(|&scheme| {
                        url.strip_prefix(scheme)
                            .is_some_and(|rest| !rest.is_empty())
                    }) && !url.chars().any(char::is_whitespace)
                        && !url.contains('\0') => {}
                _ => {
                    return Err(Error::bad(
                        "inline buttons require valid callback data or a URL",
                    ));
                }
            }
            if button
                .icon_custom_emoji_id
                .as_ref()
                .is_some_and(|id| id.is_empty() || !id.bytes().all(|byte| byte.is_ascii_digit()))
            {
                return Err(Error::bad("invalid inline button decoration"));
            }
        }
    }
    Ok(Some(input))
}

#[derive(Deserialize, Serialize, PartialEq)]
struct Entity {
    #[serde(rename = "type")]
    kind: String,
    offset: usize,
    length: usize,
    #[serde(flatten)]
    extra: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct LinkPreview {
    #[serde(skip_serializing_if = "Option::is_none")]
    is_disabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prefer_small_media: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prefer_large_media: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    show_above_text: Option<bool>,
}

impl LinkPreview {
    fn settings(preview: Option<&Self>) -> (Option<&str>, [bool; 4]) {
        match preview {
            Some(preview) => (
                preview.url.as_deref(),
                [
                    preview.is_disabled.unwrap_or_default(),
                    preview.prefer_small_media.unwrap_or_default(),
                    preview.prefer_large_media.unwrap_or_default(),
                    preview.show_above_text.unwrap_or_default(),
                ],
            ),
            None => (None, [false; 4]),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TextRequest {
    chat_id: i64,
    message_id: Option<i32>,
    text: String,
    entities: Option<Vec<Entity>>,
    link_preview_options: Option<JsonObject<LinkPreview>>,
    reply_markup: Option<JsonObject<InlineKeyboard>>,
    protect_content: Option<bool>,
    disable_notification: Option<bool>,
}

impl TextRequest {
    fn prepare(self) -> Result<(MessageContent, Option<InlineKeyboard>)> {
        self.validate_text()?;
        let reply_markup = markup(self.reply_markup)?;
        Ok((
            MessageContent {
                text: self.text,
                entities: self.entities,
                link_preview_options: self.link_preview_options.map(|JsonObject(preview)| preview),
            },
            reply_markup,
        ))
    }

    fn validate_text(&self) -> Result<()> {
        if self.text.is_empty()
            || self.text.len() > 4 * MAX_TEXT_CHARS
            || (self.text.len() > MAX_TEXT_CHARS && self.text.chars().nth(MAX_TEXT_CHARS).is_some())
            || self.text.contains('\0')
        {
            return Err(Error::bad(
                "message text must contain 1–4096 characters and no NUL",
            ));
        }
        let entities = self.entities.as_deref().unwrap_or_default();
        if entities.is_empty() {
            return Ok(());
        }

        // Within the text's UTF-16 length, only the middle of a surrogate pair
        // is not a scalar boundary. Record those offsets without sorting entities.
        const WORD_BITS: usize = u64::BITS as usize;
        const WORDS: usize = (2 * MAX_TEXT_CHARS + 1).div_ceil(WORD_BITS);
        let mut splits = None;
        let units = if self.text.is_ascii() {
            // Every byte is already a UTF-16 boundary.
            self.text.len()
        } else {
            let mut units = 0;
            for ch in self.text.chars() {
                let width = ch.len_utf16();
                if width == 2 {
                    let split = units + 1;
                    let bits = match &mut splits {
                        Some(bits) => bits,
                        empty @ None => empty.insert([0u64; WORDS]),
                    };
                    bits[split / WORD_BITS] |= 1 << (split % WORD_BITS);
                }
                units += width;
            }
            units
        };
        let is_boundary = |offset: usize| {
            offset <= units
                && splits
                    .as_ref()
                    .is_none_or(|bits| bits[offset / WORD_BITS] & (1 << (offset % WORD_BITS)) == 0)
        };
        if entities.iter().any(|entity| {
            entity.kind.is_empty()
                || entity.length == 0
                || !is_boundary(entity.offset)
                || entity
                    .offset
                    .checked_add(entity.length)
                    .is_none_or(|end| !is_boundary(end))
        }) {
            return Err(Error::bad("invalid message entity"));
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkupRequest {
    chat_id: i64,
    message_id: i32,
    reply_markup: Option<JsonObject<InlineKeyboard>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteRequest {
    chat_id: i64,
    message_id: i32,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CallbackAnswer {
    callback_query_id: String,
    text: Option<String>,
}

impl CallbackAnswer {
    fn validate(&self) -> Result<()> {
        if !valid_query_id(&self.callback_query_id)
            || self
                .text
                .as_ref()
                .is_some_and(|text| text.chars().nth(200).is_some() || text.contains('\0'))
        {
            return Err(Error::bad("invalid callback query ID or answer text"));
        }
        Ok(())
    }
}

#[derive(Clone, Serialize)]
struct Chat {
    id: i64,
    #[serde(rename = "type")]
    kind: &'static str,
}

impl Chat {
    fn from_id(id: i64) -> Option<Self> {
        // https://core.telegram.org/api/bots/ids
        let kind = match id {
            1..=0xff_ffff_ffff => "private",
            -999_999_999_999..=-1 => "group",
            // A regular channel-range ID denotes a supergroup in this fixture.
            // We do not model broadcast channels, monoforums, or secret chats.
            -1_997_852_516_352..=-1_000_000_000_001 => "supergroup",
            _ => return None,
        };
        Some(Self { id, kind })
    }
}

#[derive(Clone, Serialize)]
struct Message {
    message_id: i32,
    date: u64,
    from: Bot,
    chat: Chat,
    #[serde(flatten)]
    content: Arc<MessageContent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    edit_date: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reply_markup: Option<Arc<InlineKeyboard>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    has_protected_content: Option<bool>,
}

#[derive(Serialize)]
struct MessageContent {
    text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    entities: Option<Vec<Entity>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    link_preview_options: Option<LinkPreview>,
}

impl MessageContent {
    fn same_as(&self, other: &Self) -> bool {
        // An omitted entity list or unset preview flags are wire defaults,
        // not a text edit. Keep the successful response's original shape.
        self.text == other.text
            && self.entities.as_deref().unwrap_or_default()
                == other.entities.as_deref().unwrap_or_default()
            && LinkPreview::settings(self.link_preview_options.as_ref())
                == LinkPreview::settings(other.link_preview_options.as_ref())
    }
}

enum CallbackStatus {
    Pending,
    Closed,
}

#[derive(Default)]
struct State {
    last_poll: Option<Poll>,
    allowed_updates: Option<AllowedUpdates>,
    last_update_id: i64,
    confirmed_update_id: Option<i64>,
    queue: VecDeque<QueuedUpdate>,
    callbacks: HashMap<Arc<str>, CallbackStatus>,
    pending_callbacks: usize,
    last_callback_answer: Option<CallbackAnswer>,
    calls: CallCounts,
    last_message_id: i32,
    messages: BTreeMap<i32, Message>,
}

impl State {
    fn allowed(&self, kind: &str) -> bool {
        match &self.allowed_updates {
            Some(allowed) => allowed.contains(kind),
            None => default_allows(kind),
        }
    }

    fn forget_before_last(&mut self, keep: usize) {
        let discard = self.queue.len().saturating_sub(keep);
        if let Some(first_retained) = self.queue.get(discard) {
            self.discard_before(first_retained.id, false);
        }
    }

    fn discard_before(&mut self, offset: i64, confirm: bool) {
        while let Some(update) = self.queue.pop_front_if(|update| update.id < offset) {
            // Keep an offered callback answerable even after its update is gone.
            // Unoffered IDs stay registered so they cannot be injected again.
            if let Some(query) = update.unoffered_callback
                && let status @ CallbackStatus::Pending = self
                    .callbacks
                    .get_mut(query.as_ref())
                    .expect("queued callback ID is registered")
            {
                *status = CallbackStatus::Closed;
                self.pending_callbacks -= 1;
            }
            if confirm {
                self.confirmed_update_id = Some(update.id);
            }
        }
    }

    fn record(&mut self, method: BotMethod) {
        self.calls.0[method as usize] += 1;
    }

    fn message(
        &mut self,
        chat_id: i64,
        message_id: i32,
        not_found: &'static str,
    ) -> Result<&mut Message> {
        if Chat::from_id(chat_id).is_none() || message_id <= 0 {
            return Err(Error::bad("invalid chat or message ID"));
        }
        self.messages
            .get_mut(&message_id)
            .filter(|message| message.chat.id == chat_id)
            .ok_or(Error::bad(not_found))
    }

    fn send(
        &mut self,
        chat: Chat,
        protected: Option<bool>,
        content: MessageContent,
        reply_markup: Option<InlineKeyboard>,
    ) -> Result<Message> {
        if self.messages.len() == MAX_MESSAGES {
            return Err(Error::capacity("stored message capacity reached"));
        }
        let id = self
            .last_message_id
            .checked_add(1)
            .ok_or(Error::capacity("message ID space exhausted"))?;
        let message = Message {
            message_id: id,
            date: DATE,
            from: BOT,
            chat,
            content: Arc::new(content),
            edit_date: None,
            reply_markup: reply_markup.map(Arc::new),
            has_protected_content: protected.filter(|&protect| protect),
        };
        self.messages.insert(id, message.clone());
        self.last_message_id = id;
        Ok(message)
    }

    fn edit_text(
        &mut self,
        chat_id: i64,
        message_id: i32,
        content: MessageContent,
        reply_markup: Option<InlineKeyboard>,
    ) -> Result<Message> {
        let message = self.message(chat_id, message_id, EDIT_NOT_FOUND)?;
        if message.content.same_as(&content) {
            if message.reply_markup.as_deref() == reply_markup.as_ref() {
                return Err(Error::bad(EDIT_NOT_MODIFIED));
            }
        } else {
            message.content = Arc::new(content);
        }
        message.reply_markup = reply_markup.map(Arc::new);
        message.edit_date = Some(DATE + 1);
        Ok(message.clone())
    }

    fn edit_markup(
        &mut self,
        chat_id: i64,
        message_id: i32,
        reply_markup: Option<InlineKeyboard>,
    ) -> Result<Message> {
        let message = self.message(chat_id, message_id, EDIT_NOT_FOUND)?;
        if message.reply_markup.as_deref() == reply_markup.as_ref() {
            return Err(Error::bad(EDIT_NOT_MODIFIED));
        }
        message.reply_markup = reply_markup.map(Arc::new);
        message.edit_date = Some(DATE + 1);
        Ok(message.clone())
    }

    fn delete(&mut self, input: DeleteRequest) -> Result<bool> {
        self.message(
            input.chat_id,
            input.message_id,
            "Bad Request: message to delete not found",
        )?;
        self.messages.remove(&input.message_id);
        Ok(true)
    }

    fn answer(&mut self, input: CallbackAnswer) -> Result<bool> {
        let Some(status @ CallbackStatus::Pending) =
            self.callbacks.get_mut(input.callback_query_id.as_str())
        else {
            return Err(Error::bad("unknown or already answered callback query"));
        };
        *status = CallbackStatus::Closed;
        self.pending_callbacks -= 1;
        self.last_callback_answer = Some(input);
        Ok(true)
    }
}

fn decode<'de, T: Deserialize<'de>>(bytes: &'de [u8]) -> Result<T> {
    if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return Err(Error::bad("JSON parameters must be an object"));
    }
    serde_json::from_slice(bytes).map_err(|_| Error::bad("invalid JSON parameters"))
}

fn valid_query_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 256 && !id.contains('\0')
}

#[derive(Default)]
pub(super) struct Api {
    state: Mutex<State>,
    updates: Notify,
    poll_replaced: watch::Sender<()>,
}

impl Api {
    pub(super) fn inspect(&self) -> Reply {
        #[derive(Serialize)]
        struct Header {
            last_poll: Option<Poll>,
            active_allowed_updates: Option<Arc<[String]>>,
            last_update_id: i64,
            confirmed_update_id: Option<i64>,
            queued_updates: usize,
            pending_callbacks: usize,
            calls: CallCounts,
        }

        // Capture one coherent instant; do not hold the state lock while
        // serializing messages or waiting for a slow reader.
        let (header, messages, answer) = {
            let state = self.state.lock().expect("simulator state lock poisoned");
            let header = Header {
                last_poll: state.last_poll.clone(),
                active_allowed_updates: state
                    .allowed_updates
                    .as_ref()
                    .map(|filter| Arc::clone(&filter.original)),
                last_update_id: state.last_update_id,
                confirmed_update_id: state.confirmed_update_id,
                queued_updates: state.queue.len(),
                pending_callbacks: state.pending_callbacks,
                calls: state.calls,
            };
            let messages: Vec<_> = state.messages.values().cloned().collect();
            (header, messages, state.last_callback_answer.clone())
        };
        let mut prefix = serde_json::to_vec(&header).expect("simulator state is JSON-serializable");
        prefix.truncate(prefix.len() - 1); // Leave the object open for the message stream.
        prefix.extend_from_slice(br#","messages":["#);
        let mut suffix = br#"],"last_callback_answer":"#.to_vec();
        serde_json::to_writer(&mut suffix, &answer).expect("callback answer is JSON-serializable");
        suffix.push(b'}');
        json_reply(
            StatusCode::OK,
            Either::Right(Page(PageBody::Snapshot {
                prefix: Some(Bytes::from(prefix)),
                messages: messages.into_iter().enumerate(),
                suffix: Some(Bytes::from(suffix)),
            })),
        )
    }

    pub(super) fn enqueue(&self, bytes: Bytes) -> Result<Reply> {
        let Update { id, kind, query } = decode(&bytes)?;
        if !(1..i64::MAX).contains(&id) {
            return Err(Error::bad(
                "update_id must be positive and leave room for the next offset",
            ));
        }
        let query = if kind == "callback_query" {
            Some(
                query
                    .filter(|id| valid_query_id(id))
                    .ok_or(Error::bad("callback update requires a valid query ID"))?,
            )
        } else {
            None
        };
        let mut state = self.state.lock().expect("simulator state lock poisoned");
        if id <= state.last_update_id {
            return Err(Error::bad("update_id must be strictly increasing"));
        }
        if !state.allowed(&kind) {
            state.last_update_id = id;
            return Ok(success(true));
        }
        if state.queue.len() == MAX_QUEUE {
            return Err(Error::capacity("update queue capacity reached"));
        }
        let unoffered_callback = if let Some(query) = query {
            if state.callbacks.contains_key(query.as_ref()) {
                return Err(Error(
                    StatusCode::CONFLICT,
                    "callback query ID already enqueued",
                ));
            }
            if state.pending_callbacks == MAX_PENDING_CALLBACKS {
                return Err(Error::capacity("outstanding callback capacity reached"));
            }
            if state.callbacks.len() == MAX_CALLBACK_IDS {
                return Err(Error::capacity("callback ID registry capacity reached"));
            }
            let query = Arc::<str>::from(query.as_ref());
            state
                .callbacks
                .insert(Arc::clone(&query), CallbackStatus::Pending);
            state.pending_callbacks += 1;
            Some(query)
        } else {
            None
        };
        state.queue.push_back(QueuedUpdate {
            id,
            json: bytes,
            unoffered_callback,
        });
        state.last_update_id = id;
        drop(state);
        self.updates.notify_waiters();
        Ok(success(true))
    }

    pub(super) async fn call(&self, method: BotMethod, bytes: &[u8]) -> Result<Reply> {
        match method {
            BotMethod::GetMe => {
                let GetMe {} = decode(bytes)?;
                self.execute(method, |_| Ok(BOT))
            }
            BotMethod::GetUpdates => self.poll(decode(bytes)?).await,
            BotMethod::SendMessage => {
                let input: TextRequest = decode(bytes)?;
                let protected = input.protect_content;
                let chat = Chat::from_id(input.chat_id)
                    .ok_or(Error::bad("sendMessage requires a valid chat_id"))?;
                if input.message_id.is_some() {
                    return Err(Error::bad("sendMessage does not accept message_id"));
                }
                let (content, reply_markup) = input.prepare()?;
                self.execute(method, |state| {
                    state.send(chat, protected, content, reply_markup)
                })
            }
            BotMethod::EditMessageText => {
                let input: TextRequest = decode(bytes)?;
                let chat_id = input.chat_id;
                let message_id = input
                    .message_id
                    .ok_or(Error::bad("message_id is required"))?;
                if input.protect_content.is_some() || input.disable_notification.is_some() {
                    return Err(Error::bad("send options are not accepted in an edit"));
                }
                let (content, reply_markup) = input.prepare()?;
                self.execute(method, |state| {
                    state.edit_text(chat_id, message_id, content, reply_markup)
                })
            }
            BotMethod::EditMessageReplyMarkup => {
                let input: MarkupRequest = decode(bytes)?;
                let reply_markup = markup(input.reply_markup)?;
                self.execute(method, |state| {
                    state.edit_markup(input.chat_id, input.message_id, reply_markup)
                })
            }
            BotMethod::DeleteMessage => {
                let input = decode(bytes)?;
                self.execute(method, |state| state.delete(input))
            }
            BotMethod::AnswerCallbackQuery => {
                let input: CallbackAnswer = decode(bytes)?;
                input.validate()?;
                self.execute(method, |state| state.answer(input))
            }
        }
    }

    fn execute<T: Serialize>(
        &self,
        method: BotMethod,
        execute: impl FnOnce(&mut State) -> Result<T>,
    ) -> Result<Reply> {
        let result = {
            let mut state = self.state.lock().expect("simulator state lock poisoned");
            let result = execute(&mut state)?;
            state.record(method);
            result
        };
        Ok(success(result))
    }

    async fn poll(&self, request: Poll) -> Result<Reply> {
        let offset = request.offset.unwrap_or(0);
        let limit = request.limit.unwrap_or(100);
        if !(1..=100).contains(&limit)
            || request
                .allowed_updates
                .as_ref()
                .is_some_and(|kinds| kinds.iter().any(String::is_empty))
        {
            return Err(Error::bad("invalid getUpdates limit or allowed_updates"));
        }
        let wait = request.timeout.unwrap_or(0).min(MAX_LONG_POLL_SECONDS);
        let mut allowed = request
            .allowed_updates
            .as_ref()
            .map(|kinds| AllowedUpdates::new(Arc::clone(kinds)));
        let mut request = Some(request);
        let mut replacement: Option<(watch::Receiver<()>, Instant)> = None;
        loop {
            // notify_waiters covers futures created before this queue check,
            // even if they have not yet been polled.
            let notified = self.updates.notified();
            // Release displaced snapshots after unlocking, including on a short
            // poll's early return. Dropping their last Arc can free many strings.
            let mut retired = (None, None);
            let waiting = {
                let mut state = self.state.lock().expect("simulator state lock poisoned");
                // A replacement can race with a queue notification or timeout.
                // Check while locked before applying the older request's offset.
                if let Some((waiting, _)) = &replacement
                    && waiting
                        .has_changed()
                        .expect("poll replacement channel open")
                {
                    return Err(POLL_REPLACED);
                }
                if let Some(request) = request.take() {
                    if let Some(allowed) = allowed.take() {
                        retired.0 = state.allowed_updates.replace(allowed);
                    }
                    retired.1 = state.last_poll.replace(request);
                    if offset < 0 {
                        let keep = usize::try_from(offset.unsigned_abs()).unwrap_or(usize::MAX);
                        state.forget_before_last(keep);
                    }
                }
                if offset > 0 {
                    state.discard_before(offset, true);
                }
                if !state.queue.is_empty()
                    || wait == 0
                    || replacement
                        .as_ref()
                        .is_some_and(|(_, deadline)| Instant::now() >= *deadline)
                {
                    state.record(BotMethod::GetUpdates);
                    return Ok(poll_page(&mut state.queue, limit));
                }
                replacement.get_or_insert_with(|| {
                    // Like Telegram, replace another waiter only if this poll
                    // itself needs to wait for updates.
                    // Start the timeout at registration, not before locking.
                    self.poll_replaced.send_replace(());
                    (
                        self.poll_replaced.subscribe(),
                        Instant::now() + Duration::from_secs(wait),
                    )
                })
            };
            drop(retired);
            let (waiting, deadline) = waiting;
            tokio::select! {
                replaced = waiting.changed() => {
                    replaced.expect("poll replacement channel open");
                    return Err(POLL_REPLACED);
                }
                // Whether notified or expired, recheck the queue under the lock.
                _ = timeout_at(*deadline, notified) => {}
            }
        }
    }
}

fn poll_page(queue: &mut VecDeque<QueuedUpdate>, limit: usize) -> Reply {
    if queue.is_empty() {
        return json_reply(
            StatusCode::OK,
            Either::Left(Full::new(Bytes::from_static(br#"{"ok":true,"result":[]}"#))),
        );
    }

    let limit = queue.len().min(limit);
    let mut size = POLL_PREFIX.len() + POLL_SUFFIX.len();
    let mut chunks = Vec::with_capacity(2 * limit + 1);
    chunks.push(Bytes::from_static(POLL_PREFIX));
    for update in queue.iter_mut().take(limit) {
        let comma = chunks.len() > 1;
        let next = size + update.json.len() + usize::from(comma);
        if next > MAX_POLL_BYTES {
            break;
        }
        size = next;
        if comma {
            chunks.push(Bytes::from_static(b","));
        }
        // Hold the selected bytes, not the queue or its lock, across socket writes.
        chunks.push(update.json.clone());
        update.unoffered_callback = None;
    }
    chunks.push(Bytes::from_static(POLL_SUFFIX));
    json_reply(
        StatusCode::OK,
        Either::Right(Page(PageBody::Updates {
            chunks: chunks.into_iter(),
            remaining: size as u64,
        })),
    )
}

pub(super) struct Page(PageBody);

enum PageBody {
    Updates {
        chunks: std::vec::IntoIter<Bytes>,
        remaining: u64,
    },
    Snapshot {
        prefix: Option<Bytes>,
        messages: std::iter::Enumerate<std::vec::IntoIter<Message>>,
        suffix: Option<Bytes>,
    },
}

impl Body for Page {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> TaskPoll<Option<Result<Frame<Bytes>, Infallible>>> {
        let chunk = match &mut self.get_mut().0 {
            PageBody::Updates { chunks, remaining } => chunks.next().inspect(|chunk| {
                *remaining -= chunk.len() as u64;
            }),
            PageBody::Snapshot {
                prefix,
                messages,
                suffix,
            } => prefix
                .take()
                .or_else(|| {
                    messages.next().map(|(index, message)| {
                        let mut bytes = Vec::new();
                        if index != 0 {
                            bytes.push(b',');
                        }
                        serde_json::to_writer(&mut bytes, &message)
                            .expect("simulator message is JSON-serializable");
                        Bytes::from(bytes)
                    })
                })
                .or_else(|| suffix.take()),
        };
        TaskPoll::Ready(chunk.map(|bytes| Ok(Frame::data(bytes))))
    }

    fn is_end_stream(&self) -> bool {
        match &self.0 {
            PageBody::Updates { remaining, .. } => *remaining == 0,
            PageBody::Snapshot { suffix, .. } => suffix.is_none(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.0 {
            PageBody::Updates { remaining, .. } => SizeHint::with_exact(*remaining),
            PageBody::Snapshot { .. } => SizeHint::default(),
        }
    }
}
