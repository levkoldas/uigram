use std::fmt::NumBuffer;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

use super::{
    BotId, MAX_VIEWPORT_BYTES, MessageId, Peer, Scope, Target, UserId, callback, guest, topic,
};

// Measure and write the same grammar. Counting a text field uses its length,
// never its contents, and an oversized key never reaches the encoder.
enum KeyWriter<'a> {
    Count(&'a mut usize),
    Encode(&'a mut String),
}

impl KeyWriter<'_> {
    fn text(&mut self, text: &str) -> Option<()> {
        match self {
            Self::Count(remaining) => {
                take_bytes(remaining, base64::encoded_len(text.len(), false)?)
            }
            Self::Encode(key) => {
                URL_SAFE_NO_PAD.encode_string(text.as_bytes(), key);
                Some(())
            }
        }
    }

    fn literal(&mut self, text: &str) -> Option<()> {
        match self {
            Self::Count(remaining) => take_bytes(remaining, text.len()),
            Self::Encode(key) => {
                key.push_str(text);
                Some(())
            }
        }
    }

    // Integer fields are always followed by a separator. The count path
    // measures the decimal width without rendering any digits.
    fn numbers<const N: usize>(&mut self, numbers: [Option<i64>; N]) -> Option<()> {
        match self {
            Self::Count(remaining) => {
                for number in numbers {
                    let width = number.map_or(1, |number| {
                        1 + number.unsigned_abs().checked_ilog10().unwrap_or(0) as usize
                            + usize::from(number < 0)
                    });
                    take_bytes(remaining, width + 1)?;
                }
            }
            Self::Encode(key) => {
                let mut digits = NumBuffer::new();
                for number in numbers {
                    key.push_str(match number {
                        Some(number) => number.format_into(&mut digits),
                        None => "_",
                    });
                    key.push('|');
                }
            }
        }
        Some(())
    }

    fn peer(&mut self, peer: Peer) -> Option<()> {
        self.literal(match peer {
            Peer::User(_) => "u",
            Peer::Group(_) => "g",
            Peer::Channel(_) => "c",
        })?;
        self.numbers([Some(peer.bare_id())])
    }
}

fn take_bytes(remaining: &mut usize, len: usize) -> Option<()> {
    *remaining = remaining.checked_sub(len)?;
    Some(())
}

impl Scope {
    /// Collision-free storage key; database adapters must treat it as opaque.
    pub fn storage_key(&self) -> String {
        let len = self
            .storage_key_len_within(isize::MAX as usize)
            .expect("scope key exceeds String capacity");
        self.storage_key_with_capacity(len)
    }

    pub(crate) fn storage_key_len_within(&self, limit: usize) -> Option<usize> {
        let limit = limit.min(isize::MAX as usize);
        let mut remaining = limit;
        self.write_storage_key(KeyWriter::Count(&mut remaining))?;
        Some(limit - remaining)
    }

    pub(crate) fn storage_key_with_capacity(&self, capacity: usize) -> String {
        let mut key = String::with_capacity(capacity);
        self.append_storage_key(&mut key);
        key
    }

    pub(crate) fn append_storage_key(&self, output: &mut String) {
        self.write_storage_key(KeyWriter::Encode(output))
            .expect("writing a String is infallible");
    }

    fn write_storage_key(&self, mut key: KeyWriter<'_>) -> Option<()> {
        // Delimiters never appear in text fields, and the base64 alphabet
        // keeps the key byte-identical across text and binary backends.
        key.numbers([Some(self.bot.0), self.owner.map(|id| id.0)])?;
        key.text(&self.viewport)?;
        match &self.target {
            Target::Chat {
                peer,
                thread,
                business_connection,
                direct_topic,
                native_topic,
            } => {
                key.literal("|c|")?;
                key.peer(*peer)?;
                key.numbers([
                    thread.map(|id| i64::from(id.0)),
                    *direct_topic,
                    native_topic.map(|id| id.0),
                ])?;
                match business_connection {
                    Some(value) => key.text(value),
                    None => key.literal("_"),
                }
            }
            Target::Inline { id } | Target::Callback { id } => {
                key.literal(if matches!(self.target, Target::Inline { .. }) {
                    "|i|"
                } else {
                    "|b|"
                })?;
                key.text(id)
            }
            Target::Guest { id, peer, thread } => {
                key.literal("|g|")?;
                key.peer(*peer)?;
                key.numbers([thread.map(|id| i64::from(id.0))])?;
                key.text(id)
            }
        }
    }

    pub(crate) fn from_storage_key(key: &str) -> Option<Self> {
        let ParsedKey {
            bot,
            owner,
            viewport,
            target,
        } = parse_key(key, TextField::decode)?;
        let target = match target {
            KeyTarget::Chat {
                peer,
                thread,
                direct_topic,
                native_topic,
                business_connection,
            } => Target::Chat {
                peer,
                thread,
                direct_topic,
                native_topic,
                business_connection,
            },
            KeyTarget::Inline(id) => Target::Inline { id },
            KeyTarget::Callback(id) => Target::Callback { id },
            KeyTarget::Guest { id, peer, thread } => Target::Guest { id, peer, thread },
        };
        Some(Self {
            bot,
            owner,
            viewport,
            target,
        })
    }

    pub(crate) fn validate_storage_key(key: &str) -> Option<()> {
        parse_key(key, TextField::check).map(drop)
    }
}

struct ParsedKey<T> {
    bot: BotId,
    owner: Option<UserId>,
    viewport: T,
    target: KeyTarget<T>,
}

enum KeyTarget<T> {
    Chat {
        peer: Peer,
        thread: Option<MessageId>,
        direct_topic: Option<i64>,
        native_topic: Option<UserId>,
        business_connection: Option<T>,
    },
    Inline(T),
    Callback(T),
    Guest {
        peer: Peer,
        thread: Option<MessageId>,
        id: T,
    },
}

// Both callers share the grammar, including canonical numeric parsing.
// Only the text decoder decides whether the parsed fields need ownership.
fn parse_key<T>(key: &str, read: impl Fn(TextField, &str) -> Option<T>) -> Option<ParsedKey<T>> {
    let mut fields = key.split('|');
    let bot = BotId(positive(fields.next()?)?);
    let owner = optional(fields.next()?, positive)?.map(UserId);
    let viewport = read(TextField::Viewport, fields.next()?)?;
    let target = match fields.next()? {
        "c" => {
            let peer = peer(fields.next()?)?;
            let thread = optional(fields.next()?, positive)?.map(MessageId);
            let direct_topic = optional(fields.next()?, positive)?;
            let native_topic = optional(fields.next()?, positive)?.map(UserId);
            topic::validate_chat_topics(peer, direct_topic, native_topic).ok()?;
            let business_connection =
                optional(last_field(fields)?, |value| read(TextField::Opaque, value))?;
            KeyTarget::Chat {
                peer,
                thread,
                direct_topic,
                native_topic,
                business_connection,
            }
        }
        "i" => KeyTarget::Inline(read(TextField::Opaque, last_field(fields)?)?),
        "b" => KeyTarget::Callback(read(TextField::Callback, last_field(fields)?)?),
        "g" => KeyTarget::Guest {
            peer: peer(fields.next()?)?,
            thread: optional(fields.next()?, positive)?.map(MessageId),
            id: read(TextField::Guest, last_field(fields)?)?,
        },
        _ => return None,
    };
    Some(ParsedKey {
        bot,
        owner,
        viewport,
        target,
    })
}

fn last_field(mut fields: std::str::Split<'_, char>) -> Option<&str> {
    let field = fields.next()?;
    fields.next().is_none().then_some(field)
}

#[derive(Clone, Copy)]
enum TextField {
    Viewport,
    Opaque,
    Callback,
    Guest,
}

impl TextField {
    fn check_encoded(self, value: &str) -> Option<()> {
        let bytes = match self {
            Self::Viewport => MAX_VIEWPORT_BYTES,
            Self::Callback => callback::MAX_ID_BYTES,
            Self::Guest => guest::MAX_ID_BYTES,
            Self::Opaque => return (!value.is_empty()).then_some(()),
        };
        (!value.is_empty() && value.len() <= base64::encoded_len(bytes, false)?).then_some(())
    }

    fn check_decoded(self, value: &str) -> Option<()> {
        match self {
            Self::Viewport | Self::Opaque => Some(()),
            Self::Callback => callback::validate(value).ok(),
            Self::Guest => guest::validate_id(value).ok(),
        }
    }

    fn decode(self, encoded: &str) -> Option<String> {
        self.check_encoded(encoded)?;
        let value = String::from_utf8(URL_SAFE_NO_PAD.decode(encoded).ok()?).ok()?;
        self.check_decoded(&value)?;
        Some(value)
    }

    fn check(self, encoded: &str) -> Option<()> {
        self.check_encoded(encoded)?;
        if matches!(self, Self::Opaque)
            && encoded.len() > base64::encoded_len(MAX_VIEWPORT_BYTES, false)?
        {
            return check_large_text(encoded);
        }
        // All bounded fields fit in the viewport budget. Reserve up to two
        // extra bytes for the decoder's padded size estimate.
        const _: () = assert!(
            callback::MAX_ID_BYTES <= MAX_VIEWPORT_BYTES
                && guest::MAX_ID_BYTES <= MAX_VIEWPORT_BYTES
        );
        let mut bytes = [0; MAX_VIEWPORT_BYTES + 2];
        let len = URL_SAFE_NO_PAD.decode_slice(encoded, &mut bytes).ok()?;
        self.check_decoded(std::str::from_utf8(&bytes[..len]).ok()?)
    }
}

fn check_large_text(encoded: &str) -> Option<()> {
    // Every non-final chunk consists of complete base64 quartets. Only a
    // partial UTF-8 code point (up to three bytes) carries into the next one.
    const QUARTETS: usize = 128;
    let mut bytes = [0; QUARTETS * 3 + 3];
    let mut carried = 0;
    for block in encoded.as_bytes().chunks(QUARTETS * 4) {
        let end = carried
            + URL_SAFE_NO_PAD
                .decode_slice(block, &mut bytes[carried..])
                .ok()?;
        carried = match std::str::from_utf8(&bytes[..end]) {
            Ok(_) => 0,
            Err(error) if error.error_len().is_none() => {
                let start = error.valid_up_to();
                bytes.copy_within(start..end, 0);
                end - start
            }
            Err(_) => return None,
        };
    }
    (carried == 0).then_some(())
}

fn peer(field: &str) -> Option<Peer> {
    let (kind, id) = field.split_at_checked(1)?;
    let id = positive(id)?;
    match kind {
        "u" => Some(Peer::User(id)),
        "g" => Some(Peer::Group(id)),
        "c" => Some(Peer::Channel(id)),
        _ => None,
    }
}

fn positive<T: std::str::FromStr>(field: &str) -> Option<T> {
    // The integer parser checks the remaining digits and overflow. The
    // first byte check rules out signs, zero and non-canonical leading zeros.
    if !matches!(field.as_bytes().first(), Some(b'1'..=b'9')) {
        return None;
    }
    field.parse().ok()
}

fn optional<T>(field: &str, parse: impl FnOnce(&str) -> Option<T>) -> Option<Option<T>> {
    if field == "_" {
        Some(None)
    } else {
        parse(field).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_key_preserves_opaque_text_and_distinct_route_kinds() {
        let text = "東京\0|_".to_owned();
        let mut scope = Scope::private(BotId(i64::MAX), UserId(4));
        scope.viewport = text.clone();
        for target in [
            Target::Chat {
                peer: Peer::Group(4),
                thread: Some(MessageId(i32::MAX)),
                business_connection: Some(text.clone()),
                direct_topic: None,
                native_topic: None,
            },
            Target::Inline { id: text.clone() },
        ] {
            scope.target = target;
            let key = scope.storage_key();
            assert_eq!(scope.storage_key_len_within(key.len()), Some(key.len()));
            assert_eq!(scope.storage_key_len_within(key.len() - 1), None);
            assert!(key.is_ascii() && !key.contains('\0'));
            assert_eq!(Scope::from_storage_key(&key), Some(scope.clone()));
            assert_eq!(Scope::validate_storage_key(&key), Some(()));
            assert!(Scope::from_storage_key(&format!("0{key}")).is_none());
            assert!(Scope::from_storage_key(&format!("{key}|")).is_none());
        }
        assert!(Scope::from_storage_key("1|_|bQ==|i|aQ").is_none());
    }

    #[test]
    fn numeric_fields_preserve_decimal_width_and_sign_at_integer_limits() {
        let scope = Scope {
            bot: BotId(i64::MIN),
            owner: Some(UserId(0)),
            viewport: "main".into(),
            target: Target::Chat {
                peer: Peer::Channel(i64::MAX),
                thread: Some(MessageId(i32::MIN)),
                direct_topic: Some(i64::MAX),
                native_topic: None,
                business_connection: None,
            },
        };
        let expected = "-9223372036854775808|0|bWFpbg|c|c9223372036854775807|-2147483648|9223372036854775807|_|_";
        assert_eq!(scope.storage_key_len_within(expected.len() - 1), None);
        assert_eq!(
            scope.storage_key_len_within(expected.len()),
            Some(expected.len())
        );
        assert_eq!(scope.storage_key(), expected);
    }

    #[test]
    fn storage_key_preserves_byte_limit_boundaries_and_rejects_malformed_fields() {
        use crate::event::QueryId;

        let mut scope = Scope::private(BotId(1), UserId(2));
        scope.viewport = "é".repeat(MAX_VIEWPORT_BYTES / 2);
        for target in [
            Target::peerless_callback(42),
            Target::guest(Peer::User(2), None, &QueryId::Mtproto(42)).unwrap(),
            Target::guest(Peer::User(2), None, &QueryId::BotApi("query".into())).unwrap(),
            Target::Inline {
                id: "東京\0".repeat(256),
            },
        ] {
            scope.target = target;
            let key = scope.storage_key();
            assert_eq!(Scope::from_storage_key(&key), Some(scope.clone()));
            assert_eq!(Scope::validate_storage_key(&key), Some(()));
        }
        scope.viewport.push('x');
        assert!(Scope::from_storage_key(&scope.storage_key()).is_none());
        scope.viewport = "main".into();
        for target in [
            Target::Callback {
                id: "x".repeat(65_536),
            },
            Target::Guest {
                id: "x".repeat(65_536),
                peer: Peer::User(2),
                thread: None,
            },
        ] {
            scope.target = target;
            assert!(Scope::from_storage_key(&scope.storage_key()).is_none());
        }
        for bot in ["+1", "01", "1x", "1_0", "9223372036854775808"] {
            assert!(Scope::from_storage_key(&format!("{bot}|_|bWFpbg|i|eA")).is_none());
        }
    }

    #[test]
    fn validation_preserves_utf8_across_base64_chunks_and_rejects_invalid_tails() {
        let prefix = "1|_|bWFpbg|i|";
        for start in 381..=384 {
            let id = format!("{}🌱{}", "x".repeat(start), "東京\0".repeat(200));
            let key = format!("{prefix}{}", URL_SAFE_NO_PAD.encode(&id));
            assert_eq!(Scope::validate_storage_key(&key), Some(()));
            assert_eq!(
                Scope::from_storage_key(&key).unwrap().target,
                Target::Inline { id }
            );
        }
        let mut broken = vec![b'x'; 383];
        broken.extend_from_slice(&[0xf0, 0x9f]);
        let truncated = URL_SAFE_NO_PAD.encode(&broken);
        broken.extend_from_slice(b"xx");
        let invalid_continuation = URL_SAFE_NO_PAD.encode(&broken);
        let blocks = "eHh4".repeat(128);
        for encoded in [
            truncated,
            invalid_continuation,
            format!("{blocks}eB"),
            format!("{blocks}eA=="),
            format!("{blocks}*xxx"),
            format!("{blocks}|extra"),
        ] {
            let key = format!("{prefix}{encoded}");
            assert!(Scope::validate_storage_key(&key).is_none());
            assert!(Scope::from_storage_key(&key).is_none());
        }
        for key in [
            "1|_|bWFpbg|c|u2|_|3|_|_",
            "1|_|bWFpbg|c|c2|_|3|4|_",
            "1|_|bWFpbg|c|u2|_|_|_|_|extra",
            "1|_|bWFpbg|b|eA|extra",
            "1|_|bWFpbg|g|u2|_|eA|extra",
        ] {
            assert!(Scope::validate_storage_key(key).is_none());
            assert!(Scope::from_storage_key(key).is_none());
        }
    }
}
