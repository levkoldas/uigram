//! Portable record JSON and shared payload safety bounds.
use std::io::{self, Write};

use serde::Serialize;
use serde_json::{Serializer, Value, ser::Formatter};

#[cfg(feature = "archive")]
use serde_json::{Deserializer, error::Category};

use super::{HandoffReadiness, InboxControl, Record, RecordView, Scope, StoreError};
#[cfg(feature = "archive")]
use crate::codec::decode_object;
use crate::{
    broadcast::Request as BroadcastRequest,
    codec::{JsonByteFormatter, MAX_JSON_DEPTH, SizeWriter, binary},
    event::{Envelope, Event, EventId, MessageMetadata, RawUpdate},
    model::UserId,
    scheduler::{Schedule, WireSchedule},
};
#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
use crate::{
    codec::blob::CheckedBlob,
    event::{Priority, RawUpdateFields},
    inbox::{QueueEventRef, QueuePayloadRef},
};

#[cfg(feature = "archive")]
pub(super) enum EncodeError {
    Record(StoreError),
    Json(serde_json::Error),
}

#[cfg(feature = "archive")]
impl From<EncodeError> for StoreError {
    fn from(error: EncodeError) -> Self {
        match error {
            EncodeError::Record(error) => error,
            EncodeError::Json(error)
                if matches!(
                    error.io_error_kind(),
                    Some(io::ErrorKind::FileTooLarge | io::ErrorKind::OutOfMemory)
                ) =>
            {
                Self::Capacity
            }
            EncodeError::Json(_) => Self::Invalid("record cannot be serialized as JSON".into()),
        }
    }
}

#[cfg(feature = "archive")]
fn corrupt(error: serde_json::Error) -> StoreError {
    // Serde's Display can contain data values, field names, or enum variants.
    let reason = match error.classify() {
        Category::Io => "I/O error in record JSON",
        Category::Syntax => "invalid record JSON syntax",
        Category::Data => "invalid record JSON data",
        Category::Eof => "incomplete record JSON",
    };
    StoreError::Corrupt(format!(
        "{reason} at line {} column {}",
        error.line(),
        error.column()
    ))
}

// Record object -> State object -> application data object.
const DATA_PARENT_DEPTH: u8 = 3;
// Record -> inbox -> queue -> entry -> envelope -> event tag -> Internal.
pub(crate) const INTERNAL_PAYLOAD_DEPTH: u8 = MAX_JSON_DEPTH - 7;

struct PayloadFormatter<'a> {
    depth: &'a mut u8,
    bytes: JsonByteFormatter<'a>,
}

impl PayloadFormatter<'_> {
    fn begin(&mut self, writer: &mut (impl Write + ?Sized), delimiter: &[u8]) -> io::Result<()> {
        *self.depth += 1;
        if *self.depth > MAX_JSON_DEPTH {
            return Err(io::ErrorKind::InvalidData.into());
        }
        writer.write_all(delimiter)
    }

    fn end(&mut self, writer: &mut (impl Write + ?Sized), delimiter: &[u8]) -> io::Result<()> {
        *self.depth -= 1;
        writer.write_all(delimiter)
    }
}

impl Formatter for PayloadFormatter<'_> {
    fn begin_array<W: Write + ?Sized>(&mut self, writer: &mut W) -> io::Result<()> {
        self.begin(writer, b"[")
    }

    fn end_array<W: Write + ?Sized>(&mut self, writer: &mut W) -> io::Result<()> {
        self.end(writer, b"]")
    }

    fn begin_object<W: Write + ?Sized>(&mut self, writer: &mut W) -> io::Result<()> {
        self.begin(writer, b"{")
    }

    fn end_object<W: Write + ?Sized>(&mut self, writer: &mut W) -> io::Result<()> {
        self.end(writer, b"}")
    }

    fn write_byte_array<W: Write + ?Sized>(
        &mut self,
        writer: &mut W,
        bytes: &[u8],
    ) -> io::Result<()> {
        self.begin_array(writer)?;
        self.bytes.write_byte_array_body(writer, bytes)?;
        self.end_array(writer)
    }

    fn write_raw_fragment<W: Write + ?Sized>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        // RawValue doesn't generate begin/end calls. Count its containers
        // relative to the current position, ignoring delimiters in strings.
        let mut depth = *self.depth;
        let mut quoted = false;
        let mut bytes = fragment.bytes();
        while let Some(byte) = bytes.next() {
            match byte {
                b'"' => quoted = !quoted,
                b'\\' if quoted => {
                    bytes.next();
                }
                b'[' | b'{' if !quoted => {
                    depth += 1;
                    if depth > MAX_JSON_DEPTH {
                        *self.depth = depth;
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                }
                b']' | b'}' if !quoted => {
                    if depth == *self.depth {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    depth -= 1;
                }
                _ => {}
            }
        }
        writer.write_all(fragment.as_bytes())
    }
}

#[derive(Debug)]
pub(crate) enum PayloadSizeError {
    TooLarge,
    TooDeep,
    Encoding,
}

/// The per-entry payload. The durable queue stores its common scope separately.
#[derive(Serialize, serde::Deserialize)]
pub(super) struct InboxEvent<I, L, E, M, R>(
    I,
    Option<UserId>,
    Option<L>,
    u64,
    E,
    Option<M>,
    Option<R>,
);

impl<'a> InboxEvent<&'a EventId, &'a str, &'a Event, &'a MessageMetadata, &'a RawUpdate> {
    pub(super) fn from_envelope(envelope: &'a Envelope) -> Self {
        let Envelope {
            id,
            scope: _,
            actor,
            actor_language_code,
            received_at_ms,
            event,
            message_metadata,
            raw,
        } = envelope;
        Self(
            id,
            *actor,
            actor_language_code.as_deref(),
            *received_at_ms,
            event,
            message_metadata.as_deref(),
            raw.as_ref(),
        )
    }
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(super) type StoredInboxEvent =
    InboxEvent<EventId, String, Event, Box<MessageMetadata>, RawUpdate>;

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
impl StoredInboxEvent {
    pub(super) fn into_envelope(self, scope: Scope) -> Envelope {
        let Self(id, actor, actor_language_code, received_at_ms, event, message_metadata, raw) =
            self;
        Envelope {
            id,
            scope,
            actor,
            actor_language_code,
            received_at_ms,
            event,
            message_metadata,
            raw,
        }
    }
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(super) struct CompletionInboxEvent<'a> {
    id: EventId,
    actor: Option<UserId>,
    received_at_ms: u64,
    priority: Priority,
    internal: Option<(&'a str, binary::CheckedJson<'a>)>,
    has_extra_metadata: bool,
}

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
impl<'a> CompletionInboxEvent<'a> {
    pub(super) fn read<C: binary::DecodeCheckpoint>(
        row: &mut binary::Sequence<'_, 'a, C>,
    ) -> Result<Self, binary::Error> {
        use serde::de::{IgnoredAny, MapAccess as _};

        let id: EventId = row.required()?;
        let actor = row.required()?;
        let has_language = row.required::<Option<&str>>()?.is_some();
        let received_at_ms = row.required()?;
        let (priority, internal) = row.project_variant(
            "Internal",
            |fields| {
                let mut name = None;
                let mut payload = None;
                while let Some(field) = fields.next_key::<&str>()? {
                    match field {
                        "name" if name.is_none() => name = Some(fields.next_value::<&str>()?),
                        "payload" if payload.is_none() => {
                            payload = Some(fields.checked_json(INTERNAL_PAYLOAD_DEPTH)?);
                        }
                        "name" | "payload" => return Err(binary::Error::Invalid),
                        _ => {
                            fields.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok((
                    Priority::Normal,
                    Some(name.zip(payload).ok_or(binary::Error::Invalid)?),
                ))
            },
            |event: Event| (event.priority(), None),
        )?;
        let has_metadata = row.required::<Option<MessageMetadata>>()?.is_some();
        let has_raw = row
            .required::<Option<RawUpdateFields<CheckedBlob>>>()?
            .is_some();
        Ok(Self {
            id,
            actor,
            received_at_ms,
            priority,
            internal,
            has_extra_metadata: has_language || has_metadata || has_raw,
        })
    }

    pub(super) fn event_ref(&self) -> QueueEventRef<'_> {
        QueueEventRef {
            id: &self.id,
            actor: self.actor,
            received_at_ms: self.received_at_ms,
            priority: self.priority,
            internal: self
                .internal
                .map(|(name, payload)| (name, QueuePayloadRef::Wire(payload))),
            has_extra_metadata: self.has_extra_metadata,
        }
    }

    pub(super) fn into_id(self) -> EventId {
        self.id
    }
}

/// Measure one compact input, charging for its scope even if a durable queue
/// can share it with other entries. Replay can retain many distinct routes.
pub(crate) fn inbox_event_size(event: &Envelope, limit: usize) -> Result<usize, PayloadSizeError> {
    let size = binary_payload_size(&(&event.scope, InboxEvent::from_envelope(event)), limit)?;
    if let Event::Internal { payload, .. } = &event.event
        && !internal_payload_fits(payload)
    {
        return Err(PayloadSizeError::TooDeep);
    }
    Ok(size)
}

pub(crate) fn check_schedule_payload(
    schedule: &Schedule,
    limit: usize,
) -> Result<(), PayloadSizeError> {
    binary_payload_size(&WireSchedule(schedule), limit)?;
    // A submitted job must also fit when its payload is nested in the queued event.
    internal_payload_fits(&schedule.payload)
        .then_some(())
        .ok_or(PayloadSizeError::TooDeep)
}

pub(crate) fn internal_payload_fits(payload: &Value) -> bool {
    fits_depth(payload, INTERNAL_PAYLOAD_DEPTH)
}

pub(crate) fn binary_payload_size(
    value: &impl Serialize,
    limit: usize,
) -> Result<usize, PayloadSizeError> {
    binary::serialized_size(value, limit).map_err(|error| match error {
        binary::Error::Capacity => PayloadSizeError::TooLarge,
        binary::Error::Nesting => PayloadSizeError::TooDeep,
        _ => PayloadSizeError::Encoding,
    })
}

/// Check already materialized data without serializing or scanning string bytes.
pub(crate) fn validate_state_data_value(value: &Value) -> Result<(), StoreError> {
    validate_nested_state_data_value(value, 0)
}

/// As above, for a value inside additional application-data containers.
pub(crate) fn validate_nested_state_data_value(
    value: &Value,
    extra_parents: u8,
) -> Result<(), StoreError> {
    if (MAX_JSON_DEPTH - DATA_PARENT_DEPTH)
        .checked_sub(extra_parents)
        .is_some_and(|room| fits_depth(value, room))
    {
        Ok(())
    } else {
        Err(StoreError::Invalid(
            "application data exceeds record nesting limit".into(),
        ))
    }
}

fn fits_depth(value: &Value, room: u8) -> bool {
    match value {
        Value::Array(items) => room > 0 && items.iter().all(|value| fits_depth(value, room - 1)),
        Value::Object(fields) => {
            room > 0 && fields.values().all(|value| fits_depth(value, room - 1))
        }
        _ => true,
    }
}

pub(crate) fn check_broadcast_request(
    request: &BroadcastRequest,
    limit: usize,
) -> Result<(), PayloadSizeError> {
    // Record -> State -> typed Progress.
    state_payload_size(request, limit, 3).map(drop)
}

pub(crate) fn check_broadcast_evidence(
    evidence: &crate::broadcast::Evidence,
    limit: usize,
) -> Result<(), PayloadSizeError> {
    state_payload_size(evidence, limit, 4).map(drop)
}

pub(crate) fn state_payload_size(
    value: &impl Serialize,
    limit: usize,
    parent_depth: u8,
) -> Result<usize, PayloadSizeError> {
    let count = SizeWriter::new(limit);
    serialize_payload(
        value,
        &count,
        parent_depth,
        JsonByteFormatter::measuring(&count),
    )?;
    Ok(limit - count.remaining())
}

fn serialize_payload(
    value: &impl Serialize,
    out: impl Write,
    mut depth: u8,
    bytes: JsonByteFormatter<'_>,
) -> Result<(), PayloadSizeError> {
    if depth > MAX_JSON_DEPTH {
        return Err(PayloadSizeError::TooDeep);
    }
    let result = value.serialize(&mut Serializer::with_formatter(
        out,
        PayloadFormatter {
            depth: &mut depth,
            bytes,
        },
    ));
    match result {
        Ok(()) => Ok(()),
        Err(_) if depth > MAX_JSON_DEPTH => Err(PayloadSizeError::TooDeep),
        Err(error) if error.io_error_kind() == Some(io::ErrorKind::FileTooLarge) => {
            Err(PayloadSizeError::TooLarge)
        }
        Err(_) => Err(PayloadSizeError::Encoding),
    }
}

impl Record {
    #[cfg(feature = "archive")]
    pub(super) fn parse_archive(text: &str) -> Result<Self, StoreError> {
        decode_object(Deserializer::from_str(text)).map_err(corrupt)
    }
}

impl RecordView<'_> {
    #[cfg(feature = "archive")]
    pub(super) fn write_archive(&self, scope: &Scope, out: impl Write) -> Result<(), EncodeError> {
        self.validate_for_scope(scope)
            .map_err(EncodeError::Record)?;
        // Bound the record's depth independently of the outer frame, since
        // archive verification borrows the object before decoding its fields.
        let mut depth = 0;
        let serialized = self.serialize(&mut Serializer::with_formatter(
            out,
            PayloadFormatter {
                depth: &mut depth,
                bytes: JsonByteFormatter::default(),
            },
        ));
        if depth > MAX_JSON_DEPTH {
            return Err(EncodeError::Record(StoreError::Invalid(
                "record payload exceeds JSON nesting limit".into(),
            )));
        }
        serialized.map_err(EncodeError::Json)
    }

    pub(super) fn validate_for_scope(&self, scope: &Scope) -> Result<InboxControl, StoreError> {
        let frozen = self.handoff.is_frozen();
        if self
            .lease
            .is_some_and(|lease| !lease.matches_fence(self.fence) || frozen)
        {
            return Err(StoreError::Corrupt("invalid render lease metadata".into()));
        }
        if frozen && self.inbox.lease.is_some() {
            return Err(StoreError::Corrupt(
                "frozen scope has an inbox lease".into(),
            ));
        }
        if frozen && self.state.handoff_readiness() == HandoffReadiness::Blocked {
            return Err(StoreError::Corrupt(
                "frozen scope has unresolved render effects".into(),
            ));
        }
        self.state.validate_payload()?;
        self.handoff.validate_record(scope, self.state_revision)?;
        self.handoff
            .validate_frozen_cooldown(self.state.cooldown_until)?;
        InboxControl::validated(scope, self.inbox)
    }
}

impl super::State {
    pub(super) fn validate_payload(&self) -> Result<(), StoreError> {
        for (key, value) in &self.data {
            if !super::valid_data_key(key) {
                return Err(StoreError::Invalid("invalid application data key".into()));
            }
            validate_state_data_value(value)?;
        }
        crate::adoption::validate_state(self).map_err(|e| StoreError::Corrupt(e.to_string()))?;
        if self
            .workflows
            .iter()
            .any(|(key, stored)| !super::valid_data_key(key) || !stored.valid_metadata())
        {
            return Err(StoreError::Corrupt(
                "invalid stored workflow metadata".into(),
            ));
        }
        crate::engine::validate_initialization(self)?;
        crate::engine::validate_edit_wave(self)?;
        crate::engine::validate_journal_operations(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_payloads_match_serde_json_at_exact_byte_and_depth_limits() {
        let source: Vec<_> = (0..=u8::MAX).cycle().take(1025).collect();
        for len in [0, 1, 2, 255, 256, 257, 513, source.len()] {
            let expected = serde_json::to_vec(&source[..len]).unwrap();
            let bytes = bytes::Bytes::copy_from_slice(&source[..len]);
            let limit = expected.len();
            let mut encoded = Vec::new();
            serialize_payload(
                &bytes,
                &mut encoded,
                MAX_JSON_DEPTH - 1,
                JsonByteFormatter::default(),
            )
            .unwrap();
            assert_eq!(encoded, expected);
            assert_eq!(
                state_payload_size(&bytes, limit, MAX_JSON_DEPTH - 1).unwrap(),
                limit
            );
            assert!(matches!(
                state_payload_size(&bytes, limit - 1, 0),
                Err(PayloadSizeError::TooLarge)
            ));
            assert!(matches!(
                state_payload_size(&bytes, limit, MAX_JSON_DEPTH),
                Err(PayloadSizeError::TooDeep)
            ));
        }
    }

    #[test]
    fn already_exhausted_parent_depth_rejects_even_scalar_payloads() {
        let value = Value::Null;
        assert_eq!(state_payload_size(&value, 4, MAX_JSON_DEPTH).unwrap(), 4);
        for depth in [MAX_JSON_DEPTH + 1, u8::MAX] {
            assert!(matches!(
                state_payload_size(&value, 4, depth),
                Err(PayloadSizeError::TooDeep)
            ));
        }
    }
}
