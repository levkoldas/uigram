//! Native media locations, reference refresh and bounded download streams.
use super::{
    GrammersTransport, io, map_error,
    references::{Alias, Cache, Refresher, Renewal, write_credentials},
};
use crate::{
    model::*,
    receipt::{TL_VECTOR, split_tl_bytes},
    time::{MAX_SLEEP, before_deadline},
    transfer::{
        ChunkSource,
        download::{Native, is_photo, valid_selection, valid_selector},
    },
    transport::TransportError,
};
use bytes::{Buf, Bytes};
use grammers_client::{
    Client, InvocationError,
    media::{Downloadable, Media as TelegramMedia},
    tl::{self, Deserializable, Identifiable, Serializable},
};
use std::{num::NonZeroU64, ops::Range, sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

fn raw_input_location(
    reference: &MediaReference,
    document_thumbnail: Option<&str>,
) -> Option<tl::enums::InputFileLocation> {
    if is_photo(reference.kind) {
        let thumb_size = reference.photo_size.clone()?;
        Some(
            tl::types::InputPhotoFileLocation {
                id: reference.id,
                access_hash: reference.access_hash,
                file_reference: reference.file_reference.to_vec(),
                thumb_size,
            }
            .into(),
        )
    } else {
        Some(
            tl::types::InputDocumentFileLocation {
                id: reference.id,
                access_hash: reference.access_hash,
                file_reference: reference.file_reference.to_vec(),
                thumb_size: document_thumbnail.unwrap_or_default().into(),
            }
            .into(),
        )
    }
}

impl Downloadable for MediaReference {
    fn to_raw_input_location(&self) -> Option<tl::enums::InputFileLocation> {
        if !valid_selection(self.bot, self, None) {
            return None;
        }
        raw_input_location(self, None)
    }
    fn dc_id(&self) -> Option<i32> {
        Some(self.dc_id)
    }
}

/// Extract a reusable reference while preserving native photo/document identity.
/// A live photo's paired video must be retained separately when resending it.
pub fn reference(
    bot: BotId,
    media: &TelegramMedia,
    origin: Option<(Peer, MessageId)>,
) -> Option<MediaReference> {
    match media {
        TelegramMedia::Photo(media) => {
            photo_value(bot, media.raw.photo.as_ref()?, media.raw.live_photo, origin)
        }
        TelegramMedia::Document(media) => document_reference(bot, &media.raw, origin),
        TelegramMedia::Sticker(media) => document_reference(bot, &media.document.raw, origin),
        _ => None,
    }
}

pub(super) fn photo_value(
    bot: BotId,
    photo: &tl::enums::Photo,
    live_photo: bool,
    origin: Option<(Peer, MessageId)>,
) -> Option<MediaReference> {
    let tl::enums::Photo::Photo(photo) = photo else {
        return None;
    };
    let size = photo
        .sizes
        .iter()
        .filter_map(|size| {
            let (w, h, name, bytes) = match size {
                tl::enums::PhotoSize::Size(s) => (s.w, s.h, &s.r#type, s.size),
                tl::enums::PhotoSize::Progressive(s) => {
                    if s.sizes.is_empty() || s.sizes.len() > crate::received_media::MAX_FILES {
                        return None;
                    }
                    let bytes = s
                        .sizes
                        .iter()
                        .try_fold(0, |max: i32, &size| (size >= 0).then_some(max.max(size)))?;
                    (s.w, s.h, &s.r#type, bytes)
                }
                _ => return None,
            };
            (w > 0 && h > 0 && bytes >= 0 && valid_selector(name))
                .then_some(((i64::from(w) * i64::from(h), bytes), name))
        })
        .max_by_key(|(rank, _)| *rank)
        .map(|(_, name)| name.clone());
    Some(MediaReference {
        bot,
        kind: if live_photo {
            MediaKind::LivePhoto
        } else {
            MediaKind::Photo
        },
        id: photo.id,
        access_hash: photo.access_hash,
        file_reference: photo.file_reference.clone().into(),
        dc_id: photo.dc_id,
        photo_size: size,
        origin,
    })
}

pub(super) fn document_reference(
    bot: BotId,
    media: &tl::types::MessageMediaDocument,
    origin: Option<(Peer, MessageId)>,
) -> Option<MediaReference> {
    document_value(bot, media.document.as_ref()?, origin)
}

pub(crate) fn document_value(
    bot: BotId,
    document: &tl::enums::Document,
    origin: Option<(Peer, MessageId)>,
) -> Option<MediaReference> {
    let tl::enums::Document::Document(document) = document else {
        return None;
    };
    let kind = super::received_media::document_kind(document);
    Some(document_from_raw(bot, document, kind, origin))
}

pub(super) fn document_from_raw(
    bot: BotId,
    document: &tl::types::Document,
    kind: MediaKind,
    origin: Option<(Peer, MessageId)>,
) -> MediaReference {
    MediaReference {
        bot,
        kind,
        id: document.id,
        access_hash: document.access_hash,
        file_reference: document.file_reference.clone().into(),
        dc_id: document.dc_id,
        photo_size: None,
        origin,
    }
}

impl Downloadable for Native {
    fn to_raw_input_location(&self) -> Option<tl::enums::InputFileLocation> {
        raw_input_location(self.reference(), self.document_thumbnail())
    }
    fn dc_id(&self) -> Option<i32> {
        Some(self.reference().dc_id)
    }
}

/// Maximum native file part size, within Telegram's 1 MiB request window.
pub const CHUNK_BYTES: usize = crate::transfer::MAX_CHUNK_BYTES;
const MIN_CHUNK_BYTES: usize = 4 * 1024;
const MIN_REUSED_PAYLOAD: usize = 512;
const MAX_REPLY_SLACK: usize = 4 * 1024;
const MAX_FILE_BYTES: u64 = i64::MAX as u64;
const ACTIVE_READ_TIMEOUT: Duration = Duration::from_secs(30);

enum FileReply {
    Data(FilePart),
    Oversized,
    CdnRedirect,
    Malformed,
}

struct FilePart {
    body: Vec<u8>,
    payload: Range<usize>,
}

impl FilePart {
    fn into_bytes(self) -> Bytes {
        // A tight, unpadded reply can become Bytes without copying or
        // allocating another buffer, even for a tiny final part.
        let Self { body, payload } = self;
        let len = payload.len();
        let slack = body.capacity() - body.len();
        if slack > MAX_REPLY_SLACK
            || (len < MIN_REUSED_PAYLOAD && (slack != 0 || payload.end != body.len()))
        {
            return Bytes::copy_from_slice(&body[payload]);
        }
        let mut bytes = Bytes::from(body);
        bytes.advance(payload.start);
        bytes.truncate(len);
        bytes
    }
}

fn decode_file_reply(bytes: Vec<u8>, limit: usize) -> Option<FileReply> {
    let mut cursor = tl::Cursor::from_slice(&bytes);
    match u32::deserialize(&mut cursor).ok()? {
        tl::types::upload::File::CONSTRUCTOR_ID => {
            tl::enums::storage::FileType::deserialize(&mut cursor).ok()?;
            i32::deserialize(&mut cursor).ok()?; // mtime
            let (data, rest) = split_tl_bytes(&bytes[cursor.pos()..])?;
            if !rest.is_empty() {
                return None;
            }
            if data.len() > limit {
                return Some(FileReply::Oversized);
            }
            let start = data.as_ptr().addr() - bytes.as_ptr().addr();
            let payload = start..start + data.len();
            Some(FileReply::Data(FilePart {
                body: bytes,
                payload,
            }))
        }
        tl::types::upload::FileCdnRedirect::CONSTRUCTOR_ID => {
            let dc_id = i32::deserialize(&mut cursor).ok()?;
            (dc_id > 0 && cdn_redirect(&bytes[cursor.pos()..])).then_some(FileReply::CdnRedirect)
        }
        _ => None,
    }
}

fn cdn_redirect(bytes: &[u8]) -> bool {
    // The redirect is unsupported, but distinguish malformed replies without
    // allocating or retaining any CDN credentials.
    let Some((token, rest)) = split_tl_bytes(bytes) else {
        return false;
    };
    let Some((key, rest)) = split_tl_bytes(rest) else {
        return false;
    };
    let Some((iv, bytes)) = split_tl_bytes(rest) else {
        return false;
    };
    if token.is_empty() || key.len() != 32 || iv.len() != 16 {
        return false;
    }
    let mut cursor = tl::Cursor::from_slice(bytes);
    if u32::deserialize(&mut cursor).ok() != Some(TL_VECTOR) {
        return false;
    }
    let Ok(count) = u32::deserialize(&mut cursor) else {
        return false;
    };
    // Each canonical hash has a 16-byte prefix and a 36-byte TL bytes field.
    // Reject an impossible vector length before inspecting any row.
    let (hashes, trailing) = bytes[cursor.pos()..].as_chunks::<52>();
    if !trailing.is_empty() || hashes.len() != count as usize {
        return false;
    }
    hashes.iter().all(|hash| {
        let mut cursor = tl::Cursor::from_slice(hash);
        if u32::deserialize(&mut cursor).ok() != Some(tl::types::FileHash::CONSTRUCTOR_ID) {
            return false;
        }
        let (Ok(offset), Ok(limit)) =
            (i64::deserialize(&mut cursor), i32::deserialize(&mut cursor))
        else {
            return false;
        };
        offset >= 0
            && limit > 0
            && offset.checked_add(i64::from(limit)).is_some()
            && matches!(&hash[cursor.pos()..], [32, .., 0, 0, 0])
    })
}

fn encode_file_request(request: &tl::functions::upload::GetFile) -> Vec<u8> {
    // The sender takes ownership. Size the one required buffer using the
    // generated encoder; it visits a fixed number of borrowed fragments.
    let mut len = 0;
    request.serialize(&mut |fragment| len += fragment.len());
    let mut body = Vec::with_capacity(len);
    request.serialize(&mut |fragment| body.extend_from_slice(fragment));
    body
}

trait FileRpc {
    fn get_file(
        &self,
        dc: i32,
        request: &tl::functions::upload::GetFile,
    ) -> impl Future<Output = Result<Vec<u8>, InvocationError>> + Send;

    fn authorize(
        &self,
        dc: i32,
        bot: BotId,
        budget: ReadBudget<'_>,
    ) -> impl Future<Output = Result<(), TransportError>> + Send;
}

fn file_authorization(
    auth: tl::enums::auth::ExportedAuthorization,
    bot: BotId,
) -> Result<tl::functions::auth::ImportAuthorization, TransportError> {
    let tl::enums::auth::ExportedAuthorization::Authorization(auth) = auth;
    if auth.id != bot.0 || auth.bytes.is_empty() {
        return Err(TransportError::Invalid(
            "native file DC export did not provide authorization for this bot".into(),
        ));
    }
    Ok(tl::functions::auth::ImportAuthorization {
        id: auth.id,
        bytes: auth.bytes,
    })
}

// Keep an invalid RPC body distinct from a Grammers MTProto decode error.
// The latter may be broadcast to pending calls on a failed connection.
struct AuthorizationReply<T>(Option<T>);

impl<T: Deserializable> Deserializable for AuthorizationReply<T> {
    fn deserialize(cursor: &mut tl::Cursor<'_>) -> tl::deserialize::Result<Self> {
        let reply = T::deserialize(cursor)
            .ok()
            .filter(|_| cursor.read_byte().is_err());
        Ok(Self(reply))
    }
}

async fn authorize_exact<R: tl::RemoteCall>(
    client: &Client,
    request: &R,
    dc: Option<i32>,
) -> Result<R::Return, TransportError> {
    match io::invoke_reply::<AuthorizationReply<R::Return>, _>(client, request, dc).await {
        Ok(AuthorizationReply(Some(reply))) => Ok(reply),
        Ok(AuthorizationReply(None)) => Err(TransportError::Invalid(
            "malformed native file DC authorization reply".into(),
        )),
        Err(error) => Err(io::map_read_invocation(error)),
    }
}

impl FileRpc for GrammersTransport {
    async fn get_file(
        &self,
        dc: i32,
        request: &tl::functions::upload::GetFile,
    ) -> Result<Vec<u8>, InvocationError> {
        self.sender
            .raw_invoke_in_dc(dc, encode_file_request(request))
            .await
    }

    async fn authorize(
        &self,
        dc: i32,
        bot: BotId,
        budget: ReadBudget<'_>,
    ) -> Result<(), TransportError> {
        // Telegram uses a different auth key in each DC. Export in the home
        // DC and import into the file DC; do not move the home connection.
        let auth = authorize_exact(
            &self.client,
            &tl::functions::auth::ExportAuthorization { dc_id: dc },
            None,
        )
        .await?;
        budget.check()?;
        let import = file_authorization(auth, bot)?;
        let result = authorize_exact(&self.client, &import, Some(dc)).await?;
        if matches!(
            result,
            tl::enums::auth::Authorization::Authorization(auth)
                if matches!(&auth.user, tl::enums::User::User(user) if user.bot && user.id == bot.0)
        ) {
            Ok(())
        } else {
            Err(TransportError::Invalid(
                "native file DC authorization did not confirm this bot".into(),
            ))
        }
    }
}

struct FileRequest {
    dc: i32,
    request: tl::functions::upload::GetFile,
}

enum FileRead {
    Reply(FileReply),
    ReferenceRejected(InvocationError),
}

impl FileRequest {
    fn new(target: &Native) -> Self {
        // The transport validates the selection before creating the stream;
        // renewal only changes credentials, not the selector or file kind.
        let location = raw_input_location(target.reference(), target.document_thumbnail())
            .expect("validated native download location");
        Self {
            dc: target.reference().dc_id,
            request: tl::functions::upload::GetFile {
                precise: false,
                cdn_supported: false,
                location,
                offset: 0,
                limit: CHUNK_BYTES as i32,
            },
        }
    }

    fn renew(&mut self, fresh: &MediaReference, previous_dc: i32) {
        use tl::enums::InputFileLocation as Location;
        let (hash, token) = match &mut self.request.location {
            Location::InputPhotoFileLocation(photo) => {
                (&mut photo.access_hash, &mut photo.file_reference)
            }
            Location::InputDocumentFileLocation(document) => {
                (&mut document.access_hash, &mut document.file_reference)
            }
            _ => unreachable!("download request has a selected photo or document"),
        };
        write_credentials(hash, token, fresh);
        // Repeated metadata doesn't supersede a live FILE_MIGRATE.
        if fresh.dc_id != previous_dc {
            self.dc = fresh.dc_id;
        }
    }

    async fn read(
        &mut self,
        rpc: &impl FileRpc,
        bot: BotId,
        offset: i64,
        limit: usize,
        budget: ReadBudget<'_>,
    ) -> Result<FileRead, TransportError> {
        self.request.offset = offset;
        self.request.limit = limit as i32;
        let mut migrated = false;
        let mut authorized = false;
        loop {
            budget.check()?;
            match rpc.get_file(self.dc, &self.request).await {
                Ok(bytes) => {
                    budget.check()?;
                    let reply = decode_file_reply(bytes, limit).unwrap_or(FileReply::Malformed);
                    return Ok(FileRead::Reply(reply));
                }
                Err(InvocationError::Rpc(error))
                    if error.code == 303 && error.name == "FILE_MIGRATE" =>
                {
                    // Bound each attempt to one migration. Keep the reported
                    // DC even if this attempt fails or is cancelled afterwards.
                    let Some(next) = error
                        .value
                        .and_then(|next| i32::try_from(next).ok())
                        .filter(|next| *next > 0 && *next != self.dc && !migrated)
                    else {
                        return Err(TransportError::Invalid(
                            "invalid or repeated native file DC migration".into(),
                        ));
                    };
                    budget.check()?;
                    self.dc = next;
                    migrated = true;
                    authorized = false;
                }
                Err(InvocationError::Rpc(error))
                    if error.code == 401
                        && error.name == "AUTH_KEY_UNREGISTERED"
                        && error.value.is_none()
                        && !authorized =>
                {
                    budget.check()?;
                    rpc.authorize(self.dc, bot, budget).await?;
                    authorized = true;
                }
                Err(InvocationError::Rpc(error))
                    if match (error.code, error.name.as_str()) {
                        (
                            400,
                            "FILE_REFERENCE_EXPIRED"
                            | "FILE_REFERENCE_INVALID"
                            | "FILE_REFERENCE_EMPTY",
                        ) => {
                            matches!(error.value, None | Some(0))
                        }
                        (400 | 406, "FILEREF_UPGRADE_NEEDED") => error.value.is_none(),
                        _ => false,
                    } =>
                {
                    // A late rejection must not trigger renewal or discard
                    // renewed credentials that this read did not disprove in time.
                    budget.check()?;
                    return Ok(FileRead::ReferenceRejected(InvocationError::Rpc(error)));
                }
                Err(error) => return Err(io::map_read_invocation(error)),
            }
        }
    }
}

enum Credentials {
    Original,
    Warmed(Option<Alias>),
    Rejected(Option<Alias>),
    Renewed(Renewal),
}

enum FetchOutcome {
    Reply(FileReply),
    Rejected {
        error: TransportError,
        renewal: Renewal,
        deadline: Instant,
    },
}

enum StreamFailure {
    Invalid(&'static str),
    CdnRedirect,
    Permanent(TransportError),
}

impl StreamFailure {
    fn transport_error(&self) -> TransportError {
        match self {
            Self::Invalid(message) => TransportError::Invalid((*message).into()),
            Self::CdnRedirect => TransportError::Unsupported(
                "native download received an unexpected CDN redirect".into(),
            ),
            Self::Permanent(error) => error.clone(),
        }
    }
}

enum Phase {
    Open(Credentials),
    PendingEof,
    Eof,
    Failed(StreamFailure),
}

struct State {
    target: Native,
    request: Option<FileRequest>,
    phase: Phase,
    yielded: u64,
    max_bytes: Option<NonZeroU64>,
    expected: Option<u64>,
}
impl State {
    fn new(target: Native) -> Self {
        Self {
            target,
            request: None,
            phase: Phase::Open(Credentials::Original),
            yielded: 0,
            max_bytes: None,
            expected: None,
        }
    }
    fn stop(&mut self, phase: Phase) {
        self.phase = phase;
        self.request = None;
    }
    fn fail(&mut self, message: &'static str) -> TransportError {
        self.fail_with(StreamFailure::Invalid(message))
    }
    fn fail_with(&mut self, failure: StreamFailure) -> TransportError {
        let error = failure.transport_error();
        self.stop(Phase::Failed(failure));
        error
    }
    fn eof(&mut self, controls: &Controls) -> Result<Option<Bytes>, TransportError> {
        if self.expected.is_some_and(|size| size != self.yielded) {
            return Err(self.fail("native download ended before its declared length"));
        }
        if matches!(self.phase, Phase::PendingEof) {
            // A short final chunk was returned, but the caller has not seen
            // EOF yet. Its idle time still counts toward the stream deadline.
            check_read(&controls.cancel, controls.deadline)?;
            self.phase = Phase::Eof;
        }
        Ok(None)
    }
    fn preflight(&mut self) -> Result<(), TransportError> {
        if let Phase::Failed(failure) = &self.phase {
            return Err(failure.transport_error());
        }
        // Fail before dispatch if an exact size is outside the signed offset range.
        if self.expected.is_some_and(|size| size > MAX_FILE_BYTES) {
            return Err(self.fail("native download size exceeds native offset bounds"));
        }
        if self
            .max_bytes
            .is_some_and(|max| self.expected.unwrap_or(self.yielded).max(self.yielded) > max.get())
            || self.expected.is_some_and(|size| size < self.yielded)
        {
            return Err(self.fail("native download exceeds its byte limit or declared length"));
        }
        Ok(())
    }
    fn read_limit(&self) -> usize {
        // Preflight rejects an exact size greater than the configured cap.
        let bound = self
            .expected
            .or(self.max_bytes.map(NonZeroU64::get))
            .unwrap_or(MAX_FILE_BYTES)
            .min(MAX_FILE_BYTES);
        let remaining = bound - self.yielded;
        // Non-precise GetFile limits must be 4 KiB multiples dividing 1 MiB
        // and may not cross a 1 MiB boundary. Only full parts advance to the
        // next request, and shrinking the power-of-two limit keeps it aligned.
        // Leave room for an excess byte, including at an exact chunk boundary.
        if remaining >= (CHUNK_BYTES - 1) as u64 {
            CHUNK_BYTES
        } else {
            (remaining as usize + 1)
                .next_power_of_two()
                .max(MIN_CHUNK_BYTES)
        }
    }

    fn accept(&mut self, part: FilePart, limit: usize) -> Result<Option<Bytes>, TransportError> {
        let len = part.payload.len();
        // Committed offsets are in the signed TL range, so this sum fits u64.
        let end = self.yielded + len as u64;
        if end > MAX_FILE_BYTES {
            return Err(self.fail("native download size exceeds native offset bounds"));
        }
        if self.max_bytes.is_some_and(|max| end > max.get())
            || self.expected.is_some_and(|size| end > size)
        {
            return Err(self.fail("native download exceeds its byte limit or declared length"));
        }
        let done = len < limit;
        if done && self.expected.is_some_and(|size| end != size) {
            return Err(self.fail("native download ended before its declared length"));
        }
        if done {
            self.stop(if len == 0 {
                Phase::Eof
            } else {
                Phase::PendingEof
            });
        }
        self.yielded = end;
        Ok((len > 0).then(|| part.into_bytes()))
    }

    async fn fetch(
        &mut self,
        rpc: &impl FileRpc,
        references: &Cache,
        source: &dyn Refresher,
        offset: i64,
        limit: usize,
        budget: ReadBudget<'_>,
    ) -> Result<FetchOutcome, TransportError> {
        if matches!(self.phase, Phase::Open(Credentials::Original)) {
            let cached = references
                .cached_with_alias(self.target.reference())
                .await?;
            budget.check()?;
            let alias = match cached {
                Some((fresh, alias)) => {
                    self.target.renew(fresh)?;
                    Some(alias)
                }
                None => None,
            };
            self.phase = Phase::Open(Credentials::Warmed(alias));
        }
        loop {
            if let Phase::Open(Credentials::Rejected(alias)) = &self.phase {
                budget.check()?;
                let old_dc = self.target.reference().dc_id;
                let (fresh, renewal) = references
                    .refresh_with_alias(self.target.reference(), source, alias.as_ref())
                    .await?;
                budget.check()?;
                self.target.renew(fresh)?;
                self.request
                    .as_mut()
                    .expect("request retained after reference rejection")
                    .renew(self.target.reference(), old_dc);
                self.phase = Phase::Open(Credentials::Renewed(renewal));
            }
            if self.request.is_none() {
                budget.check()?;
                self.request = Some(FileRequest::new(&self.target));
            }
            // Retain the request across errors and cancellation. Only an
            // accepted chunk commits the offset used by the next read.
            let request = self.request.as_mut().expect("file request installed");
            let read = request
                .read(rpc, self.target.reference().bot, offset, limit, budget)
                .await?;
            let error = match read {
                FileRead::Reply(reply) => return Ok(FetchOutcome::Reply(reply)),
                FileRead::ReferenceRejected(error) => error,
            };
            match &mut self.phase {
                Phase::Open(Credentials::Warmed(alias)) => {
                    // Keep this rejection if renewal is interrupted.
                    self.phase = Phase::Open(Credentials::Rejected(alias.take()));
                }
                Phase::Open(Credentials::Renewed(_)) => {
                    // Mark terminal before cache maintenance can suspend.
                    let failure = StreamFailure::Permanent(map_error(error));
                    let error = failure.transport_error();
                    let Phase::Open(Credentials::Renewed(renewal)) =
                        std::mem::replace(&mut self.phase, Phase::Failed(failure))
                    else {
                        unreachable!("matched renewed credentials")
                    };
                    self.request = None;
                    return Ok(FetchOutcome::Rejected {
                        error,
                        renewal,
                        deadline: budget.deadline,
                    });
                }
                _ => unreachable!("dispatched with original or renewed credentials"),
            }
        }
    }

    async fn next(
        &mut self,
        rpc: &impl FileRpc,
        references: &Cache,
        source: &dyn Refresher,
        permits: &tokio::sync::Semaphore,
        controls: &Controls,
    ) -> Result<Option<Bytes>, TransportError> {
        self.preflight()?;
        if !matches!(self.phase, Phase::Open(_)) {
            return self.eof(controls);
        }
        let offset = self.yielded as i64;
        let bot = self.target.reference().bot;
        let limit = self.read_limit();
        // A decoded reply cannot advance the offset before the budget check.
        let state = &mut *self;
        let outcome = controls
            .admitted_read(permits, bot, move |budget| async move {
                match state
                    .fetch(rpc, references, source, offset, limit, budget)
                    .await
                {
                    Err(
                        error @ (TransportError::Invalid(_)
                        | TransportError::Forbidden(_)
                        | TransportError::Unsupported(_)
                        | TransportError::NotFound
                        | TransportError::NotModified),
                    ) => {
                        // A permanent file/renewal failure observed within the read
                        // budget must not send the same read or renewal again.
                        budget.check()?;
                        Err(state.fail_with(StreamFailure::Permanent(error)))
                    }
                    result => result,
                }
            })
            .await?;
        let reply = match outcome {
            FetchOutcome::Reply(reply) => reply,
            FetchOutcome::Rejected {
                error,
                renewal,
                deadline,
            } => {
                // Cache retirement must not hold RPC capacity or mask a
                // rejection observed within the original read budget.
                tokio::select! { biased;
                    _ = controls.cancel.cancelled() => {}
                    _ = before_deadline(deadline, references.forget_rejected(renewal)) => {}
                }
                return Err(error);
            }
        };
        match reply {
            FileReply::Data(part) => self.accept(part, limit),
            FileReply::Oversized => Err(self.fail("native download returned an oversized chunk")),
            FileReply::Malformed => Err(self.fail("malformed native file reply")),
            FileReply::CdnRedirect => Err(self.fail_with(StreamFailure::CdnRedirect)),
        }
    }
}

#[derive(Clone, Copy)]
struct ReadBudget<'a> {
    cancel: &'a CancellationToken,
    deadline: Instant,
}

impl ReadBudget<'_> {
    fn check(self) -> Result<(), TransportError> {
        check_read(self.cancel, Some(self.deadline))
    }
}

fn check_read(cancel: &CancellationToken, deadline: Option<Instant>) -> Result<(), TransportError> {
    if cancel.is_cancelled() {
        return Err(TransportError::Retryable("native read cancelled".into()));
    }
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Err(Controls::timeout());
    }
    Ok(())
}

#[derive(Default)]
struct Controls {
    cancel: CancellationToken,
    deadline: Option<Instant>,
    rate: Option<Arc<crate::rate::RateController>>,
}
impl Controls {
    fn timeout() -> TransportError {
        TransportError::Retryable("native download deadline elapsed".into())
    }

    async fn admit<'a>(
        &self,
        permits: &'a tokio::sync::Semaphore,
        bot: BotId,
    ) -> Result<tokio::sync::SemaphorePermit<'a>, TransportError> {
        loop {
            let permit = permits.acquire().await.map_err(|_| {
                TransportError::Retryable("native download admission closed".into())
            })?;
            if let Some(rate) = &self.rate {
                let delay = rate
                    .admission_delay(bot, &self.cancel, self.deadline)
                    .await
                    .map_err(|error| error.transport_error("file download"))?;
                if !delay.is_zero() {
                    // Keep shared capacity available while no file RPC
                    // can run. Recheck after waiting in the permit queue.
                    drop(permit);
                    tokio::time::sleep(delay.min(MAX_SLEEP)).await;
                    continue;
                }
            }
            return Ok(permit);
        }
    }

    async fn admitted_read<'a, F>(
        &'a self,
        permits: &tokio::sync::Semaphore,
        bot: BotId,
        work: impl FnOnce(ReadBudget<'a>) -> F,
    ) -> Result<FetchOutcome, TransportError>
    where
        F: Future<Output = Result<FetchOutcome, TransportError>>,
    {
        let result = io::read(
            async {
                let admission = self.admit(permits, bot);
                // End the admission timer before installing the active-read
                // timer, which also covers the stream deadline.
                let _permit = if let Some(deadline) = self.deadline {
                    before_deadline(deadline, admission)
                        .await
                        .ok_or_else(Self::timeout)??
                } else {
                    admission.await?
                };
                // Leave cooldown waits outside the active I/O budget. A stuck
                // file RPC or renewal must not hold a shared permit forever.
                let deadline = Instant::now()
                    .checked_add(ACTIVE_READ_TIMEOUT)
                    .ok_or_else(Self::timeout)?;
                let budget = ReadBudget {
                    cancel: &self.cancel,
                    deadline: self.deadline.map_or(deadline, |total| total.min(deadline)),
                };
                budget.check()?;
                let result = before_deadline(budget.deadline, work(budget))
                    .await
                    .ok_or_else(Self::timeout)?;
                if matches!(result, Ok(FetchOutcome::Reply(_))) {
                    budget.check()?;
                }
                if let Err(TransportError::FloodWait(until)) = &result
                    && let Some(rate) = &self.rate
                {
                    // Record the rejection before releasing the permit.
                    rate.restore(bot, *until);
                }
                result
            },
            &self.cancel,
        )
        .await;
        if let Err(TransportError::FloodWait(_)) = &result
            && let Some(rate) = &self.rate
        {
            // Publication must not change the already definite rejection.
            // Failure leaves the local extension pending for the next wait.
            let _ = rate.publish_before(bot, &self.cancel, self.deadline).await;
        }
        result
    }
}

/// Bounded native stream retaining its selected part across cache warming
/// and one definite-expiry renewal. Retrying interrupted I/O uses the same
/// source offset. Malformed and oversized replies, permanent file or renewal
/// failures, and a definite rejection after renewal end the stream without
/// advancing that offset. Previously returned bytes are not rewound.
pub struct Download<'a> {
    transport: &'a GrammersTransport,
    state: State,
    controls: Controls,
}
impl Download<'_> {
    pub fn reference(&self) -> &MediaReference {
        self.state.target.reference()
    }
    pub fn target(&self) -> &Native {
        &self.state.target
    }
    /// Bytes returned to the consumer; destination recovery must use
    /// `TransferFailure::written` instead, including partial destination writes.
    pub fn bytes_read(&self) -> u64 {
        self.state.yielded
    }
    /// Bound the complete stream, including admission, renewal and consumer idle
    /// time. Repeated calls may shorten the deadline, never extend it.
    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.controls.deadline = Some(
            self.controls
                .deadline
                .map_or(deadline, |old| old.min(deadline)),
        );
        self
    }
    pub fn with_cancellation(mut self, cancel: CancellationToken) -> Self {
        self.controls.cancel = cancel;
        self
    }
    /// Limit source bytes as well as destination writes. Repeated calls retain
    /// the tighter limit. An oversized chunk is rejected before offset commit.
    pub fn with_byte_limit(mut self, max_bytes: NonZeroU64) -> Self {
        self.state.max_bytes = Some(
            self.state
                .max_bytes
                .map_or(max_bytes, |old| old.min(max_bytes)),
        );
        self
    }
    /// Check an exact size observed for this file or selected thumbnail. A
    /// conflicting size or premature EOF becomes a terminal stream error.
    pub fn with_expected_size(mut self, bytes: u64) -> Self {
        match self.state.phase {
            Phase::Failed(_) => {}
            _ if self.state.expected.is_some_and(|old| old != bytes) => {
                self.state.stop(Phase::Failed(StreamFailure::Invalid(
                    "conflicting native download size declarations",
                )));
            }
            _ => self.state.expected = Some(bytes),
        }
        self
    }
    /// Share the same controller with other streams, the engine and/or HTTP
    /// client. No automatic read retry is introduced by cooldown coordination.
    pub fn with_rate_controller(mut self, rate: Arc<crate::rate::RateController>) -> Self {
        self.controls.rate = Some(rate);
        self
    }
}
impl std::fmt::Debug for Download<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeDownload")
            .field("bytes_read", &self.state.yielded)
            .field("max_bytes", &self.state.max_bytes)
            .field("expected_size", &self.state.expected)
            .finish_non_exhaustive()
    }
}
impl ChunkSource for Download<'_> {
    async fn next(&mut self) -> Result<Option<Bytes>, TransportError> {
        self.state
            .next(
                self.transport,
                &self.transport.references,
                self.transport.reference_source.as_ref(),
                &self.transport.permits,
                &self.controls,
            )
            .await
    }
}
impl GrammersTransport {
    /// Download an explicit file or document thumbnail selection.
    /// Each admitted read has a 30-second budget, including credential renewal.
    /// Use [`Download::with_deadline`] to bound admission and the whole stream.
    pub fn download(&self, target: Native) -> Result<Download<'_>, TransportError> {
        target.validate(self.bot)?;
        Ok(Download {
            transport: self,
            state: State::new(target),
            controls: Controls::default(),
        })
    }

    pub async fn refresh_reference(
        &self,
        old: &MediaReference,
    ) -> Result<MediaReference, TransportError> {
        if old.bot != self.bot {
            return Err(TransportError::Invalid(
                "reference belongs to another bot".into(),
            ));
        }
        self.references
            .refresh(old, self.reference_source.as_ref())
            .await
    }
}
