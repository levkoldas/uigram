//! Bot-accessible saved-music pages from the published Grammers layer.
use super::{
    GrammersTransport, io, mapping,
    profile_photo::{check_representations, size, video},
};
use crate::{
    event::RawFormat,
    model::{BotId, MediaKind, MediaReference, Peer},
    profile::{
        audio::{self, Audio, NativeAudio, Page, Query, ReadTransport, invalid},
        photo::MAX_INLINE_BYTES,
    },
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use grammers_client::tl::{self, Deserializable, Identifiable};
use std::borrow::Cow;
use tokio_util::sync::CancellationToken;

pub fn request(
    bot: BotId,
    query: &Query,
    owner: tl::enums::InputPeer,
) -> Result<tl::functions::users::GetSavedMusic, TransportError> {
    query.validate(bot, Protocol::Native)?;
    Ok(tl::functions::users::GetSavedMusic {
        id: mapping::input_user(owner, query.user)?,
        offset: query.offset as i32,
        limit: query.limit as i32,
        hash: query.hash.unwrap_or(0),
    })
}

fn check_document(v: &tl::types::Document) -> Result<(), TransportError> {
    if v.id == 0
        || v.dc_id <= 0
        || v.file_reference.len() > MAX_INLINE_BYTES
        || v.date < 0
        || v.size <= 0
        || !audio::valid_mime_type(&v.mime_type)
    {
        return Err(invalid("invalid profile audio document"));
    }
    if v.attributes.len() > 64 {
        return Err(invalid("too many profile audio attributes"));
    }
    check_representations(
        v.thumbs.as_deref().unwrap_or_default(),
        v.video_thumbs.as_deref().unwrap_or_default(),
    )
}

pub(crate) fn audio(bot: BotId, document: &tl::enums::Document) -> Result<Audio, TransportError> {
    match document {
        tl::enums::Document::Empty(v) => Ok(Audio::Unavailable { id: v.id }),
        tl::enums::Document::Document(v) => project_audio(bot, Cow::Borrowed(v)),
    }
}

fn audio_attributes<'a>(
    attributes: impl IntoIterator<Item = Cow<'a, tl::enums::DocumentAttribute>>,
) -> Result<(tl::types::DocumentAttributeAudio, Option<String>), TransportError> {
    use tl::enums::DocumentAttribute::{Audio, Filename};

    let mut audio = None;
    let mut filename = None;
    for attribute in attributes {
        match attribute.as_ref() {
            Audio(v) => {
                if v.duration < 0
                    || !audio::valid_text(v.title.as_deref())
                    || !audio::valid_text(v.performer.as_deref())
                    || v.waveform
                        .as_ref()
                        .is_some_and(|v| v.len() > MAX_INLINE_BYTES)
                {
                    return Err(invalid("invalid profile audio attribute"));
                }
                if v.voice || audio.is_some() {
                    return Err(invalid("ambiguous or voice profile audio"));
                }
                audio = Some(attribute);
            }
            Filename(v) => {
                if !audio::valid_text(Some(&v.file_name)) {
                    return Err(invalid("invalid profile audio attribute"));
                }
                if filename.is_some() {
                    return Err(invalid("duplicate profile audio filename"));
                }
                filename = Some(attribute);
            }
            _ => {}
        }
    }
    let Some(Audio(audio)) = audio.map(Cow::into_owned) else {
        return Err(invalid("profile music lacks an audio attribute"));
    };
    let filename = filename.map(|attribute| {
        let Filename(v) = attribute.into_owned() else {
            unreachable!("matched a filename attribute");
        };
        v.file_name
    });
    Ok((audio, filename))
}

fn project_audio(bot: BotId, v: Cow<'_, tl::types::Document>) -> Result<Audio, TransportError> {
    check_document(&v)?;
    let (id, access_hash, dc_id, date, bytes) = (v.id, v.access_hash, v.dc_id, v.date, v.size);
    let thumbnails = v
        .thumbs
        .as_ref()
        .map(|v| v.iter().map(size).collect())
        .transpose()?;
    let video_thumbnails = v
        .video_thumbs
        .as_ref()
        .map(|v| v.iter().map(video).collect())
        .transpose()?;
    let (file_reference, mime_type, (a, filename)) = match v {
        Cow::Borrowed(v) => {
            let attributes = audio_attributes(v.attributes.iter().map(Cow::Borrowed))?;
            (
                Bytes::copy_from_slice(&v.file_reference),
                v.mime_type.clone(),
                attributes,
            )
        }
        Cow::Owned(v) => (
            Bytes::from(v.file_reference),
            v.mime_type,
            audio_attributes(v.attributes.into_iter().map(Cow::Owned))?,
        ),
    };
    Ok(Audio::Native(NativeAudio {
        reference: MediaReference {
            bot,
            kind: MediaKind::Audio,
            id,
            access_hash,
            file_reference,
            dc_id,
            photo_size: None,
            origin: None,
        },
        date: date as u64,
        bytes: bytes as u64,
        mime_type,
        duration: a.duration as u32,
        title: a.title,
        performer: a.performer,
        filename,
        waveform: a.waveform.map(Bytes::from),
        thumbnails,
        video_thumbnails,
    }))
}

fn response_limit() -> TransportError {
    invalid("native profile audio response exceeds resource bound")
}

/// Project and retain the complete boxed native saved-music reply.
pub fn response(query: &Query, bytes: Bytes) -> Result<Page, TransportError> {
    query.validate(query.bot, Protocol::Native)?;
    if bytes.len() > audio::MAX_RESPONSE_BYTES {
        return Err(response_limit());
    }
    let malformed = || invalid("malformed or noncanonical native profile audio response");
    let mut cursor = tl::Cursor::from_slice(&bytes);
    let tag = u32::deserialize(&mut cursor).map_err(|_| malformed())?;
    if !matches!(
        tag,
        tl::types::users::SavedMusic::CONSTRUCTOR_ID
            | tl::types::users::SavedMusicNotModified::CONSTRUCTOR_ID
    ) {
        return Err(malformed());
    }
    let total = u32::try_from(i32::deserialize(&mut cursor).map_err(|_| malformed())?)
        .map_err(|_| invalid("negative audio count"))?;
    let count = if tag == tl::types::users::SavedMusic::CONSTRUCTOR_ID {
        Some(io::boxed_vector_count(&mut cursor).ok_or_else(malformed)?)
    } else {
        None
    };
    if !query.accepts_rows(total, count) {
        return Err(invalid("invalid profile audio page contents"));
    }
    let audios = if let Some(count) = count {
        // Even documentEmpty needs its constructor and a signed long ID.
        if count > (bytes.len() - cursor.pos()) / 12 {
            return Err(malformed());
        }
        let mut audios = Vec::with_capacity(count);
        for _ in 0..count {
            let document =
                io::decode_canonical_row(&bytes, &mut cursor).map_err(|_| malformed())?;
            audios.push(match document {
                tl::enums::Document::Empty(v) => Audio::Unavailable { id: v.id },
                tl::enums::Document::Document(v) => project_audio(query.bot, Cow::Owned(v))?,
            });
        }
        Some(audios)
    } else {
        None
    };
    if cursor.pos() != bytes.len() {
        return Err(malformed());
    }
    let page = Page {
        query: query.clone(),
        total,
        audios,
        raw: RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    };
    page.validate()?;
    Ok(page)
}

#[async_trait::async_trait]
impl ReadTransport for GrammersTransport {
    async fn profile_audios(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Page, TransportError> {
        query.validate(self.bot, Protocol::Native)?;
        let _permit = io::read(
            async {
                self.permits
                    .acquire()
                    .await
                    .map_err(|_| invalid("adapter closed"))
            },
            cancel,
        )
        .await?;
        let owner = io::resolve(self.resolver.as_ref(), Peer::User(query.user.0), cancel).await?;
        let request = request(self.bot, query, owner)?;
        let bytes = io::read(
            io::invoke_wire::<{ audio::MAX_RESPONSE_BYTES }, _>(&self.client, &request, None),
            cancel,
        )
        .await
        .map_err(audio::read_error)?
        .ok_or_else(response_limit)?;
        response(query, bytes)
    }
}
