//! Profile uploads and removals follow different native routing contracts.
use super::{GrammersTransport, business, business_control, io, mapping};
use crate::{
    asset,
    business::{
        control::{self, Right},
        photo::{self, Action, ArtworkContent, Command, Outcome, Photo, invalid, uncertain},
    },
    event::RawFormat,
    model::{BotId, Peer},
    operation::Transport,
    reaction::CustomEmojiId,
    receipt::Protocol,
    transfer::upload::Batch,
    transport::{RawResponse, TransportError},
};
use grammers_client::tl;
use tokio_util::sync::CancellationToken;

pub enum Request {
    /// TDLib uploads on the ordinary connection with the managed owner in `bot`.
    Set(tl::functions::photos::UploadProfilePhoto),
    Remove {
        dc: i32,
        query:
            tl::functions::InvokeWithBusinessConnection<tl::functions::photos::UpdateProfilePhoto>,
    },
}
pub fn request(
    bot: BotId,
    command: &Command,
    connection: &tl::types::BotBusinessConnection,
    owner: Option<tl::enums::InputPeer>,
    file: Option<tl::enums::InputFile>,
) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::Native)?;
    business_control::authorize(&command.account, Right::ProfilePhoto, connection)?;
    match &command.action {
        Action::Set(photo) => {
            let owner = mapping::input_user(
                owner.ok_or_else(|| invalid("profile upload requires its resolved owner"))?,
                command.account.owner,
            )?;
            let file = file.ok_or_else(|| invalid("profile photo requires a fresh upload"))?;
            let (id, parts, name) = match &file {
                tl::enums::InputFile::File(f) => (f.id, f.parts, &f.name),
                tl::enums::InputFile::Big(f) => (f.id, f.parts, &f.name),
                tl::enums::InputFile::StoryDocument(_) => {
                    return Err(invalid("profile photo cannot reuse a story document"));
                }
            };
            if id == 0 || parts <= 0 {
                return Err(invalid("invalid profile upload identity"));
            }
            asset::validate_filename(name).map_err(invalid)?;
            let (image, video, frame) = match photo {
                Photo::Static { .. } => (Some(file), None, None),
                Photo::Animated {
                    main_frame_timestamp,
                    ..
                } => (None, Some(file), *main_frame_timestamp),
            };
            Ok(Request::Set(tl::functions::photos::UploadProfilePhoto {
                fallback: command.public,
                bot: Some(owner),
                file: image,
                video,
                video_start_ts: frame,
                video_emoji_markup: None,
            }))
        }
        Action::SetArtwork(artwork) => {
            if file.is_some() {
                return Err(invalid("profile artwork cannot carry an uploaded file"));
            }
            let owner = mapping::input_user(
                owner.ok_or_else(|| invalid("profile artwork requires its resolved owner"))?,
                command.account.owner,
            )?;
            // Validation above ensures that RGB24 colors fit TL's signed int.
            let background_colors = artwork
                .background_colors
                .iter()
                .map(|c| *c as i32)
                .collect();
            let markup = match &artwork.content {
                ArtworkContent::CustomEmoji(CustomEmojiId::Mtproto(id)) => {
                    tl::types::VideoSizeEmojiMarkup {
                        emoji_id: *id,
                        background_colors,
                    }
                    .into()
                }
                ArtworkContent::Sticker { set, document_id } => tl::types::VideoSizeStickerMarkup {
                    stickerset: super::sticker::set_id(set)?,
                    sticker_id: *document_id,
                    background_colors,
                }
                .into(),
                _ => return Err(invalid("native profile artwork identity required")),
            };
            Ok(Request::Set(tl::functions::photos::UploadProfilePhoto {
                fallback: command.public,
                bot: Some(owner),
                file: None,
                video: None,
                video_start_ts: artwork.main_frame_timestamp,
                video_emoji_markup: Some(markup),
            }))
        }
        Action::Remove => {
            if owner.is_some() || file.is_some() {
                return Err(invalid("photo removal cannot carry a replacement"));
            }
            Ok(Request::Remove {
                dc: connection.dc_id,
                query: tl::functions::InvokeWithBusinessConnection {
                    connection_id: command.account.connection.as_str().into(),
                    query: tl::functions::photos::UpdateProfilePhoto {
                        fallback: command.public,
                        bot: None,
                        id: tl::enums::InputPhoto::Empty,
                    },
                },
            })
        }
    }
}
fn validate_photo(
    command: &Command,
    value: &tl::enums::photos::Photo,
) -> Result<(), TransportError> {
    let tl::enums::photos::Photo::Photo(body) = value;
    let valid_photo = match &body.photo {
        tl::enums::Photo::Photo(p) => p.id != 0 && p.dc_id > 0 && p.date >= 0,
        tl::enums::Photo::Empty(_) => matches!(command.action, Action::Remove),
    };
    // This vector is ancillary cache data, not a photo-owner field. TDLib reloads
    // omitted owner data. Correlation is with the already owner-bound RPC request.
    let valid_users = body.users.iter().all(|u| match u {
        tl::enums::User::User(u) => u.id > 0 && (u.id != command.account.owner.0 || !u.deleted),
        tl::enums::User::Empty(u) => u.id > 0,
    });
    if !valid_photo || !valid_users {
        return Err(uncertain());
    }
    Ok(())
}

pub(crate) fn validate_acknowledgement(
    command: &Command,
    bytes: &[u8],
) -> Result<(), TransportError> {
    if bytes.len() > photo::MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    let value = io::decode_canonical(bytes).map_err(|_| uncertain())?;
    validate_photo(command, &value)
}

/// Check the complete boxed `photos.photo` acknowledgement and retain its original bytes.
pub fn response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    validate_acknowledgement(command, &bytes)?;
    let raw = RawResponse {
        format: RawFormat::Mtproto {
            layer: tl::LAYER as u32,
        },
        bytes,
    };
    Ok(Outcome {
        command: command.clone(),
        raw,
    })
}

struct Prepared<'a> {
    request: Request,
    connection: business::Snapshot,
    _source: Option<asset::upload::Prepared<'a>>,
}
async fn prepare<'a>(
    transport: &GrammersTransport,
    command: &Command,
    progress: &mut Batch,
    #[cfg(feature = "assets")] assets: Option<&'a crate::assets::Assets>,
) -> Result<Prepared<'a>, TransportError> {
    let connection_id = command.account.connection.as_str();
    let connection = transport.business.get(connection_id).await?;
    business_control::authorize(&command.account, Right::ProfilePhoto, &connection)?;
    let mut prepared = None;
    let mut owner = None;
    let mut file = None;
    if matches!(command.action, Action::Set(_) | Action::SetArtwork(_)) {
        let peer = transport
            .resolver
            .resolve(Peer::User(command.account.owner.0))
            .await?;
        mapping::input_user(peer.clone(), command.account.owner)?;
        owner = Some(peer);
    }
    if let Some(photo) = command.action.photo() {
        let source = asset::upload::prepare(
            photo.source(),
            #[cfg(feature = "assets")]
            assets,
        )
        .await?;
        let current = transport.business.get(connection_id).await?;
        business_control::authorize(&command.account, Right::ProfilePhoto, &current)?;
        file = Some(
            transport
                .fresh_file(
                    &source.source,
                    Some(photo.source().filename()),
                    photo.max_bytes(),
                    "profile_photo",
                    progress,
                )
                .await?,
        );
        prepared = Some(source);
    }
    let current = transport.business.get(connection_id).await?;
    Ok(Prepared {
        request: request(command.bot, command, &current, owner, file)?,
        connection: current,
        _source: prepared,
    })
}
async fn execute(
    inner: &GrammersTransport,
    command: &Command,
    cancel: &CancellationToken,
    #[cfg(feature = "assets")] assets: Option<&crate::assets::Assets>,
) -> Result<Outcome, TransportError> {
    command.validate(inner.bot, Protocol::Native)?;
    let _permit = io::read(
        async {
            inner
                .permits
                .acquire()
                .await
                .map_err(|_| invalid("adapter closed"))
        },
        cancel,
    )
    .await?;
    let mut progress = inner.upload_batch(Some(command.id));
    let prepared = io::read(
        prepare(
            inner,
            command,
            &mut progress,
            #[cfg(feature = "assets")]
            assets,
        ),
        cancel,
    )
    .await
    .map_err(control::read_error)?;
    let bytes = io::mutate(
        async {
            match &prepared.request {
                Request::Set(query) => {
                    io::invoke_wire::<{ photo::MAX_RESPONSE_BYTES }, _>(&inner.client, query, None)
                        .await
                }
                Request::Remove { dc, query } => {
                    io::invoke_wire_with_error::<{ photo::MAX_RESPONSE_BYTES }, _>(
                        &inner.client,
                        query,
                        Some(*dc),
                        |error| inner.business.dispatch_error(&prepared.connection, error),
                    )
                    .await
                }
            }
        },
        cancel,
    )
    .await?
    .ok_or_else(uncertain)?;
    let result = response(command, bytes)?;
    progress.succeeded();
    Ok(result)
}
pub struct Adapter {
    inner: std::sync::Arc<GrammersTransport>,
    #[cfg(feature = "assets")]
    assets: Option<std::sync::Arc<crate::assets::Assets>>,
}
impl Adapter {
    pub fn new(inner: std::sync::Arc<GrammersTransport>) -> Self {
        Self {
            inner,
            #[cfg(feature = "assets")]
            assets: None,
        }
    }
    #[cfg(feature = "assets")]
    pub fn with_assets(mut self, assets: std::sync::Arc<crate::assets::Assets>) -> Self {
        self.assets = Some(assets);
        self
    }
}
#[async_trait::async_trait]
impl Transport<Command> for Adapter {
    fn bot(&self) -> BotId {
        self.inner.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        execute(
            &self.inner,
            command,
            cancel,
            #[cfg(feature = "assets")]
            self.assets.as_deref(),
        )
        .await
    }
}
#[async_trait::async_trait]
impl Transport<Command> for GrammersTransport {
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        execute(
            self,
            command,
            cancel,
            #[cfg(feature = "assets")]
            None,
        )
        .await
    }
}
