//! Native business stories through published Grammers types.
use crate::{
    business::Account,
    event::RawFormat,
    model::{BotId, Peer},
    operation::Transport,
    reaction::{CustomEmojiId, Reaction},
    receipt::Protocol,
    story::{self, Action, Area, AreaKind, Command, Content, Outcome, Privacy, invalid, uncertain},
    telegram::{GrammersTransport, business, io, mapping},
    transport::{RawResponse, TransportError},
};
use grammers_client::{InvocationError, tl};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub fn authorize(
    account: &Account,
    connection: &tl::types::BotBusinessConnection,
) -> Result<(), TransportError> {
    account.validate(Protocol::Native)?;
    business::validate(connection)?;
    if connection.connection_id != account.connection.as_str()
        || connection.user_id != account.owner.0
    {
        return Err(invalid("story connection belongs to another account"));
    }
    let allowed = connection.rights.as_ref().is_some_and(|rights| {
        let tl::enums::BusinessBotRights::Rights(rights) = rights;
        rights.manage_stories
    });
    if connection.disabled || !allowed {
        return Err(TransportError::Forbidden(
            "business story management is not permitted".into(),
        ));
    }
    Ok(())
}
pub fn area(value: &Area) -> Result<tl::enums::MediaArea, TransportError> {
    value.validate(Protocol::Native)?;
    let p = &value.position;
    let coordinates = tl::types::MediaAreaCoordinates {
        x: p.x_percentage,
        y: p.y_percentage,
        w: p.width_percentage,
        h: p.height_percentage,
        rotation: p.rotation_angle,
        radius: Some(p.corner_radius_percentage),
    }
    .into();
    Ok(match &value.kind {
        AreaKind::Location {
            latitude,
            longitude,
            address,
        } => tl::types::MediaAreaGeoPoint {
            coordinates,
            geo: tl::types::GeoPoint {
                long: *longitude,
                lat: *latitude,
                access_hash: 0,
                accuracy_radius: None,
            }
            .into(),
            address: address.as_ref().map(|a| {
                tl::types::GeoPointAddress {
                    country_iso2: a.country_code.clone(),
                    state: a.state.clone(),
                    city: a.city.clone(),
                    street: a.street.clone(),
                }
                .into()
            }),
        }
        .into(),
        AreaKind::SuggestedReaction {
            reaction,
            is_dark,
            is_flipped,
        } => {
            let reaction = match reaction {
                Reaction::Emoji(emoji) => tl::types::ReactionEmoji {
                    emoticon: emoji.clone(),
                }
                .into(),
                Reaction::CustomEmoji(CustomEmojiId::Mtproto(id)) => {
                    tl::types::ReactionCustomEmoji { document_id: *id }.into()
                }
                _ => return Err(invalid("invalid native story reaction")),
            };
            tl::types::MediaAreaSuggestedReaction {
                coordinates,
                reaction,
                dark: *is_dark,
                flipped: *is_flipped,
            }
            .into()
        }
        AreaKind::Link { url } => tl::types::MediaAreaUrl {
            coordinates,
            url: url.clone(),
        }
        .into(),
        AreaKind::Weather {
            temperature,
            emoji,
            background_color,
        } => tl::types::MediaAreaWeather {
            coordinates,
            temperature_c: *temperature,
            emoji: emoji.clone(),
            color: *background_color as i32,
        }
        .into(),
        AreaKind::UniqueGift { name } => tl::types::MediaAreaStarGift {
            coordinates,
            slug: name.clone(),
        }
        .into(),
    })
}
/// Map a fresh uploaded file; reusable document/photo references are not substituted.
pub fn media(
    content: &Content,
    file: tl::enums::InputFile,
) -> Result<tl::enums::InputMedia, TransportError> {
    content.validate(Protocol::Native)?;
    if !fresh_file(&file) {
        return Err(invalid("story media requires a fresh uploaded file"));
    }
    Ok(uploaded_media(content, file))
}

fn fresh_file(file: &tl::enums::InputFile) -> bool {
    match file {
        tl::enums::InputFile::File(v) => v.id != 0 && v.parts > 0,
        tl::enums::InputFile::Big(v) => v.id != 0 && v.parts > 0,
        _ => false,
    }
}

fn uploaded_media(content: &Content, file: tl::enums::InputFile) -> tl::enums::InputMedia {
    match content {
        Content::Photo { .. } => tl::types::InputMediaUploadedPhoto {
            spoiler: false,
            live_photo: false,
            file,
            stickers: None,
            ttl_seconds: None,
            video: None,
        }
        .into(),
        Content::Video {
            duration,
            cover_frame_timestamp,
            is_animation,
            ..
        } => tl::types::InputMediaUploadedDocument {
            nosound_video: *is_animation,
            force_file: false,
            spoiler: false,
            file,
            thumb: None,
            mime_type: "video/mp4".into(),
            attributes: vec![
                tl::types::DocumentAttributeVideo {
                    round_message: false,
                    supports_streaming: true,
                    nosound: *is_animation,
                    duration: duration.unwrap_or(0.0),
                    w: 720,
                    h: 1280,
                    preload_prefix_size: None,
                    video_start_ts: *cover_frame_timestamp,
                    video_codec: None,
                }
                .into(),
                tl::types::DocumentAttributeFilename {
                    file_name: content.source().filename().into(),
                }
                .into(),
            ],
            stickers: None,
            video_cover: None,
            video_timestamp: None,
            ttl_seconds: None,
        }
        .into(),
    }
}
/// Preserve exclusion-before-inclusion ordering and bind every resolved user
/// to the corresponding ID in the caller's durable visibility selection.
pub fn privacy(
    value: &Privacy,
    peers: Vec<tl::enums::InputPeer>,
) -> Result<Vec<tl::enums::InputPrivacyRule>, TransportError> {
    value.validate()?;
    privacy_rules(value, peers)
}

fn privacy_rules(
    value: &Privacy,
    peers: Vec<tl::enums::InputPeer>,
) -> Result<Vec<tl::enums::InputPrivacyRule>, TransportError> {
    if peers.len() != value.users().len() {
        return Err(invalid("story privacy user count differs"));
    }
    let users = peers
        .into_iter()
        .zip(value.users())
        .map(|(peer, user)| mapping::input_user(peer, *user))
        .collect::<Result<Vec<_>, _>>()?;
    let inclusion = match value {
        Privacy::Everyone { .. } => tl::enums::InputPrivacyRule::InputPrivacyValueAllowAll,
        Privacy::Contacts { .. } => tl::enums::InputPrivacyRule::InputPrivacyValueAllowContacts,
        Privacy::CloseFriends => tl::enums::InputPrivacyRule::InputPrivacyValueAllowCloseFriends,
        Privacy::SelectedUsers { .. } => {
            return Ok(vec![
                tl::types::InputPrivacyValueAllowUsers { users }.into(),
            ]);
        }
    };
    if users.is_empty() {
        Ok(vec![inclusion])
    } else {
        Ok(vec![
            tl::types::InputPrivacyValueDisallowUsers { users }.into(),
            inclusion,
        ])
    }
}

pub struct Resolved {
    pub connection: Arc<tl::types::BotBusinessConnection>,
    pub peer: tl::enums::InputPeer,
    pub from: Option<(Arc<tl::types::BotBusinessConnection>, tl::enums::InputPeer)>,
    pub media: Option<tl::enums::InputMedia>,
    pub entities: Vec<tl::enums::MessageEntity>,
    pub privacy_users: Vec<tl::enums::InputPeer>,
}
pub enum Request {
    Post(tl::functions::stories::SendStory),
    Edit(tl::functions::stories::EditStory),
    Delete {
        dc: i32,
        request: tl::functions::InvokeWithBusinessConnection<tl::functions::stories::DeleteStories>,
    },
}
pub fn request(
    bot: BotId,
    command: &Command,
    resolved: Resolved,
) -> Result<Request, TransportError> {
    command.validate(bot, Protocol::Native)?;
    request_validated(command, resolved)
}

fn request_validated(command: &Command, resolved: Resolved) -> Result<Request, TransportError> {
    command.validate_at(crate::text::unix_now())?;
    authorize(&command.account, &resolved.connection)?;
    if !mapping::matches_peer(&resolved.peer, Peer::User(command.account.owner.0)) {
        return Err(invalid("resolved another story owner"));
    }
    let privacy_rules = match command.native.as_ref().and_then(|o| o.privacy.as_ref()) {
        Some(value) => Some(privacy_rules(value, resolved.privacy_users)?),
        None if resolved.privacy_users.is_empty() => None,
        None => return Err(invalid("unexpected story privacy users")),
    };
    let (caption, entities, areas, media) = if let Some(definition) = command.action.definition() {
        if resolved.entities.len() != definition.caption.entities.len() {
            return Err(invalid("resolved story entity count differs"));
        }
        let media = resolved
            .media
            .ok_or_else(|| invalid("story media was not prepared"))?;
        let file = match (&definition.content, &media) {
            (Content::Photo { .. }, tl::enums::InputMedia::UploadedPhoto(v)) => &v.file,
            (Content::Video { .. }, tl::enums::InputMedia::UploadedDocument(v)) => &v.file,
            _ => return Err(invalid("prepared media does not match the story kind")),
        };
        if !fresh_file(file) {
            return Err(invalid("story media requires a fresh uploaded file"));
        }
        (
            Some(definition.caption.plain.clone()),
            Some(resolved.entities),
            Some(
                definition
                    .areas
                    .iter()
                    .map(area)
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            Some(media),
        )
    } else {
        if resolved.media.is_some() || !resolved.entities.is_empty() {
            return Err(invalid("unexpected story media or entities"));
        }
        (None, None, None, None)
    };
    let from = match (&command.action, resolved.from) {
        (Action::Repost { from, .. }, Some((connection, peer))) => {
            authorize(from, &connection)?;
            if !mapping::matches_peer(&peer, Peer::User(from.owner.0)) {
                return Err(invalid("resolved another repost source"));
            }
            Some(peer)
        }
        (Action::Repost { .. }, None) => return Err(invalid("repost source was not resolved")),
        (_, None) => None,
        _ => return Err(invalid("unexpected repost source")),
    };
    Ok(match &command.action {
        Action::Post { publication, .. } | Action::Repost { publication, .. } => {
            Request::Post(tl::functions::stories::SendStory {
                pinned: publication.post_to_chat_page,
                noforwards: publication.protect_content,
                fwd_modified: false,
                peer: resolved.peer,
                media: media.unwrap_or(tl::enums::InputMedia::Empty),
                media_areas: areas,
                caption,
                entities,
                privacy_rules: privacy_rules.unwrap_or_else(|| {
                    vec![tl::enums::InputPrivacyRule::InputPrivacyValueAllowAll]
                }),
                random_id: command.random_id(),
                period: Some(publication.lifetime.seconds()),
                fwd_from_id: from,
                fwd_from_story: match command.action {
                    Action::Repost { id, .. } => Some(id),
                    _ => None,
                },
                albums: command
                    .native
                    .as_ref()
                    .and_then(|o| (!o.albums.is_empty()).then(|| o.albums.clone())),
                music: command
                    .native
                    .as_ref()
                    .and_then(|o| o.music.as_ref())
                    .map(|m| {
                        tl::types::InputDocument {
                            id: m.reference.id,
                            access_hash: m.reference.access_hash,
                            file_reference: m.reference.file_reference.to_vec(),
                        }
                        .into()
                    }),
            })
        }
        Action::Edit { id, .. } => Request::Edit(tl::functions::stories::EditStory {
            peer: resolved.peer,
            id: *id,
            media,
            media_areas: areas,
            caption,
            entities,
            privacy_rules,
            music: None,
        }),
        Action::Delete { id } => Request::Delete {
            dc: resolved.connection.dc_id,
            request: tl::functions::InvokeWithBusinessConnection {
                connection_id: resolved.connection.connection_id.clone(),
                query: tl::functions::stories::DeleteStories {
                    peer: resolved.peer,
                    id: vec![*id],
                },
            },
        },
    })
}
fn confirmed(command: &Command, id: i32, bytes: bytes::Bytes) -> Outcome {
    Outcome::confirmed(
        command,
        id,
        RawResponse {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    )
}

// The live path retains the original evidence. For deletion, comparison
// against the only valid boxed vector checks canonical encoding and identity.
fn wire_response(command: &Command, bytes: bytes::Bytes) -> Result<Outcome, TransportError> {
    let id = if let Action::Delete { id } = command.action {
        if bytes.as_ref() != story::native_deleted_bytes(id) {
            return Err(uncertain());
        }
        id
    } else {
        decode_publication_id(command, &bytes)?
    };
    Ok(confirmed(command, id, bytes))
}

/// Confirm a post from its random-ID mapping or an edit from a complete
/// echo of the target. Matching echoes must not contradict that evidence.
/// This typed utility encodes the supplied updates; live calls retain wire evidence.
pub fn published_response(
    command: &Command,
    updates: &tl::enums::Updates,
) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    if matches!(command.action, Action::Delete { .. }) {
        return Err(invalid("publication response for story deletion"));
    }
    let id = published_id(command, updates)?;
    let bytes = io::encoded(updates, story::MAX_RESPONSE_BYTES).map_err(|_| uncertain())?;
    Ok(confirmed(command, id, bytes))
}

fn published_id(command: &Command, updates: &tl::enums::Updates) -> Result<i32, TransportError> {
    let updates = super::updates_ref(updates);
    let id = if let Action::Edit { id, .. } = &command.action {
        *id
    } else {
        // The matching updateStoryID is the documented sendStory acknowledgement.
        let mut mapped = None;
        let random_id = command.random_id();
        for update in updates {
            if let tl::enums::Update::StoryId(v) = update
                && v.random_id == random_id
                && (v.id <= 0 || mapped.replace(v.id).is_some_and(|id| id != v.id))
            {
                return Err(uncertain());
            }
        }
        mapped.ok_or_else(uncertain)?
    };
    let owner = Peer::User(command.account.owner.0);
    let mut evidence = StoryEvidence::default();
    for update in updates {
        if let tl::enums::Update::Story(v) = update
            && v.story.id() == id
            && super::updates::peer(&v.peer) == owner
        {
            match &v.story {
                tl::enums::StoryItem::Deleted(_) => return Err(uncertain()),
                // A skipped story says nothing about the submitted content.
                tl::enums::StoryItem::Skipped(_) => {}
                tl::enums::StoryItem::Item(story) => evidence.observe(&command.action, story)?,
            }
        }
    }
    if matches!(command.action, Action::Edit { .. }) && !evidence.full {
        return Err(uncertain());
    }
    Ok(id)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MediaClass {
    Photo,
    Document,
}

// Compare publication evidence, not changing views, access metadata, etc.
// A minimal echo may contribute facts but cannot replace a full edit echo.
#[derive(Default)]
struct StoryEvidence<'a> {
    full: bool,
    caption: Option<&'a str>,
    protected: Option<bool>,
    media_class: Option<MediaClass>,
    media_id: Option<i64>,
    origin_peer: Option<Peer>,
    origin_id: Option<i32>,
}

impl<'a> StoryEvidence<'a> {
    fn observe(
        &mut self,
        action: &Action,
        story: &'a tl::types::StoryItem,
    ) -> Result<(), TransportError> {
        let full = !story.min;
        let caption = story.caption.as_deref().or(full.then_some(""));
        let protected = (full || story.noforwards).then_some(story.noforwards);
        match action {
            Action::Post { .. } if story.fwd_from.is_some() => return Err(uncertain()),
            Action::Repost { .. } if full && story.fwd_from.is_none() => return Err(uncertain()),
            _ => {}
        }
        if let Action::Post { publication, .. } | Action::Repost { publication, .. } = action
            && publication.protect_content
            && protected == Some(false)
        {
            return Err(uncertain());
        }
        if let Some(tl::enums::StoryFwdHeader::Header(origin)) = &story.fwd_from {
            // This identifies the original poster, not necessarily the immediate source.
            // A hidden original supplies a name instead of a peer.
            let peer = origin.from.as_ref().map(super::updates::peer);
            if peer.is_some_and(|p| p.bare_id() <= 0 || matches!(p, Peer::Group(_)))
                || origin.story_id.is_some_and(|id| id <= 0)
            {
                return Err(uncertain());
            }
            agree(&mut self.origin_peer, peer)?;
            agree(&mut self.origin_id, origin.story_id)?;
        }
        let definition = action.definition();
        let expected = definition.map(|v| match &v.content {
            Content::Photo { .. } => MediaClass::Photo,
            Content::Video { .. } => MediaClass::Document,
        });
        let (class, media_id, complete) = match &story.media {
            tl::enums::MessageMedia::Photo(v) => (
                Some(MediaClass::Photo),
                v.photo.as_ref().map(tl::enums::Photo::id),
                matches!(&v.photo, Some(tl::enums::Photo::Photo(_))),
            ),
            tl::enums::MessageMedia::Document(v) => (
                Some(MediaClass::Document),
                v.document.as_ref().map(tl::enums::Document::id),
                full && expected == Some(MediaClass::Document)
                    && matches!(&v.document, Some(tl::enums::Document::Document(doc))
                        if doc.attributes.iter().any(|attr|
                            matches!(attr, tl::enums::DocumentAttribute::Video(_)))),
            ),
            _ => (None, None, false),
        };
        let media_id = media_id.filter(|id| *id != 0);
        if let Some(definition) = definition {
            let omitted = matches!(
                &story.media,
                tl::enums::MessageMedia::Empty | tl::enums::MessageMedia::Unsupported
            );
            if caption.is_some_and(|v| v != definition.caption.plain)
                || (class != expected && (full || !omitted))
                || (full && (!complete || media_id.is_none()))
            {
                return Err(uncertain());
            }
        } else {
            agree(&mut self.caption, caption)?;
            agree(&mut self.media_class, class)?;
        }
        agree(&mut self.protected, protected)?;
        agree(&mut self.media_id, media_id)?;
        self.full |= full;
        Ok(())
    }
}

fn agree<T: Copy + PartialEq>(
    evidence: &mut Option<T>,
    observed: Option<T>,
) -> Result<(), TransportError> {
    if let Some(value) = observed
        && evidence.replace(value).is_some_and(|old| old != value)
    {
        return Err(uncertain());
    }
    Ok(())
}

/// Confirm a typed deletion result and encode its canonical one-ID vector.
pub fn deleted_response(command: &Command, deleted: &[i32]) -> Result<Outcome, TransportError> {
    command.validate(command.bot, Protocol::Native)?;
    let Action::Delete { id } = command.action else {
        return Err(invalid("deletion response for story publication"));
    };
    if deleted != [id] {
        return Err(uncertain());
    }
    Ok(confirmed(
        command,
        id,
        bytes::Bytes::copy_from_slice(&story::native_deleted_bytes(id)),
    ))
}

pub(crate) fn decode_publication_id(
    command: &Command,
    bytes: &[u8],
) -> Result<i32, TransportError> {
    published_id(
        command,
        &io::decode_canonical(bytes).map_err(|_| uncertain())?,
    )
}
fn preparation_error(error: TransportError) -> TransportError {
    match io::read_error(error) {
        TransportError::NotFound | TransportError::NotModified => {
            invalid("story preparation returned no usable data")
        }
        other => other,
    }
}

fn edit_error(error: InvocationError) -> TransportError {
    // The global mapper also recognizes MESSAGE_NOT_MODIFIED. That response
    // cannot confirm a story edit, nor can a malformed story RPC rejection.
    let unchanged_story = matches!(
        &error,
        InvocationError::Rpc(rpc)
            if rpc.code == 400 && rpc.name == "STORY_NOT_MODIFIED" && rpc.value.is_none()
    );
    match super::map_error(error) {
        TransportError::NotModified if !unchanged_story => uncertain(),
        other => other,
    }
}

async fn execute(
    inner: &GrammersTransport,
    command: &Command,
    cancel: &CancellationToken,
    #[cfg(feature = "assets")] assets: Option<&crate::assets::Assets>,
) -> Result<Outcome, TransportError> {
    command.validate(inner.bot, Protocol::Native)?;
    command.validate_at(crate::text::unix_now())?;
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
    // A connection lookup, upload or asset read can be retried before publication.
    let (resolved, _prepared) = io::read(
        async {
            let connection = inner
                .business
                .get(command.account.connection.as_str())
                .await?;
            authorize(&command.account, &connection)?;
            let peer = inner
                .resolver
                .resolve(Peer::User(command.account.owner.0))
                .await?;
            if !mapping::matches_peer(&peer, Peer::User(command.account.owner.0)) {
                return Err(invalid("resolved another story owner"));
            }
            let from = if let Action::Repost { from, .. } = &command.action {
                let connection = inner.business.get(from.connection.as_str()).await?;
                authorize(from, &connection)?;
                let peer = inner.resolver.resolve(Peer::User(from.owner.0)).await?;
                if !mapping::matches_peer(&peer, Peer::User(from.owner.0)) {
                    return Err(invalid("resolved another repost source"));
                }
                Some((connection, peer))
            } else {
                None
            };
            let privacy_users = match command.native.as_ref().and_then(|o| o.privacy.as_ref()) {
                Some(value) => {
                    let users = value.users();
                    let mut peers = Vec::with_capacity(users.len());
                    for user in users {
                        let expected = Peer::User(user.0);
                        let peer = inner.resolver.resolve(expected).await?;
                        if !mapping::matches_peer(&peer, expected) {
                            return Err(invalid("resolved another story privacy user"));
                        }
                        peers.push(peer);
                    }
                    peers
                }
                None => Vec::new(),
            };
            let mut prepared = None;
            let (media, entities) = if let Some(definition) = command.action.definition() {
                let entities = inner.entities(&definition.caption).await?;
                let source = crate::asset::upload::prepare(
                    definition.content.source(),
                    #[cfg(feature = "assets")]
                    assets,
                )
                .await?;
                let file = inner
                    .fresh_file(
                        &source.source,
                        None,
                        definition.content.max_bytes(Protocol::Native),
                        "story",
                        &mut progress,
                    )
                    .await?;
                prepared = Some(source);
                (Some(uploaded_media(&definition.content, file)), entities)
            } else {
                (None, vec![])
            };
            // Re-read observed rights after potentially slow uploads and peer lookups.
            let connection = inner
                .business
                .get(command.account.connection.as_str())
                .await?;
            let from = if let (Action::Repost { from: account, .. }, Some((_, peer))) =
                (&command.action, from)
            {
                Some((inner.business.get(account.connection.as_str()).await?, peer))
            } else {
                None
            };
            Ok((
                Resolved {
                    connection,
                    peer,
                    from,
                    media,
                    entities,
                    privacy_users,
                },
                prepared,
            ))
        },
        cancel,
    )
    .await
    .map_err(preparation_error)?;
    let request = request_validated(command, resolved)?;
    let response = match request {
        Request::Post(request) => {
            io::mutate(
                io::invoke_wire::<{ story::MAX_RESPONSE_BYTES }, _>(&inner.client, &request, None),
                cancel,
            )
            .await
        }
        Request::Edit(request) => {
            io::mutate(
                io::invoke_wire_with_error::<{ story::MAX_RESPONSE_BYTES }, _>(
                    &inner.client,
                    &request,
                    None,
                    edit_error,
                ),
                cancel,
            )
            .await
        }
        Request::Delete { dc, request } => {
            io::mutate(
                io::invoke_wire::<{ story::NATIVE_DELETED_BYTES }, _>(
                    &inner.client,
                    &request,
                    Some(dc),
                ),
                cancel,
            )
            .await
        }
    };
    let outcome = match response {
        Ok(bytes) => wire_response(command, bytes.ok_or_else(uncertain)?)?,
        Err(TransportError::NotModified) if matches!(command.action, Action::Edit { .. }) => {
            story::unchanged(command)?
        }
        Err(error) => return Err(error),
    };
    progress.succeeded();
    Ok(outcome)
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
