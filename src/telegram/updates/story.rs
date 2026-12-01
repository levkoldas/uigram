use super::{peer, text::text};
use crate::{
    event::{Event, RawFormat, RawUpdate},
    model::{Target, UserId},
    story::{Details, Forward, MAX_RESPONSE_BYTES, MediaKind, Reference, Shared, State, Update},
};
use grammers_client::tl::{self, Identifiable};

pub(super) fn update(
    update: &tl::enums::Update,
) -> Option<(Option<Target>, Option<UserId>, Event)> {
    let tl::enums::Update::Story(value) = update else {
        return None;
    };
    let story = Update {
        reference: Reference {
            owner: peer(&value.peer),
            id: id(&value.story),
        },
        state: state(&value.story)?,
    };
    Some((
        None,
        None,
        Event::StoryChanged {
            story: Box::new(story),
        },
    ))
}
fn id(value: &tl::enums::StoryItem) -> i32 {
    match value {
        tl::enums::StoryItem::Item(v) => v.id,
        tl::enums::StoryItem::Skipped(v) => v.id,
        tl::enums::StoryItem::Deleted(v) => v.id,
    }
}
pub(super) fn message(
    message: &tl::types::Message,
    media: &tl::types::MessageMediaStory,
) -> Option<Shared> {
    if media.story.as_ref().is_some_and(|s| id(s) != media.id) {
        return None;
    }
    let text = text(
        &message.message,
        message.entities.as_deref().unwrap_or_default(),
    )?;
    Some(Shared {
        reference: Reference {
            owner: peer(&media.peer),
            id: media.id,
        },
        via_mention: Some(media.via_mention),
        state: match &media.story {
            Some(item) => Some(state(item)?),
            None => None,
        },
        text,
    })
}

fn state(item: &tl::enums::StoryItem) -> Option<State> {
    Some(match item {
        tl::enums::StoryItem::Deleted(_) => State::Deleted,
        tl::enums::StoryItem::Skipped(v) => State::Skipped {
            posted_at: v.date,
            expires_at: v.expire_date,
            close_friends: v.close_friends,
            live: v.live,
        },
        tl::enums::StoryItem::Item(v) => {
            let entities = v.entities.as_deref().unwrap_or_default();
            if v.caption.is_none() && !entities.is_empty() {
                return None;
            }
            let caption = match v.caption.as_deref() {
                Some(plain) => Some(text(plain, entities)?),
                None => None,
            };
            let bytes = crate::telegram::io::encoded(item, MAX_RESPONSE_BYTES).ok()?;
            let media = project_media(&v.media);
            State::Available(Box::new(Details {
                posted_at: v.date,
                expires_at: v.expire_date,
                minimal: v.min,
                pinned: v.pinned,
                public: v.public,
                close_friends: v.close_friends,
                protected: v.noforwards,
                edited: v.edited,
                contacts: v.contacts,
                selected_contacts: v.selected_contacts,
                outgoing: v.out,
                from: v.from_id.as_ref().map(peer),
                forwarded: v
                    .fwd_from
                    .as_ref()
                    .map(|tl::enums::StoryFwdHeader::Header(f)| Forward {
                        modified: f.modified,
                        from: f.from.as_ref().map(peer),
                        from_name: f.from_name.clone(),
                        story_id: f.story_id,
                    }),
                caption,
                media,
                raw: RawUpdate {
                    format: RawFormat::Mtproto {
                        layer: tl::LAYER as u32,
                    },
                    bytes,
                },
            }))
        }
    })
}

fn project_media(value: &tl::enums::MessageMedia) -> MediaKind {
    use tl::{enums::MessageMedia as M, types as T};

    fn constructor<T: Identifiable>(_: &T) -> u32 {
        T::CONSTRUCTOR_ID
    }
    // The blanket enum serializer would traverse and copy the whole payload
    // to get its first four bytes. Use the generated constructor IDs directly.
    let constructor = match value {
        M::Empty => T::MessageMediaEmpty::CONSTRUCTOR_ID,
        M::Unsupported => T::MessageMediaUnsupported::CONSTRUCTOR_ID,
        M::Photo(value) => {
            if let Some(tl::enums::Photo::Photo(photo)) = &value.photo {
                return MediaKind::Photo { id: photo.id };
            }
            constructor(value)
        }
        M::Document(value) => {
            if let Some(tl::enums::Document::Document(doc)) = &value.document
                && doc
                    .attributes
                    .iter()
                    .any(|a| matches!(a, tl::enums::DocumentAttribute::Video(_)))
            {
                return MediaKind::Video { id: doc.id };
            }
            constructor(value)
        }
        M::Geo(value) => constructor(value),
        M::Contact(value) => constructor(value),
        M::WebPage(value) => constructor(value),
        M::Venue(value) => constructor(value),
        M::Game(value) => constructor(value),
        M::Invoice(value) => constructor(value.as_ref()),
        M::GeoLive(value) => constructor(value),
        M::Poll(value) => constructor(value.as_ref()),
        M::Dice(value) => constructor(value),
        M::Story(value) => constructor(value.as_ref()),
        M::Giveaway(value) => constructor(value),
        M::GiveawayResults(value) => constructor(value),
        M::PaidMedia(value) => constructor(value),
        M::ToDo(value) => constructor(value),
        M::VideoStream(value) => constructor(value),
        M::Widget(value) => constructor(value),
    };
    MediaKind::Other { constructor }
}
