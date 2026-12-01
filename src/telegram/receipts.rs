use crate::{model::*, poll::AttachmentSlot, receipt::*};
use grammers_client::tl;
use std::collections::BTreeMap;

pub(super) fn origin(scope: &Scope, remote: &RemoteMessage) -> Option<(Peer, MessageId)> {
    match (&scope.target, remote) {
        (
            Target::Chat {
                peer,
                business_connection: None,
                ..
            },
            RemoteMessage::Chat(id),
        ) => Some((*peer, *id)),
        _ => None,
    }
}
pub(super) fn rich(
    scope: &Scope,
    remote: &RemoteMessage,
    references: BTreeMap<String, MediaReference>,
) -> Vec<MediaReceipt> {
    references
        .into_iter()
        .filter_map(|(name, mut reference)| {
            if let Some(origin) = origin(scope, remote) {
                reference.origin = Some(origin);
            }
            let media = ReusableMedia::Native(reference);
            media.is_reusable_by(scope.bot).then_some(MediaReceipt {
                slot: MediaSlot {
                    part: Default::default(),
                    attachment: Some(name),
                    video: false,
                },
                media,
            })
        })
        .collect()
}
/// Media agreed on by all full messages on the exact confirmed route.
pub(super) fn response_media<'a>(
    scope: &Scope,
    remote: &RemoteMessage,
    result: &'a tl::enums::Updates,
) -> Option<&'a tl::enums::MessageMedia> {
    response_media_with(scope, remote, result, |_| {})
}

/// Inspect every attributable full chat body while checking media agreement.
pub(super) fn response_media_with<'a>(
    scope: &Scope,
    remote: &RemoteMessage,
    result: &'a tl::enums::Updates,
    mut inspect: impl FnMut(&tl::types::Message),
) -> Option<&'a tl::enums::MessageMedia> {
    let Target::Chat {
        native_topic,
        business_connection,
        direct_topic: None,
        ..
    } = &scope.target
    else {
        return None;
    };
    if let tl::enums::Updates::UpdateShortSentMessage(sent) = result {
        // A direct send acknowledgement inherits the RPC destination, but
        // does not supply the explicit evidence required for either route.
        return match remote {
            RemoteMessage::Chat(id)
                if sent.out
                    && sent.id > 0
                    && sent.id == id.0
                    && native_topic.is_none()
                    && business_connection.is_none() =>
            {
                sent.media.as_ref()
            }
            _ => None,
        };
    }

    let mut observed = None;
    for update in super::updates_ref(result) {
        let media = match remote {
            RemoteMessage::Ephemeral { .. } => {
                let raw = match update {
                    tl::enums::Update::NewEphemeralMessage(u) => &u.message,
                    tl::enums::Update::EditEphemeralMessage(u) => &u.message,
                    _ => continue,
                };
                let tl::enums::EphemeralMessage::Message(message) = raw;
                if !super::ephemeral::matches(scope, remote, message) {
                    continue;
                }
                message.media.as_ref()
            }
            RemoteMessage::Chat(id) => {
                let Some((message, _)) = chat_update_message(scope, update) else {
                    continue;
                };
                if message.id != id.0 {
                    continue;
                }
                // Business wrappers already passed the connection, sender,
                // peer and thread checks in chat_update_message.
                if business_connection.is_none()
                    && (message.via_business_bot_id.is_some()
                        || message.guestchat_via_from.is_some()
                        || !super::topic::matches(scope, message))
                {
                    continue;
                }
                inspect(message);
                message.media.as_ref()
            }
            RemoteMessage::Inline(_) => return None,
        };
        // A full message without media is evidence, not a missing witness.
        // New/edit ordering does not tell us which payload to trust.
        if observed.is_some_and(|previous| previous != media) {
            return None;
        }
        observed = Some(media);
    }
    observed.flatten()
}

/// Borrow a new or edited chat message. The flag is true only for new messages.
/// Business messages have passed the business route check; ordinary messages
/// still need peer and, when applicable, topic proof.
pub(super) fn chat_update_message<'a>(
    scope: &Scope,
    update: &'a tl::enums::Update,
) -> Option<(&'a tl::types::Message, bool)> {
    let (raw, is_new) = match update {
        tl::enums::Update::NewMessage(v) => (&v.message, true),
        tl::enums::Update::NewChannelMessage(v) => (&v.message, true),
        tl::enums::Update::EditMessage(v) => (&v.message, false),
        tl::enums::Update::EditChannelMessage(v) => (&v.message, false),
        tl::enums::Update::BotNewBusinessMessage(_) => {
            return Some((super::business::raw(scope, update, false)?, true));
        }
        tl::enums::Update::BotEditBusinessMessage(_) => {
            return Some((super::business::raw(scope, update, true)?, false));
        }
        _ => return None,
    };
    if super::business::id(scope).is_some() {
        return None;
    }
    let tl::enums::Message::Message(message) = raw else {
        return None;
    };
    Some((message, is_new))
}

pub(super) fn extract(
    scope: &Scope,
    remote: &RemoteMessage,
    message: &Message,
    result: &tl::enums::Updates,
) -> Vec<MediaReceipt> {
    let reusable = match &message.content {
        Content::Media { .. } => true,
        Content::Poll(poll) => poll
            .attachments()
            .any(|(_, attachment)| attachment.media().is_some()),
        _ => false,
    };
    if !reusable {
        return Vec::new();
    }
    let Some(raw) = response_media(scope, remote, result) else {
        return Vec::new();
    };
    extract_media(scope, remote, &message.content, raw)
}

pub(super) fn extract_media(
    scope: &Scope,
    remote: &RemoteMessage,
    content: &Content,
    raw: &tl::enums::MessageMedia,
) -> Vec<MediaReceipt> {
    match content {
        Content::Media { media, .. } => media_receipts(scope, remote, media, raw),
        Content::Poll(expected) => {
            let tl::enums::MessageMedia::Poll(received) = raw else {
                return Vec::new();
            };
            let tl::enums::Poll::Poll(definition) = &received.poll;
            let tl::enums::PollResults::Results(results) = &received.results;
            let mut receipts = Vec::new();
            let mut choice_media = None;
            for (slot, attachment) in expected.attachments() {
                let Some(media) = attachment.media() else {
                    continue;
                };
                let raw = match slot {
                    AttachmentSlot::Description => received.attached_media.as_ref(),
                    AttachmentSlot::Explanation => results.solution_media.as_ref(),
                    AttachmentSlot::Choice(index) => choice_media
                        .get_or_insert_with(|| {
                            expected.match_choice_media(definition.answers.iter().filter_map(
                                |answer| {
                                    let tl::enums::PollAnswer::Answer(answer) = answer else {
                                        return None;
                                    };
                                    let tl::enums::TextWithEntities::Entities(text) = &answer.text;
                                    Some((text.text.as_str(), answer.media.as_ref()))
                                },
                            ))
                        })
                        .get(index)
                        .copied()
                        .flatten(),
                };
                if let Some(raw) = raw {
                    append_media_receipts(
                        scope,
                        remote,
                        media,
                        || Some(slot.to_string()),
                        raw,
                        &mut receipts,
                    );
                }
            }
            receipts
        }
        _ => Vec::new(),
    }
}

pub(super) fn paid(
    scope: &Scope,
    remote: &RemoteMessage,
    paid: &crate::paid_media::Outgoing,
    received: &tl::types::MessageMediaPaidMedia,
) -> Vec<MediaReceipt> {
    let mut receipts = Vec::new();
    for (index, (media, actual)) in paid.media.iter().zip(&received.extended_media).enumerate() {
        if let tl::enums::MessageExtendedMedia::Media(actual) = actual {
            append_media_receipts(
                scope,
                remote,
                media,
                || Some(crate::paid_media::slot(index)),
                &actual.media,
                &mut receipts,
            );
        }
    }
    receipts
}

pub(super) fn media_receipts(
    scope: &Scope,
    remote: &RemoteMessage,
    expected: &Media,
    raw: &tl::enums::MessageMedia,
) -> Vec<MediaReceipt> {
    let mut receipts = Vec::new();
    append_media_receipts(scope, remote, expected, || None, raw, &mut receipts);
    receipts
}

fn append_media_receipts(
    scope: &Scope,
    remote: &RemoteMessage,
    expected: &Media,
    attachment: impl FnOnce() -> Option<String>,
    raw: &tl::enums::MessageMedia,
    receipts: &mut Vec<MediaReceipt>,
) {
    use super::download::{document_value, photo_value};
    // Each part can renew its own credentials, but not substitute another
    // file for a native reference. Uploads and URLs have no known ID here.
    let can_copy = |id, dc, reference: &[u8], source: Option<&MediaSource>| {
        id != 0
            && dc > 0
            && (1..=MediaReference::MAX_REFERENCE_BYTES).contains(&reference.len())
            && !matches!(source, Some(MediaSource::Reference(expected)) if id != expected.id)
    };
    let origin = origin(scope, remote);
    let photo = |value: &tl::enums::Photo, live, source| {
        matches!(value, tl::enums::Photo::Photo(photo)
            if can_copy(photo.id, photo.dc_id, &photo.file_reference, source))
        .then(|| photo_value(scope.bot, value, live, origin))
        .flatten()
    };
    let document = |value: &tl::enums::Document, source| {
        matches!(value, tl::enums::Document::Document(document)
            if can_copy(document.id, document.dc_id, &document.file_reference, source))
        .then(|| document_value(scope.bot, value, origin))
        .flatten()
    };
    let main = match raw {
        tl::enums::MessageMedia::Photo(value) => value
            .photo
            .as_ref()
            .and_then(|photo_value| photo(photo_value, value.live_photo, Some(&expected.source))),
        tl::enums::MessageMedia::Document(value) => value
            .document
            .as_ref()
            .and_then(|value| document(value, Some(&expected.source))),
        _ => None,
    };
    let start = receipts.len();
    let mut push = |reference, part, video| {
        let media = ReusableMedia::Native(reference);
        if media.is_reusable_by(scope.bot) {
            receipts.push(MediaReceipt {
                slot: MediaSlot {
                    attachment: None,
                    part,
                    video,
                },
                media,
            });
        }
    };
    if let Some(reference) = main
        && reference.kind == expected.kind
    {
        push(reference, MediaPart::Main, false);
    }
    if expected.kind == MediaKind::Video
        && let tl::enums::MessageMedia::Document(value) = raw
        && let Some(cover) = &value.video_cover
        && let Some(reference) = photo(cover, false, expected.options.cover.as_ref())
    {
        push(reference, MediaPart::Cover, false);
    } else if expected.kind == MediaKind::LivePhoto
        && let tl::enums::MessageMedia::Photo(value) = raw
        && let Some(video) = &value.video
        && let Some(reference) = document(video, expected.live_photo_video.as_ref())
        && reference.kind == MediaKind::Video
    {
        push(reference, MediaPart::Main, true);
    }
    if let Some((last, preceding)) = receipts[start..].split_last_mut() {
        let slot = attachment();
        for receipt in preceding {
            receipt.slot.attachment = slot.clone();
        }
        last.slot.attachment = slot;
    }
}
