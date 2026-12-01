use super::{
    peer,
    text::{formatted, text},
};
use crate::{
    event::{Event, RawFormat, RawUpdate},
    model::{MessageId, Peer, Target, UserId},
    poll::*,
};
use grammers_client::tl;

pub(in crate::telegram) fn update(
    update: &tl::enums::Update,
) -> Option<(Option<Target>, Option<UserId>, Event)> {
    match update {
        tl::enums::Update::MessagePoll(value) => {
            let origin = match (&value.peer, value.msg_id) {
                (Some(p), Some(id)) => Some(Origin {
                    target: Target::Chat {
                        peer: peer(p),
                        thread: value.top_msg_id.map(MessageId),
                        business_connection: None,
                        direct_topic: None,
                        native_topic: None,
                    },
                    message: MessageId(id),
                }),
                (None, None) if value.top_msg_id.is_none() => None,
                _ => return None,
            };
            let id = Id::Mtproto(value.poll_id);
            if !within_option_limit(value.poll.as_ref(), &value.results) {
                return None;
            }
            let mut remaining = MAX_MEDIA_BYTES;
            let definition = match &value.poll {
                Some(p) => Some(definition(p, &id, &mut remaining)?),
                None => None,
            };
            let poll = Update {
                id,
                definition,
                results: results(&value.results, &mut remaining)?,
                description: None,
                origin,
            };
            poll.validate().ok()?;
            let target = poll.origin.as_ref().map(|origin| origin.target.clone());
            Some((
                target,
                None,
                Event::PollChanged {
                    poll: Box::new(poll),
                },
            ))
        }
        tl::enums::Update::MessagePollVote(value) => {
            if value.options.len() != value.positions.len() || value.options.len() > MAX_OPTIONS {
                return None;
            }
            let voter = peer(&value.peer);
            let vote = Vote {
                poll: Id::Mtproto(value.poll_id),
                voter,
                choices: value
                    .options
                    .iter()
                    .zip(&value.positions)
                    .map(|(id, position)| {
                        Some(SelectedChoice {
                            id: OptionId::Mtproto(id.clone().into()),
                            position: u32::try_from(*position).ok()?,
                        })
                    })
                    .collect::<Option<_>>()?,
            };
            vote.validate().ok()?;
            let actor = match voter {
                Peer::User(id) => Some(UserId(id)),
                _ => None,
            };
            Some((None, actor, Event::PollVote { vote }))
        }
        _ => None,
    }
}

pub(in crate::telegram) fn message(m: &tl::types::Message, target: &Target) -> Option<Update> {
    let tl::enums::MessageMedia::Poll(media) = m.media.as_ref()? else {
        return None;
    };
    let tl::enums::Poll::Poll(poll) = &media.poll;
    if !within_option_limit(Some(&media.poll), &media.results) {
        return None;
    }
    let mut remaining = MAX_MEDIA_BYTES;
    let id = Id::Mtproto(poll.id);
    let update = Update {
        definition: Some(definition(&media.poll, &id, &mut remaining)?),
        id,
        results: results(&media.results, &mut remaining)?,
        description: Some(Description {
            text: text(&m.message, m.entities.as_deref().unwrap_or_default())?,
            media: optional_attachment(media.attached_media.as_ref(), &mut remaining)?,
        }),
        origin: Some(Origin {
            target: target.clone(),
            message: MessageId(m.id),
        }),
    };
    update.validate().ok()?;
    Some(update)
}

pub(super) fn service(m: &tl::types::MessageService) -> Option<OptionChange> {
    let (kind, answer) = match &m.action {
        tl::enums::MessageAction::PollAppendAnswer(value) => {
            (OptionChangeKind::Added, &value.answer)
        }
        tl::enums::MessageAction::PollDeleteAnswer(value) => {
            (OptionChangeKind::Deleted, &value.answer)
        }
        _ => return None,
    };
    let parent = match &m.reply_to {
        Some(tl::enums::MessageReplyHeader::Header(reply)) => {
            // These identities are not ordinary message IDs.
            if reply.reply_to_scheduled || reply.reply_to_ephemeral {
                return None;
            }
            reply.reply_to_msg_id.map(|id| Parent {
                origin: Origin {
                    target: Target::Chat {
                        peer: peer(reply.reply_to_peer_id.as_ref().unwrap_or(&m.peer_id)),
                        thread: reply
                            .forum_topic
                            .then_some(reply.reply_to_top_id)
                            .flatten()
                            .map(MessageId),
                        business_connection: None,
                        direct_topic: None,
                        native_topic: None,
                    },
                    message: MessageId(id),
                },
                inaccessible: None,
            })
        }
        _ => None,
    };
    let mut remaining = MAX_MEDIA_BYTES;
    let change = OptionChange {
        kind,
        choice: choice(answer, &mut remaining)?,
        parent,
    };
    change.validate().ok()?;
    Some(change)
}

fn within_option_limit(poll: Option<&tl::enums::Poll>, results: &tl::enums::PollResults) -> bool {
    let tl::enums::PollResults::Results(results) = results;
    poll.is_none_or(|tl::enums::Poll::Poll(p)| p.answers.len() <= MAX_OPTIONS)
        && results
            .results
            .as_ref()
            .is_none_or(|v| v.len() <= MAX_OPTIONS)
}

fn choice(answer: &tl::enums::PollAnswer, remaining: &mut usize) -> Option<Choice> {
    let tl::enums::PollAnswer::Answer(answer) = answer else {
        return None;
    };
    let added_by = answer.added_by.as_ref().map(peer);
    if added_by.is_some_and(|p| p.bare_id() <= 0) {
        return None;
    }
    Some(Choice {
        id: OptionId::Mtproto(answer.option.clone().into()),
        text: formatted(&answer.text)?,
        media: optional_attachment(answer.media.as_ref(), remaining)?,
        added_by,
        added_at: answer.date.map(i64::from),
    })
}

fn definition(value: &tl::enums::Poll, id: &Id, remaining: &mut usize) -> Option<Definition> {
    let tl::enums::Poll::Poll(p) = value;
    if *id != Id::Mtproto(p.id) {
        return None;
    }
    Some(Definition {
        question: formatted(&p.question)?,
        choices: p
            .answers
            .iter()
            .map(|answer| choice(answer, remaining))
            .collect::<Option<_>>()?,
        kind: if p.quiz { Kind::Quiz } else { Kind::Regular },
        closed: p.closed,
        anonymous: !p.public_voters,
        multiple_answers: p.multiple_choice,
        allows_revoting: Some(!p.revoting_disabled),
        members_only: Some(p.subscribers_only),
        open_answers: Some(p.open_answers),
        shuffle_answers: Some(p.shuffle_answers),
        hide_results_until_close: Some(p.hide_results_until_close),
        creator: Some(p.creator),
        countries: p.countries_iso2.clone(),
        open_period: p.close_period.map(u32::try_from).transpose().ok()?,
        close_date: p.close_date.map(i64::from),
        native_hash: Some(p.hash),
    })
}

fn results(value: &tl::enums::PollResults, remaining: &mut usize) -> Option<Results> {
    let tl::enums::PollResults::Results(p) = value;
    let solution_entities = p.solution_entities.as_deref().unwrap_or_default();
    let explanation = match &p.solution {
        Some(plain) => Some(text(plain, solution_entities)?),
        None if solution_entities.is_empty() => None,
        None => return None,
    };
    Some(Results {
        choices: match &p.results {
            Some(choices) => Some(
                choices
                    .iter()
                    .map(|value| {
                        let tl::enums::PollAnswerVoters::Voters(v) = value;
                        Some(ChoiceResult {
                            id: OptionId::Mtproto(v.option.clone().into()),
                            voters: v
                                .voters
                                .map(u32::try_from)
                                .transpose()
                                .ok()?
                                .map(VoterCount::Known),
                            chosen: (!p.min).then_some(v.chosen),
                            correct: v.correct.then_some(true),
                            recent_voters: v
                                .recent_voters
                                .as_ref()
                                .map(|v| v.iter().map(peer).collect()),
                        })
                    })
                    .collect::<Option<Vec<_>>>()?,
            ),
            None => None,
        },
        total_voters: p.total_voters.map(u32::try_from).transpose().ok()?,
        recent_voters: p
            .recent_voters
            .as_ref()
            .map(|v| v.iter().map(peer).collect()),
        explanation,
        explanation_media: optional_attachment(p.solution_media.as_ref(), remaining)?,
        has_unread_votes: (!p.min || p.has_unread_votes).then_some(p.has_unread_votes),
        can_view_stats: (!p.min || p.can_view_stats).then_some(p.can_view_stats),
        reset_chosen: !p.min
            && p.total_voters == Some(0)
            && p.results.as_ref().is_none_or(Vec::is_empty),
    })
}

fn optional_attachment(
    value: Option<&tl::enums::MessageMedia>,
    remaining: &mut usize,
) -> Option<Option<Media>> {
    let Some(value) = value else {
        return Some(None);
    };
    attachment(value, remaining).map(Some)
}

fn attachment(value: &tl::enums::MessageMedia, remaining: &mut usize) -> Option<Media> {
    use tl::enums::MessageMedia as M;
    let kind = match value {
        M::Photo(p) if p.live_photo => MediaKind::LivePhoto,
        M::Photo(_) => MediaKind::Photo,
        M::Geo(_) | M::GeoLive(_) => MediaKind::Location,
        M::Venue(_) => MediaKind::Venue,
        M::WebPage(_) => MediaKind::Link,
        M::Document(p) => {
            if let Some(tl::enums::Document::Document(d)) = &p.document {
                use tl::enums::DocumentAttribute as A;
                if d.attributes.iter().any(|a| matches!(a, A::Sticker(_))) {
                    MediaKind::Sticker
                } else if d.attributes.iter().any(|a| matches!(a, A::Animated)) {
                    MediaKind::Animation
                } else if d.attributes.iter().any(|a| matches!(a, A::Video(_))) {
                    MediaKind::Video
                } else if d.attributes.iter().any(|a| matches!(a, A::Audio(_))) {
                    MediaKind::Audio
                } else {
                    MediaKind::Document
                }
            } else {
                MediaKind::Document
            }
        }
        _ => MediaKind::Unknown,
    };
    let bytes = super::super::io::encoded(value, *remaining).ok()?;
    *remaining -= bytes.len();
    Some(Media {
        kind,
        raw: RawUpdate {
            format: RawFormat::Mtproto {
                layer: tl::LAYER as u32,
            },
            bytes,
        },
    })
}
