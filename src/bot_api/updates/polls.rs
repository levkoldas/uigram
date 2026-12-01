use super::{
    UpdateError, chat, invalid, message_id, message_target, optional_array, optional_field, string,
    text::{optional_text, text},
    user,
};
use crate::{
    event::{RawFormat, RawUpdate},
    model::Peer,
    poll::*,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;

fn optional<T: DeserializeOwned>(value: &Value, key: &str) -> Result<Option<T>, UpdateError> {
    optional_field(value, key, "invalid poll field")
}
fn field<T: DeserializeOwned>(value: &Value, key: &str) -> Result<T, UpdateError> {
    optional(value, key)?.ok_or_else(|| invalid("missing poll field"))
}

pub(in crate::bot_api) fn poll(value: &Value, in_message: bool) -> Result<Update, UpdateError> {
    let id = Id::BotApi(string(value, "id")?);
    let options = optional_array(value, "options", "invalid poll field")?
        .ok_or_else(|| invalid("missing poll field"))?;
    if options.len() > MAX_OPTIONS {
        return Err(invalid("poll option resource bound exceeded"));
    }
    let correct_ids = optional_array(value, "correct_option_ids", "invalid poll field")?;
    let correct = if let Some(ids) = correct_ids {
        let mut marked = vec![false; options.len()];
        let mut invalid_position = false;
        for id in ids {
            let id = u32::deserialize(id).map_err(|_| invalid("invalid poll field"))?;
            match usize::try_from(id)
                .ok()
                .and_then(|index| marked.get_mut(index))
            {
                Some(slot) if !*slot => *slot = true,
                _ => invalid_position = true,
            }
        }
        // Report malformed field entries before duplicate or out-of-range positions.
        if invalid_position {
            return Err(invalid("invalid correct poll option positions"));
        }
        Some(marked)
    } else {
        None
    };
    let mut remaining = MAX_MEDIA_BYTES;
    let mut choices = Vec::with_capacity(options.len());
    let mut results = Vec::with_capacity(options.len());
    for (position, option) in options.iter().enumerate() {
        let id = OptionId::BotApi(string(option, "persistent_id")?);
        let added_user = user(option.get("added_by_user").filter(|v| !v.is_null()))?;
        let added_chat = option
            .get("added_by_chat")
            .filter(|v| !v.is_null())
            .map(chat)
            .transpose()?;
        if added_user.is_some() && added_chat.is_some() {
            return Err(invalid("ambiguous poll option author"));
        }
        choices.push(Choice {
            id: id.clone(),
            text: text(option, "text", "text_entities")?,
            media: media_field(option, "media", &mut remaining)?,
            added_by: added_chat.or(added_user.map(|u| Peer::User(u.0))),
            added_at: optional(option, "addition_date")?,
        });
        let count: u32 = field(option, "voter_count")?;
        results.push(ChoiceResult {
            id,
            voters: Some(if count == 0 {
                VoterCount::ZeroOrUnknown
            } else {
                VoterCount::Known(count)
            }),
            chosen: None,
            correct: correct.as_ref().map(|marked| marked[position]),
            recent_voters: None,
        });
    }
    let kind = match string(value, "type")?.as_str() {
        "regular" => Kind::Regular,
        "quiz" => Kind::Quiz,
        other => Kind::Unknown(other.into()),
    };
    let result = Update {
        id,
        definition: Some(Definition {
            question: text(value, "question", "question_entities")?,
            choices,
            kind,
            closed: field(value, "is_closed")?,
            anonymous: field(value, "is_anonymous")?,
            multiple_answers: field(value, "allows_multiple_answers")?,
            allows_revoting: optional(value, "allows_revoting")?,
            members_only: optional(value, "members_only")?,
            open_answers: None,
            shuffle_answers: None,
            hide_results_until_close: None,
            creator: None,
            countries: optional(value, "country_codes")?,
            open_period: optional(value, "open_period")?,
            close_date: optional(value, "close_date")?,
            native_hash: None,
        }),
        results: Results {
            choices: Some(results),
            total_voters: Some(field(value, "total_voter_count")?),
            explanation: optional_text(value, "explanation", "explanation_entities")?,
            explanation_media: media_field(value, "explanation_media", &mut remaining)?,
            ..Results::default()
        },
        description: if in_message {
            Some(Description {
                text: optional_text(value, "description", "description_entities")?
                    .unwrap_or_default(),
                media: media_field(value, "media", &mut remaining)?,
            })
        } else {
            None
        },
        origin: None,
    };
    result.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(result)
}

pub(super) fn vote(value: &Value) -> Result<Vote, UpdateError> {
    let voter_user = user(value.get("user").filter(|v| !v.is_null()))?;
    let voter_chat = value
        .get("voter_chat")
        .filter(|v| !v.is_null())
        .map(chat)
        .transpose()?;
    let voter = match (voter_user, voter_chat) {
        (Some(u), None) => Peer::User(u.0),
        (None, Some(p)) => p,
        _ => return Err(invalid("poll answer requires one voter identity")),
    };
    let positions = optional_array(value, "option_ids", "invalid poll field")?
        .ok_or_else(|| invalid("missing poll field"))?;
    let ids = optional_array(value, "option_persistent_ids", "invalid poll field")?
        .ok_or_else(|| invalid("missing poll field"))?;
    if positions.len() != ids.len() {
        return Err(invalid("poll answer identity/position length mismatch"));
    }
    if positions.len() > MAX_OPTIONS {
        return Err(invalid("poll option resource bound exceeded"));
    }
    let mut choices = Vec::with_capacity(positions.len());
    for (position, id) in positions.iter().zip(ids) {
        let position = u32::deserialize(position).map_err(|_| invalid("invalid poll field"))?;
        let id = id.as_str().ok_or_else(|| invalid("invalid poll field"))?;
        choices.push(SelectedChoice {
            id: OptionId::BotApi(id.to_owned()),
            position,
        });
    }
    let vote = Vote {
        poll: Id::BotApi(string(value, "poll_id")?),
        voter,
        choices,
    };
    vote.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(vote)
}

pub(super) fn option_change(value: &Value) -> Result<Option<OptionChange>, UpdateError> {
    let mut changes = [
        ("poll_option_added", OptionChangeKind::Added),
        ("poll_option_deleted", OptionChangeKind::Deleted),
    ]
    .into_iter()
    .filter_map(|(key, kind)| value.get(key).filter(|v| !v.is_null()).map(|v| (v, kind)));
    let Some((payload, kind)) = changes.next() else {
        return Ok(None);
    };
    if changes.next().is_some() || value.get("poll").is_some_and(|v| !v.is_null()) {
        return Err(invalid("ambiguous poll service message"));
    }
    if value
        .get("ephemeral_message_id")
        .is_some_and(|v| !v.is_null())
    {
        return Err(invalid("ephemeral poll service messages are not supported"));
    }
    let parent = payload
        .get("poll_message")
        .filter(|v| !v.is_null())
        .map(|message| {
            if message
                .get("ephemeral_message_id")
                .is_some_and(|v| !v.is_null())
            {
                return Err(invalid("poll parent is not an ordinary message"));
            }
            let date: u64 = field(message, "date")?;
            Ok(Parent {
                origin: Origin {
                    target: message_target(message)?,
                    message: message_id(message, "message_id")?,
                },
                inaccessible: Some(date == 0),
            })
        })
        .transpose()?;
    let change = OptionChange {
        kind,
        choice: Choice {
            id: OptionId::BotApi(string(payload, "option_persistent_id")?),
            text: text(payload, "option_text", "option_text_entities")?,
            // The service event does not identify the option's original author
            // or media. Its sender/date refer to the addition/deletion action.
            media: None,
            added_by: None,
            added_at: None,
        },
        parent,
    };
    change.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(Some(change))
}

fn media_field(
    value: &Value,
    key: &str,
    remaining: &mut usize,
) -> Result<Option<Media>, UpdateError> {
    value
        .get(key)
        .filter(|v| !v.is_null())
        .map(|value| media(value, remaining))
        .transpose()
}
fn media(value: &Value, remaining: &mut usize) -> Result<Media, UpdateError> {
    if !value.is_object() {
        return Err(invalid("poll media must be an object"));
    }
    let variants = [
        ("animation", MediaKind::Animation),
        ("audio", MediaKind::Audio),
        ("document", MediaKind::Document),
        ("link", MediaKind::Link),
        ("live_photo", MediaKind::LivePhoto),
        ("location", MediaKind::Location),
        ("photo", MediaKind::Photo),
        ("sticker", MediaKind::Sticker),
        ("venue", MediaKind::Venue),
        ("video", MediaKind::Video),
    ];
    let mut found = variants
        .into_iter()
        .filter(|(key, _)| value.get(*key).is_some_and(|v| !v.is_null()));
    let kind = found
        .next()
        .map(|(_, kind)| kind)
        .unwrap_or(MediaKind::Unknown);
    if found.next().is_some() {
        return Err(invalid("poll media has multiple variants"));
    }
    let bytes = crate::codec::encode_bounded(value, *remaining)
        .map_err(|_| invalid("poll media resource bound exceeded"))?;
    *remaining -= bytes.len();
    Ok(Media {
        kind,
        raw: RawUpdate {
            format: RawFormat::BotApi,
            bytes: bytes.into(),
        },
    })
}
