//! HTTP poll creation and attachment mapping.
use super::{Upload, render};
use crate::{
    model::{MediaKind, Scope, Target},
    poll::{Attachment, Closing, Mode, Outgoing},
    transport::TransportError,
};
use serde_json::{Map, Value, json};
type Result<T> = std::result::Result<T, TransportError>;
fn invalid(error: impl ToString) -> TransportError {
    TransportError::Invalid(error.to_string())
}

pub fn stop_request(handle: &crate::poll::Handle) -> Result<Value> {
    handle.validate()?;
    if !matches!(handle.id, crate::poll::Id::BotApi(_)) {
        return Err(TransportError::Unsupported(
            "HTTP stop requires an HTTP poll identity".into(),
        ));
    }
    let Target::Chat {
        peer,
        business_connection,
        ..
    } = &handle.scope.target
    else {
        unreachable!("validated");
    };
    let mut value = json!({"chat_id":super::updates::chat_id(*peer).map_err(invalid)?,"message_id":handle.message.0});
    if let Some(id) = business_connection {
        value["business_connection_id"] = json!(id);
    }
    Ok(value)
}

#[async_trait::async_trait]
impl crate::poll::Controls for super::Client {
    async fn stop_poll(
        &self,
        handle: &crate::poll::Handle,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<crate::poll::Stopped> {
        if handle.scope.bot != self.bot() {
            return Err(invalid("poll handle belongs to another bot"));
        }
        let params = stop_request(handle)?;
        let response = match self
            .with_cancellation(cancel.clone())
            .request_projected_result(
                "stopPoll",
                &params,
                Vec::new(),
                super::updates::payload::project_value,
            )
            .await
        {
            Ok(response) => response,
            Err(error) => {
                let error = error.transport_error();
                if matches!(&error, TransportError::Invalid(reason) if reason.eq_ignore_ascii_case("Bad Request: poll has already been closed"))
                {
                    return Ok(crate::poll::Stopped::AlreadyClosed);
                }
                return Err(error);
            }
        };
        // Both stop callbacks in Telegram's Bot API server serialize the
        // stopped message's description and media, when supplied.
        let has_description = ["description", "description_entities", "media"]
            .iter()
            .any(|key| response.get(*key).is_some_and(|value| !value.is_null()));
        let poll = super::updates::polls::poll(&response, has_description).map_err(|_| {
            TransportError::Uncertain("stopPoll returned malformed poll data".into())
        })?;
        if poll.id != handle.id || !poll.definition.as_ref().is_some_and(|d| d.closed) {
            return Err(TransportError::Uncertain(
                "stopPoll did not confirm the expected closed poll".into(),
            ));
        }
        Ok(crate::poll::Stopped::Updated(Box::new(poll)))
    }
}

pub(super) fn validate_media(scope: &Scope, poll: &Outgoing) -> Result<()> {
    for (_, attachment) in poll.attachments() {
        if let Attachment::Media(media) = attachment {
            media.options.validate_bot(scope.bot).map_err(invalid)?;
            render::validate_media(scope.bot, media, false, false)?;
        }
    }
    Ok(())
}

pub fn fields(
    scope: &Scope,
    poll: &Outgoing,
    uploads: &mut Vec<Upload>,
) -> Result<Map<String, Value>> {
    scope.validate().map_err(invalid)?;
    poll.validate().map_err(invalid)?;
    poll.validate_context(scope, false).map_err(invalid)?;
    validate_media(scope, poll)?;
    let mut result = json!({
        "question":poll.question.plain,
        "is_anonymous":poll.anonymous, "type":if poll.quiz() {"quiz"} else {"regular"},
        "allows_multiple_answers":poll.multiple_answers, "allows_revoting":poll.revoting(),
        "shuffle_options":poll.shuffle_answers, "allow_adding_options":poll.allow_adding_options,
        "hide_results_until_closes":poll.hide_results_until_close, "members_only":poll.members_only,
        "country_codes":poll.countries, "is_closed":poll.closed,
        "description":poll.description.plain,
    });
    result["question_entities"] = render::entity_values(&poll.question);
    result["description_entities"] = render::entity_values(&poll.description);
    let mut options = Vec::with_capacity(poll.choices.len());
    for (index, choice) in poll.choices.iter().enumerate() {
        let mut value = json!({"text":choice.text.plain});
        value["text_entities"] = render::entity_values(&choice.text);
        if let Some(media) = &choice.media {
            value["media"] = attachment(media, &format!("poll_option_{index}"), uploads)?;
        }
        options.push(value);
    }
    result["options"] = Value::Array(options);
    if let Some(media) = &poll.media {
        result["media"] = attachment(media, "poll_description", uploads)?;
    }
    if let Mode::Quiz {
        correct,
        explanation,
        media,
    } = &poll.mode
    {
        result["correct_option_ids"] = json!(correct);
        result["explanation"] = json!(explanation.plain);
        result["explanation_entities"] = render::entity_values(explanation);
        if let Some(media) = media {
            result["explanation_media"] = attachment(media, "poll_explanation", uploads)?;
        }
    }
    match poll.closing {
        Some(Closing::AfterSeconds(n)) => result["open_period"] = json!(n),
        Some(Closing::AtUnixTime(n)) => result["close_date"] = json!(n),
        _ => {}
    }
    let Value::Object(fields) = result else {
        unreachable!("poll fields are a JSON object");
    };
    Ok(fields)
}

fn attachment(attachment: &Attachment, name: &str, uploads: &mut Vec<Upload>) -> Result<Value> {
    match attachment {
        Attachment::Link(url) => Ok(json!({"type":"link","url":url})),
        Attachment::Location {
            latitude,
            longitude,
        } => Ok(json!({"type":"location","latitude":latitude,"longitude":longitude})),
        Attachment::Venue(venue) => {
            let mut value = render::venue_fields(venue);
            value.insert("type".into(), json!("venue"));
            Ok(value.into())
        }
        Attachment::Media(media) => {
            let kind = match media.kind {
                MediaKind::Photo => "photo",
                MediaKind::LivePhoto => "live_photo",
                MediaKind::Video => "video",
                MediaKind::Animation => "animation",
                MediaKind::Document => "document",
                MediaKind::Audio => "audio",
                MediaKind::Sticker => "sticker",
                _ => return Err(invalid("unsupported poll attachment kind")),
            };
            let mut value = Map::new();
            value.insert("type".into(), json!(kind));
            if media.kind == MediaKind::LivePhoto {
                value.insert(
                    "photo".into(),
                    render::source(
                        &media.source,
                        name,
                        media.filename.as_deref(),
                        Some(&media.mime_type),
                        uploads,
                    )?,
                );
                value.insert(
                    "media".into(),
                    render::source(
                        media
                            .live_photo_video
                            .as_ref()
                            .ok_or_else(|| invalid("missing live-photo video"))?,
                        format!("{name}_video"),
                        None,
                        Some("video/mp4"),
                        uploads,
                    )?,
                );
            } else {
                value.insert(
                    "media".into(),
                    render::source(
                        &media.source,
                        name,
                        media.filename.as_deref(),
                        Some(&media.mime_type),
                        uploads,
                    )?,
                );
            }
            render::media_fields(media, &mut value);
            render::media_options(media, name, &mut value, uploads)?;
            Ok(value.into())
        }
    }
}
