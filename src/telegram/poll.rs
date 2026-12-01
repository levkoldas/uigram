//! Native poll creation using the published Grammers schema.
use super::{GrammersTransport, business, io, mapping, receipts, topic, updates};
use crate::{
    model::*,
    poll::{Attachment, AttachmentSlot, Closing, Handle, Id, Mode, Outgoing, Stopped},
    text::{EntityKind, Text},
    transport::TransportError,
};
use grammers_client::tl;
use std::collections::BTreeMap;
type Result<T> = std::result::Result<T, TransportError>;
fn invalid(error: impl ToString) -> TransportError {
    TransportError::Invalid(error.to_string())
}

/// Extract the poll identity from the exact message acknowledged by Telegram.
/// An update containing only a random-ID mapping cannot establish this pairing.
pub fn confirmed(
    scope: &Scope,
    remote: &RemoteMessage,
    response: &tl::enums::Updates,
) -> Result<crate::poll::Id> {
    let Some(tl::enums::MessageMedia::Poll(value)) =
        super::receipts::response_media(scope, remote, response)
    else {
        return Err(TransportError::Uncertain(
            "poll delivery lacks a matching poll identity".into(),
        ));
    };
    let tl::enums::Poll::Poll(value) = &value.poll;
    let id = crate::poll::Id::Mtproto(value.id);
    id.validate()
        .map_err(|_| TransportError::Uncertain("invalid poll identity in send response".into()))?;
    Ok(id)
}

/// A close-only edit: preserve the question, description, options and keyboard.
pub fn stop_request(
    handle: &Handle,
    peer: tl::enums::InputPeer,
) -> Result<tl::functions::messages::EditMessage> {
    handle.validate()?;
    let Id::Mtproto(id) = handle.id else {
        return Err(TransportError::Unsupported(
            "native stop requires a native poll identity".into(),
        ));
    };
    let Target::Chat { peer: expected, .. } = handle.scope.target else {
        unreachable!("validated");
    };
    if !mapping::matches_peer(&peer, expected) {
        return Err(invalid("resolved peer differs from poll handle"));
    }
    let media = tl::types::InputMediaPoll {
        poll: tl::types::Poll {
            id,
            closed: true,
            public_voters: false,
            multiple_choice: false,
            quiz: false,
            open_answers: false,
            revoting_disabled: false,
            shuffle_answers: false,
            hide_results_until_close: false,
            creator: true,
            subscribers_only: false,
            question: tl::types::TextWithEntities {
                text: String::new(),
                entities: vec![],
            }
            .into(),
            answers: vec![],
            close_period: None,
            close_date: None,
            countries_iso2: None,
            hash: 0,
        }
        .into(),
        correct_answers: None,
        attached_media: None,
        solution: None,
        solution_entities: None,
        solution_media: None,
    };
    Ok(tl::functions::messages::EditMessage {
        no_webpage: false,
        invert_media: false,
        peer,
        id: handle.message.0,
        message: None,
        media: Some(media.into()),
        reply_markup: None,
        entities: None,
        schedule_date: None,
        schedule_repeat_period: None,
        quick_reply_shortcut_id: None,
        rich_message: None,
    })
}

pub fn stopped(handle: &Handle, response: tl::enums::Updates) -> Result<Stopped> {
    handle.validate()?;
    let Id::Mtproto(id) = handle.id else {
        return Err(TransportError::Unsupported(
            "native stop requires a native poll identity".into(),
        ));
    };
    let Target::Chat { peer, thread, .. } = handle.scope.target else {
        unreachable!("validated");
    };
    let business = business::id(&handle.scope).is_some();
    let explicitly_closed = |poll: &tl::enums::Poll| {
        let tl::enums::Poll::Poll(poll) = poll;
        (poll.id == id).then_some(poll.closed)
    };
    let contradictory = || {
        TransportError::Uncertain("native stop returned an open state for the expected poll".into())
    };
    let mut confirmed = None;
    for update in super::updates_ref(&response) {
        if let tl::enums::Update::MessagePoll(value) = update {
            // Ordinary standalone results may omit the origin. Business
            // replies must identify the connection on the returned message.
            if !business
                && value.poll_id == id
                && let Some(closed) = value.poll.as_ref().and_then(explicitly_closed)
                && value.peer.as_ref().is_none_or(|p| updates::peer(p) == peer)
                && value.msg_id.is_none_or(|msg| msg == handle.message.0)
                && value
                    .top_msg_id
                    .is_none_or(|root| Some(MessageId(root)) == thread)
            {
                if !closed {
                    return Err(contradictory());
                }
                if confirmed.is_none()
                    && let Some((_, _, crate::event::Event::PollChanged { poll })) =
                        updates::polls::update(update)
                {
                    confirmed = Some(poll);
                }
            }
            continue;
        }
        let Some((message, is_new)) = receipts::chat_update_message(&handle.scope, update) else {
            continue;
        };
        if message.id != handle.message.0
            || (!business
                && (message.via_business_bot_id.is_some()
                    || message.guestchat_via_from.is_some()
                    || !topic::matches(&handle.scope, message)))
        {
            continue;
        }
        if let Some(tl::enums::MessageMedia::Poll(media)) = &message.media
            && let Some(closed) = explicitly_closed(&media.poll)
        {
            if !closed {
                return Err(contradictory());
            }
            // An ordinary new-message update is not an edit receipt, but it
            // can still supply contradictory state for the exact message.
            if confirmed.is_none()
                && (business || !is_new)
                && let Some(poll) = updates::polls::message(message, &handle.scope.target)
            {
                confirmed = Some(Box::new(poll));
            }
        }
    }
    confirmed.map(Stopped::Updated).ok_or_else(|| {
        TransportError::Uncertain("native stop did not confirm the expected closed poll".into())
    })
}

#[async_trait::async_trait]
impl crate::poll::Controls for GrammersTransport {
    async fn stop_poll(
        &self,
        handle: &Handle,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<Stopped> {
        handle.validate()?;
        if handle.scope.bot != self.bot {
            return Err(invalid("poll handle belongs to another bot"));
        }
        if !matches!(handle.id, Id::Mtproto(_)) {
            return Err(TransportError::Unsupported(
                "native stop requires a native poll identity".into(),
            ));
        }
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
        let request = io::read(
            async {
                self.business_check(&handle.scope, business::Need::Reply)
                    .await?;
                stop_request(handle, self.peer(&handle.scope).await?)
            },
            cancel,
        )
        .await?;
        let (connection, call) = io::read(
            self.scoped_call(&handle.scope, business::Need::Reply, &request),
            cancel,
        )
        .await?;
        let response = io::mutate(self.invoke_scoped(connection.as_ref(), &call), cancel).await;
        match response {
            Ok(response) => stopped(handle, response),
            Err(TransportError::Invalid(reason)) if reason == "POLL_ALREADY_CLOSED" => {
                Ok(Stopped::AlreadyClosed)
            }
            Err(error) => Err(error),
        }
    }
}

pub fn validate(scope: &Scope, poll: &Outgoing) -> Result<()> {
    poll.validate().map_err(invalid)?;
    poll.validate_context(scope, false).map_err(invalid)?;
    if let Some(Closing::AtUnixTime(time)) = poll.closing {
        i32::try_from(time).map_err(|_| invalid("native closing timestamp exceeds i32"))?;
    }
    for (_, attachment) in poll.attachments() {
        match attachment {
            Attachment::Media(media) => super::media::validate(scope.bot, media)?,
            Attachment::Venue(venue) => {
                super::media::venue(venue)?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// Prepared media must match the slots returned by [`Outgoing::attachments`].
pub fn input(
    scope: &Scope,
    poll: &Outgoing,
    mut media: BTreeMap<AttachmentSlot, tl::enums::InputMedia>,
    users: &BTreeMap<UserId, tl::enums::InputUser>,
) -> Result<tl::types::InputMediaPoll> {
    validate(scope, poll)?;
    if !media
        .keys()
        .copied()
        .eq(poll.attachments().map(|(slot, _)| slot))
    {
        return Err(invalid(
            "resolved poll attachment slots differ from the configuration",
        ));
    }
    let formatted = |text: &Text| -> Result<tl::enums::TextWithEntities> {
        Ok(tl::types::TextWithEntities {
            text: text.plain.clone(),
            entities: mapping::entities(text, users)?,
        }
        .into())
    };
    let (correct_answers, solution, solution_entities) = match &poll.mode {
        Mode::Regular => (None, None, None),
        Mode::Quiz {
            correct,
            explanation,
            ..
        } => (
            Some(correct.iter().map(|i| *i as i32).collect()),
            Some(explanation.plain.clone()),
            Some(mapping::entities(explanation, users)?),
        ),
    };
    let (close_period, close_date) = match poll.closing {
        None => (None, None),
        Some(Closing::AfterSeconds(n)) => (Some(n as i32), None),
        Some(Closing::AtUnixTime(n)) => (None, Some(i32::try_from(n).map_err(invalid)?)),
    };
    Ok(tl::types::InputMediaPoll {
        poll: tl::types::Poll {
            id: 0,
            closed: poll.closed,
            public_voters: !poll.anonymous,
            multiple_choice: poll.multiple_answers,
            quiz: poll.quiz(),
            open_answers: poll.allow_adding_options,
            revoting_disabled: !poll.revoting(),
            shuffle_answers: poll.shuffle_answers,
            hide_results_until_close: poll.hide_results_until_close,
            creator: true,
            subscribers_only: poll.members_only,
            question: formatted(&poll.question)?,
            answers: poll
                .choices
                .iter()
                .enumerate()
                .map(|(index, choice)| {
                    Ok(tl::types::InputPollAnswer {
                        text: formatted(&choice.text)?,
                        media: media.remove(&AttachmentSlot::Choice(index)),
                    }
                    .into())
                })
                .collect::<Result<Vec<_>>>()?,
            close_period,
            close_date,
            countries_iso2: (!poll.countries.is_empty()).then(|| poll.countries.clone()),
            hash: 0,
        }
        .into(),
        correct_answers,
        attached_media: media.remove(&AttachmentSlot::Description),
        solution,
        solution_entities,
        solution_media: media.remove(&AttachmentSlot::Explanation),
    })
}

impl GrammersTransport {
    pub(super) async fn poll_input(
        &self,
        scope: &Scope,
        poll: &Outgoing,
        progress: &mut crate::transfer::upload::Batch,
    ) -> Result<tl::enums::InputMedia> {
        validate(scope, poll)?;
        let mut users = BTreeMap::new();
        for text in poll.texts() {
            for entity in &text.entities {
                if let EntityKind::Mention { user } = entity.kind
                    && !users.contains_key(&user)
                {
                    let peer = self.resolver.resolve(Peer::User(user.0)).await?;
                    users.insert(user, mapping::input_user(peer, user)?);
                }
            }
        }
        self.prepare_poll(scope, poll, progress, &users).await
    }
}
