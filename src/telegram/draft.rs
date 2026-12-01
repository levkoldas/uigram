//! Native live drafts use typing actions, never messages.saveDraft (user drafts).
use futures_util::future::BoxFuture;
use grammers_client::tl;

use super::{GrammersTransport, rich};
use crate::{
    draft::{DraftTransport, Session},
    model::Target,
    text::Text,
    transport::TransportError,
};

/// Entity mentions must already have been resolved with the account's peer cache.
pub fn request(
    session: &Session,
    text: &Text,
    peer: tl::enums::InputPeer,
    entities: Vec<tl::enums::MessageEntity>,
) -> Result<tl::functions::messages::SetTyping, TransportError> {
    crate::draft::validate(session, text)?;
    text_request(session, text, peer, entities)
}

fn text_request(
    session: &Session,
    text: &Text,
    peer: tl::enums::InputPeer,
    entities: Vec<tl::enums::MessageEntity>,
) -> Result<tl::functions::messages::SetTyping, TransportError> {
    let action = tl::types::SendMessageTextDraftAction {
        can_stop: session.options.can_stop,
        keep_on_stop: session.options.keep_on_stop,
        random_id: session.id.get(),
        text: tl::types::TextWithEntities {
            text: text.plain.clone(),
            entities,
        }
        .into(),
    }
    .into();
    typing_request(session, peer, action)
}

/// The supplied rich input must already be validated for this draft session.
pub fn rich_request(
    session: &Session,
    rich_message: tl::enums::InputRichMessage,
    peer: tl::enums::InputPeer,
) -> Result<tl::functions::messages::SetTyping, TransportError> {
    crate::draft::validate_session(session)?;
    let action = tl::types::InputSendMessageRichMessageDraftAction {
        can_stop: session.options.can_stop,
        keep_on_stop: session.options.keep_on_stop,
        random_id: session.id.get(),
        rich_message,
    }
    .into();
    typing_request(session, peer, action)
}

fn typing_request(
    session: &Session,
    peer: tl::enums::InputPeer,
    action: tl::enums::SendMessageAction,
) -> Result<tl::functions::messages::SetTyping, TransportError> {
    let Target::Chat {
        peer: crate::model::Peer::User(user),
        thread,
        ..
    } = session.scope.target
    else {
        unreachable!("validated")
    };
    if !super::mapping::matches_peer(&peer, crate::model::Peer::User(user)) {
        return Err(TransportError::Invalid(
            "resolved draft peer differs from its recipient".into(),
        ));
    }
    Ok(tl::functions::messages::SetTyping {
        peer,
        top_msg_id: thread.map(|id| id.0),
        action,
    })
}

impl DraftTransport for GrammersTransport {
    fn validate_session(&self, session: &Session) -> Result<(), TransportError> {
        if session.scope.bot != self.bot() {
            return Err(TransportError::Invalid(
                "draft belongs to another bot".into(),
            ));
        }
        Ok(())
    }

    fn prepare_rich<'a>(
        &'a self,
        session: &'a Session,
        rich: &'a crate::rich::RichMessage,
    ) -> Result<BoxFuture<'a, Result<(), TransportError>>, TransportError> {
        self.validate_session(session)?;
        crate::draft::validate_session(session)?;
        let validated = rich::inspect(&session.scope, rich, rich::Context::Draft)?;
        self.references
            .validate_media(session.scope.bot, rich.media.values().map(AsRef::as_ref))?;
        Ok(Box::pin(async move {
            let _permit = self
                .permits
                .acquire()
                .await
                .map_err(|_| TransportError::Retryable("transport closed".into()))?;
            let peer = self.peer(&session.scope).await?;
            let mut progress = self.upload_batch(None);
            let (input, _) = validated.prepare(self, &mut progress).await?;
            let request = rich_request(session, input, peer)?;
            if self
                .references
                .execute(
                    self.bot(),
                    super::references::media_sources(
                        rich.media.values().map(|media| media.as_ref()),
                    ),
                    request,
                    self.reference_source.as_ref(),
                    super::references::Draft(self),
                )
                .await?
            {
                progress.succeeded();
                Ok(())
            } else {
                Err(TransportError::Uncertain(
                    "rich draft response did not confirm acceptance".into(),
                ))
            }
        }))
    }

    fn prepare<'a>(
        &'a self,
        session: &'a Session,
        text: &'a Text,
    ) -> Result<BoxFuture<'a, Result<(), TransportError>>, TransportError> {
        self.validate_session(session)?;
        crate::draft::validate(session, text)?;
        Ok(Box::pin(async move {
            let _permit = self
                .permits
                .acquire()
                .await
                .map_err(|_| TransportError::Retryable("transport closed".into()))?;
            let peer = self.peer(&session.scope).await?;
            let users = self.resolve_entity_users(&text.entities).await?;
            let entities = super::mapping::encode_entities(&text.entities, &users)?;
            let request = text_request(session, text, peer, entities)?;
            if self.invoke_render_rpc(None, &request).await? {
                Ok(())
            } else {
                Err(TransportError::Uncertain(
                    "draft response did not confirm acceptance".into(),
                ))
            }
        }))
    }
}
