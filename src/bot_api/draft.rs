//! HTTP live-draft mapping. Completion is handled by the shared engine worker.
use futures_util::future::BoxFuture;
use serde::{Serialize, Serializer, ser::SerializeStruct};
use std::num::NonZeroI64;

use super::{ApiError, Client, EncodedRequest, render};
use crate::{
    draft::{DraftTransport, Session},
    model::{Peer, Target},
    text::Text,
    transport::TransportError,
};

struct DraftBody<'a> {
    chat_id: i64,
    draft_id: NonZeroI64,
    message_thread_id: Option<i32>,
    can_stop: bool,
    keep_on_stop: bool,
    payload: Payload<'a>,
}

enum Payload<'a> {
    Text {
        text: &'a str,
        entities: render::EntityList<'a>,
    },
    Rich {
        rich_message: &'a serde_json::Value,
    },
}

impl Serialize for DraftBody<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let payload_len = match self.payload {
            Payload::Text { .. } => 2,
            Payload::Rich { .. } => 1,
        };
        let mut state = serializer.serialize_struct(
            "Draft",
            4 + usize::from(self.message_thread_id.is_some()) + payload_len,
        )?;
        state.serialize_field("chat_id", &self.chat_id)?;
        state.serialize_field("draft_id", &self.draft_id)?;
        if let Some(thread) = self.message_thread_id {
            state.serialize_field("message_thread_id", &thread)?;
        }
        state.serialize_field("can_stop", &self.can_stop)?;
        state.serialize_field("keep_on_stop", &self.keep_on_stop)?;
        match &self.payload {
            Payload::Text { text, entities } => {
                state.serialize_field("text", text)?;
                state.serialize_field("entities", entities)?;
            }
            Payload::Rich { rich_message } => {
                state.serialize_field("rich_message", rich_message)?
            }
        }
        state.end()
    }
}

impl<'a> DraftBody<'a> {
    fn new(session: &Session, payload: Payload<'a>) -> Self {
        let Target::Chat {
            peer: Peer::User(chat_id),
            thread,
            ..
        } = session.scope.target
        else {
            unreachable!("validated draft route");
        };
        Self {
            chat_id,
            draft_id: session.id,
            message_thread_id: thread.map(|id| id.0),
            can_stop: session.options.can_stop,
            keep_on_stop: session.options.keep_on_stop,
            payload,
        }
    }
}

pub(super) struct Encoded {
    method: &'static str,
    params: Vec<u8>,
}

impl Encoded {
    pub(super) fn into_parts(self) -> (&'static str, Vec<u8>) {
        (self.method, self.params)
    }
}

fn prepare_request<'a>(
    client: &'a Client,
    body: DraftBody<'_>,
) -> Result<BoxFuture<'a, Result<(), TransportError>>, TransportError> {
    let method = match body.payload {
        Payload::Text { .. } => "sendMessageDraft",
        Payload::Rich { .. } => "sendRichMessageDraft",
    };
    let params = client
        .encode(&body)
        .map_err(|error| error.transport_error())?;
    let request = EncodedRequest::Draft(Encoded { method, params });
    Ok(Box::pin(async move {
        let deadline = client
            .request_cutoff()
            .ok_or_else(|| TransportError::Invalid("HTTP request deadline out of range".into()))?;
        client
            .perform_decoded_into(
                request,
                |_, result| {
                    if result.get() == "true" {
                        Ok(())
                    } else {
                        Err(ApiError::Uncertain(
                            "draft response did not confirm acceptance".into(),
                        ))
                    }
                },
                deadline,
                &mut bytes::Bytes::new(),
            )
            .await
            .map_err(|error| error.transport_error())
    }))
}

impl DraftTransport for Client {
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
        crate::draft::validate_rich(session, rich)?;
        super::rich::validate_media(&session.scope, rich, true, false)?;
        let input = super::rich::build(rich)?;
        debug_assert!(
            input.uploads.is_empty(),
            "draft media was validated as file IDs"
        );
        let body = DraftBody::new(
            session,
            Payload::Rich {
                rich_message: &input.value,
            },
        );
        prepare_request(self, body)
    }

    fn prepare<'a>(
        &'a self,
        session: &'a Session,
        text: &'a Text,
    ) -> Result<BoxFuture<'a, Result<(), TransportError>>, TransportError> {
        self.validate_session(session)?;
        crate::draft::validate(session, text)?;
        let body = DraftBody::new(
            session,
            Payload::Text {
                text: &text.plain,
                entities: render::EntityList(&text.entities),
            },
        );
        prepare_request(self, body)
    }
}
