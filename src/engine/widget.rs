//! Monotonic identity enrichment for an independently established inline widget.
use super::*;
use crate::{
    event::{Envelope, Event, RawFormat},
    receipt::Protocol,
    widget::{Id, Origin, Source},
};

impl Engine {
    /// Record the shared ID from a trusted, authorized widget query for an
    /// already initialized inline message. Resolve the application's owner and
    /// viewport first, just as for inline callbacks. This verifies routing and
    /// protocol provenance, not the sender's authority to change application state.
    ///
    /// Never creates a screen, edits content, or consumes query data/wallet
    /// evidence. A matching ID is an idempotent replay; a conflicting ID fails.
    /// Unknown IDs require a settled render outbox. Queries from shared copies
    /// or with missing destinations cannot establish message identity.
    pub async fn observe_inline_widget(
        &self,
        envelope: &Envelope,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        envelope.validate_scope().map_err(PlanError::from)?;
        let Event::WidgetQuery { query } = &envelope.event else {
            return Err(invalid("widget query required"));
        };
        let Origin::Inline { message, .. } = &query.origin else {
            return Err(invalid("widget identity requires its inline destination"));
        };
        if !matches!(&envelope.scope.target, Target::Inline { id } if id == message)
            || envelope
                .scope
                .owner
                .is_some_and(|owner| owner != query.from)
        {
            return Err(invalid("widget query belongs to another scope or owner"));
        }
        let protocol = match envelope
            .raw
            .as_ref()
            .filter(|raw| !raw.bytes.is_empty())
            .map(|raw| &raw.format)
        {
            Some(RawFormat::Mtproto { layer: 1.. }) => Protocol::Native,
            Some(RawFormat::BotApi) => Protocol::BotApi,
            _ => return Err(invalid("widget query lacks adapter provenance")),
        };
        if query.protocol() != protocol
            || self
                .transport
                .media_protocol()
                .is_some_and(|p| p != protocol)
        {
            return Err(invalid("widget query and renderer use different protocols"));
        }
        let id = query
            .widget
            .as_ref()
            .ok_or_else(|| invalid("widget query lacks a shared ID"))?;
        self.run(
            &envelope.scope,
            None,
            None,
            Some(Reconciliation::WidgetIdentity(id)),
            None,
            cancel,
        )
        .await
    }
}

fn invalid(reason: &str) -> EngineError {
    EngineError::Resolution(reason.into())
}

pub(super) fn bind_identity(
    scope: &Scope,
    state: &mut State,
    id: &Id,
) -> Result<bool, EngineError> {
    let Target::Inline { id: remote } = &scope.target else {
        return Err(invalid("widget identity requires an inline scope"));
    };
    let [observed] = state.observed.as_mut_slice() else {
        return Err(invalid(
            "widget identity requires an independently initialized message",
        ));
    };
    let Content::Widget(value) = &observed.message.content else {
        return Err(invalid("observed message is not a widget"));
    };
    if !matches!(&observed.remote, RemoteMessage::Inline(id) if id == remote)
        || matches!(&value.source, Source::New { definition, .. } if !definition.allow_queries)
        || value.confirm_id(Some(id), None).is_err()
    {
        return Err(invalid("widget query conflicts with observed content"));
    }
    if let Some(known) = &observed.widget {
        return if known == id {
            Ok(false)
        } else {
            Err(invalid("shared widget identity cannot change"))
        };
    }
    if !state.pending.is_empty() {
        return Err(invalid(
            "settle pending rendering before learning a widget ID",
        ));
    }
    state.generation = state
        .generation
        .checked_add(1)
        .ok_or_else(|| EngineError::Configuration("generation exhausted".into()))?;
    observed.widget = Some(id.clone());
    Ok(true)
}
