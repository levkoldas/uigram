use std::{sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use super::{
    AlbumTemplate, BroadcastError, Broadcaster, Delivery, ForwardTemplate, RecipientCommand,
    RecipientIds, Request,
};
use crate::{
    album,
    engine::CampaignRecipientOutcome,
    forwarding,
    inbox::RetrySchedule,
    model::{BotId, Scope, Target},
    operation,
    store::{OperationId, PayloadSizeError, check_broadcast_evidence},
    transport::TransportError,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Domain {
    Album,
    Forward,
}

/// Exact available evidence when an operation cannot advance. Raw payloads and
/// private content are omitted from Debug; inspect them deliberately when resolving.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub enum Evidence {
    Album(Box<Result<album::Outcome, TransportError>>),
    Forward(Box<Result<forwarding::Outcome, TransportError>>),
}
impl std::fmt::Debug for Evidence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Album(_) => "Evidence::Album(..)",
            Self::Forward(_) => "Evidence::Forward(..)",
        })
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
enum OmittedEvidence {
    Confirmed([u8; 32]),
    Forbidden([u8; 32]),
    NotDispatched,
    Uncertain,
}

impl std::fmt::Debug for OmittedEvidence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OmittedEvidence(..)")
    }
}

impl OmittedEvidence {
    fn from_result<R: operation::Outcome>(result: &Result<R, TransportError>) -> Option<Self> {
        match result {
            Ok(outcome) if outcome.complete() => {
                // If the exact response cannot be serialized, keep it unresolved
                // without a proof rather than accepting a replacement.
                Self::receipt_digest(outcome).map(Self::Confirmed)
            }
            Err(TransportError::Forbidden(reason)) => {
                Some(Self::Forbidden(Self::reason_digest(reason)))
            }
            Err(TransportError::Uncertain(_) | TransportError::NotModified) => {
                Some(Self::Uncertain)
            }
            Err(_) => Some(Self::NotDispatched),
            Ok(_) => None,
        }
    }

    fn receipt_digest(outcome: &impl operation::Outcome) -> Option<[u8; 32]> {
        crate::codec::json_digest(outcome, usize::MAX).ok()
    }

    fn reason_digest(reason: &str) -> [u8; 32] {
        Sha256::digest(reason.as_bytes()).into()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Blockage {
    pub domain: Domain,
    pub command: OperationId,
    pub attempt: OperationId,
    pub evidence: Option<Evidence>,
    /// The optional evidence exceeded its configured bound or could not be encoded.
    /// Omission alone never authorizes replay. A compact proof can verify a
    /// terminal result or preserve a transport failure's delivery classification.
    #[serde(default)]
    pub evidence_omitted: bool,
    #[serde(
        default,
        rename = "omitted_terminal",
        skip_serializing_if = "Option::is_none"
    )]
    omitted_evidence: Option<OmittedEvidence>,
}
impl Blockage {
    pub(super) fn bound_evidence(&mut self, max_bytes: usize) -> Result<(), BroadcastError> {
        let Some(evidence) = &self.evidence else {
            return Ok(());
        };
        match check_broadcast_evidence(evidence, max_bytes) {
            Ok(()) => return Ok(()),
            Err(PayloadSizeError::TooDeep)
                if crate::codec::check_size(evidence, max_bytes).is_ok() =>
            {
                return Err(BroadcastError::Invalid(
                    "resolution evidence exceeds record nesting limit".into(),
                ));
            }
            Err(_) => {}
        }
        self.omitted_evidence = match evidence {
            Evidence::Album(result) => OmittedEvidence::from_result(result),
            Evidence::Forward(result) => OmittedEvidence::from_result(result),
        };
        self.evidence = None;
        self.evidence_omitted = true;
        Ok(())
    }

    pub(super) fn validate(
        &self,
        request: &Request,
        target: &Target,
        id: Option<OperationId>,
        ids: &mut RecipientIds<'_>,
    ) -> Result<(), TransportError> {
        let invalid = || {
            TransportError::Invalid(
                "broadcast resolution evidence does not match its active command".into(),
            )
        };
        if self.attempt.0.is_nil()
            || self.evidence_omitted && self.evidence.is_some()
            || !self.evidence_omitted && self.omitted_evidence.is_some()
            || !matches!(
                (self.domain, &request.delivery),
                (Domain::Album, Delivery::Album(_)) | (Domain::Forward, Delivery::Forward(_))
            )
        {
            return Err(invalid());
        }
        let id = id.map_or_else(|| ids.operation_id(target), Ok)?;
        if self.command != id {
            return Err(invalid());
        }
        // Only a successful receipt embeds the command and needs a full intent comparison.
        match (&request.delivery, &self.evidence) {
            (_, None) => {}
            (Delivery::Album(template), Some(Evidence::Album(result))) => {
                if let Ok(outcome) = result.as_ref() {
                    let scope = request.build_recipient_scope(target.clone(), ids)?;
                    if !matches_album(&outcome.command, id, &scope, template) {
                        return Err(invalid());
                    }
                    outcome.validate_evidence()?;
                    operation::Outcome::validate_attempt(outcome, self.attempt)?;
                }
            }
            (Delivery::Forward(template), Some(Evidence::Forward(result))) => {
                if let Ok(outcome) = result.as_ref() {
                    if !matches_forward(&outcome.command, id, ids.control().bot, target, template) {
                        return Err(invalid());
                    }
                    outcome.validate()?;
                    operation::Outcome::validate_attempt(outcome, self.attempt)?;
                }
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

// Match the same full intent generated by Request without cloning its payload.
fn matches_album(
    command: &album::Command,
    expected_id: OperationId,
    expected_scope: &Scope,
    template: &AlbumTemplate,
) -> bool {
    let album::Command {
        id,
        scope,
        protocol,
        items,
        options,
        native,
    } = command;
    let AlbumTemplate {
        protocol: expected_protocol,
        items: expected_items,
        options: expected_options,
        native: expected_native,
    } = template;
    *id == expected_id
        && scope == expected_scope
        && protocol == expected_protocol
        && items == expected_items
        && options == expected_options
        && native == expected_native
}

fn matches_forward(
    command: &forwarding::Command,
    expected_id: OperationId,
    expected_bot: BotId,
    target: &Target,
    template: &ForwardTemplate,
) -> bool {
    let forwarding::Command {
        id,
        bot,
        source,
        destination,
        messages,
        silent,
        protect_content,
        operation,
    } = command;
    let ForwardTemplate {
        source: expected_source,
        messages: expected_messages,
        silent: expected_silent,
        protect_content: expected_protect_content,
        operation: expected_operation,
    } = template;
    *id == expected_id
        && *bot == expected_bot
        && destination == target
        && source == expected_source
        && messages == expected_messages
        && silent == expected_silent
        && protect_content == expected_protect_content
        && operation == expected_operation
}

pub(super) struct Albums {
    journal: Arc<album::Journal>,
    transport: Arc<dyn album::Transport>,
}
pub(super) struct Forwards {
    journal: Arc<forwarding::journal::Journal>,
    transport: Arc<dyn forwarding::Transport>,
}

pub(super) enum Completion {
    Delivered,
    Partial(Option<String>),
    Skipped,
    Forbidden(Option<String>),
}
pub(super) enum Dispatch {
    Complete(Completion),
    Blocked(Blockage),
}

fn completion(delivered: usize, requested: usize) -> Completion {
    if delivered == requested {
        Completion::Delivered
    } else if delivered == 0 {
        Completion::Skipped
    } else {
        Completion::Partial(None)
    }
}

fn domain_error<R: operation::Outcome>(
    error: operation::Error<R>,
    domain: Domain,
    command: OperationId,
    evidence: impl FnOnce(Box<Result<R, TransportError>>) -> Evidence,
) -> Result<Dispatch, operation::Error<R>> {
    let (attempt, outcome) = match error {
        operation::Error::Transport(TransportError::Forbidden(reason)) => {
            return Ok(Dispatch::Complete(Completion::Forbidden(Some(reason))));
        }
        operation::Error::InFlight(attempt) => (attempt, None),
        operation::Error::Uncertain { attempt, partial } => {
            (attempt, partial.map(|value| Box::new(Ok(*value))))
        }
        operation::Error::OutcomeNotStored {
            attempt, outcome, ..
        } => (attempt, Some(outcome)),
        other => return Err(other),
    };
    Ok(Dispatch::Blocked(Blockage {
        domain,
        command,
        attempt,
        evidence: outcome.map(evidence),
        evidence_omitted: false,
        omitted_evidence: None,
    }))
}

enum Resume {
    Retry,
    Complete(Completion),
    Refused,
}

fn resolved<C: operation::Command>(
    snapshot: operation::Snapshot<C>,
    blocked: &Blockage,
    known: Option<&Result<C::Outcome, TransportError>>,
    completion: impl FnOnce(&C::Outcome) -> Completion,
) -> Option<Resume> {
    use operation::{Outcome, Status};

    // The caller matched the exact command. Settling another occurrence of it
    // is not proof about this frozen attempt.
    if snapshot.attempt != blocked.attempt {
        return None;
    }
    if blocked.evidence_omitted {
        // Omitted partial receipts (or receipts that cannot be committed to)
        // still fail closed. Transport errors have no positive member evidence.
        return match (blocked.omitted_evidence.as_ref()?, snapshot.status) {
            (OmittedEvidence::Confirmed(digest), Status::Confirmed { outcome })
                if OmittedEvidence::receipt_digest(outcome.as_ref()) == Some(*digest) =>
            {
                Some(Resume::Complete(completion(&outcome)))
            }
            (OmittedEvidence::Forbidden(digest), Status::Forbidden { reason })
                if OmittedEvidence::reason_digest(&reason) == *digest =>
            {
                Some(Resume::Complete(Completion::Forbidden(Some(reason))))
            }
            (OmittedEvidence::Forbidden(_), Status::Ready { retry_at })
                if retry_at == Default::default() =>
            {
                Some(Resume::Complete(Completion::Forbidden(None)))
            }
            (
                OmittedEvidence::NotDispatched | OmittedEvidence::Uncertain,
                Status::Ready { .. } | Status::Throttled { .. },
            ) => Some(Resume::Retry),
            (
                evidence @ (OmittedEvidence::NotDispatched | OmittedEvidence::Uncertain),
                Status::Confirmed { outcome },
            ) if matches!(evidence, OmittedEvidence::Uncertain) || !outcome.has_deliveries() => {
                Some(Resume::Complete(completion(&outcome)))
            }
            _ => None,
        };
    }
    let receipt = known.and_then(|outcome| outcome.as_ref().ok());
    match snapshot.status {
        // The outcome CAS may have failed before the journal learned any of
        // the facts that the campaign retained. A reviewed NotSent settles
        // non-delivery, but must not erase a known definite refusal.
        Status::Ready { retry_at }
            if retry_at == Default::default()
                && matches!(known, Some(Err(TransportError::Forbidden(_)))) =>
        {
            Some(Resume::Refused)
        }
        Status::Ready { .. } | Status::Throttled { .. } => {
            (!matches!(known, Some(Err(TransportError::Forbidden(_))))
                && receipt.is_none_or(|receipt| !receipt.complete() && !receipt.has_deliveries()))
            .then_some(Resume::Retry)
        }
        Status::Confirmed { outcome } => {
            let consistent = match known {
                None | Some(Err(TransportError::Uncertain(_) | TransportError::NotModified)) => true,
                Some(Err(TransportError::Forbidden(_))) => false,
                // A definite non-dispatch cannot be reconciled with a delivery.
                Some(Err(_)) => !outcome.has_deliveries(),
                Some(Ok(receipt)) if receipt.complete() => outcome.as_ref() == receipt,
                Some(Ok(receipt)) => outcome.preserves(receipt),
            };
            consistent.then(|| Resume::Complete(completion(&outcome)))
        }
        Status::Forbidden { reason } => known
            .is_none_or(
                |known| matches!(known, Err(TransportError::Forbidden(expected)) if expected == &reason),
            )
            .then_some(Resume::Complete(Completion::Forbidden(Some(reason)))),
        _ => None,
    }
}

impl Broadcaster {
    pub(super) async fn resume_resolution(
        &self,
        control: &Scope,
        progress: &mut super::Progress,
        blocked: Blockage,
        cancel: &CancellationToken,
    ) -> Result<(), BroadcastError> {
        let active = progress
            .active
            .as_ref()
            .expect("validated blocked recipient");
        self.validate_backend(control.bot, &progress.request.delivery)?;
        let resolved = match &progress.request.delivery {
            Delivery::Album(template) => {
                let backend = self.albums.as_ref().expect("validated album backend");
                let known = match &blocked.evidence {
                    Some(Evidence::Album(result)) => Some(result.as_ref()),
                    _ => None,
                };
                match backend
                    .journal
                    .inspect_id(control.bot, blocked.command, cancel)
                    .await?
                {
                    Some(snapshot) => {
                        let scope = progress.request.build_recipient_scope(
                            active.target.clone(),
                            &mut RecipientIds::new(control),
                        )?;
                        if !matches_album(&snapshot.command, blocked.command, &scope, template) {
                            return Err(album::Error::Conflict.into());
                        }
                        resolved(snapshot, &blocked, known, |outcome| {
                            completion(outcome.deliveries.len(), template.items.len())
                        })
                    }
                    None => None,
                }
            }
            Delivery::Forward(template) => {
                let backend = self
                    .forwards
                    .as_ref()
                    .expect("validated forwarding backend");
                let known = match &blocked.evidence {
                    Some(Evidence::Forward(result)) => Some(result.as_ref()),
                    _ => None,
                };
                match backend
                    .journal
                    .inspect_id(control.bot, blocked.command, cancel)
                    .await?
                {
                    Some(snapshot) => {
                        if !matches_forward(
                            &snapshot.command,
                            blocked.command,
                            control.bot,
                            &active.target,
                            template,
                        ) {
                            return Err(forwarding::journal::Error::Conflict.into());
                        }
                        resolved(snapshot, &blocked, known, |outcome| {
                            completion(outcome.deliveries.len(), template.messages.len())
                        })
                    }
                    None => None,
                }
            }
            Delivery::Screen(_) => None,
        };
        match resolved {
            Some(Resume::Retry) => {}
            Some(Resume::Complete(completion)) => {
                progress.record_completion(completion, self.config.failure_samples);
            }
            Some(Resume::Refused) => {
                let error = match blocked.evidence.expect("validated refusal evidence") {
                    Evidence::Album(result) => (*result).expect_err("retained album refusal"),
                    Evidence::Forward(result) => (*result).expect_err("retained forward refusal"),
                };
                let TransportError::Forbidden(reason) = error else {
                    unreachable!("validated refusal evidence");
                };
                progress.record_completion(
                    Completion::Forbidden(Some(reason)),
                    self.config.failure_samples,
                );
            }
            None => {
                return Err(BroadcastError::Invalid(
                    "resolve the active journal attempt consistently with retained evidence before resuming the campaign".into(),
                ));
            }
        }
        Ok(())
    }

    /// Reuse a durable album journal. Share its persistent store/rate controller
    /// with the engine and adapter to coordinate flood waits across both paths.
    pub fn with_albums(
        mut self,
        journal: Arc<album::Journal>,
        transport: Arc<dyn album::Transport>,
    ) -> Self {
        self.albums = Some(Arc::new(Albums { journal, transport }));
        self
    }
    pub fn with_forwarding(
        mut self,
        journal: Arc<forwarding::journal::Journal>,
        transport: Arc<dyn forwarding::Transport>,
    ) -> Self {
        self.forwards = Some(Arc::new(Forwards { journal, transport }));
        self
    }

    pub(super) fn validate_backend(
        &self,
        bot: BotId,
        delivery: &Delivery,
    ) -> Result<(), BroadcastError> {
        match delivery {
            Delivery::Screen(_) => {}
            Delivery::Album(template) => {
                let backend = self.albums.as_ref().ok_or_else(|| {
                    BroadcastError::Invalid("album broadcast transport is not configured".into())
                })?;
                if backend.transport.bot() != bot
                    || backend.transport.protocol() != template.protocol
                {
                    return Err(BroadcastError::Invalid(
                        "album broadcast bot or protocol mismatch".into(),
                    ));
                }
            }
            Delivery::Forward(template) => {
                let backend = self.forwards.as_ref().ok_or_else(|| {
                    BroadcastError::Invalid(
                        "forward/copy broadcast transport is not configured".into(),
                    )
                })?;
                if backend.transport.bot() != bot
                    || backend.transport.protocol() != template.protocol()
                {
                    return Err(BroadcastError::Invalid(
                        "forward/copy broadcast bot or protocol mismatch".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) async fn dispatch(
        &self,
        command: RecipientCommand,
        screen_intent: Option<[u8; 32]>,
        cancel: &CancellationToken,
    ) -> Result<Dispatch, BroadcastError> {
        match command {
            RecipientCommand::Screen { scope, screen } => {
                use CampaignRecipientOutcome::{Delivered, Refused};
                match self
                    .engine
                    .render_campaign_recipient(
                        &scope,
                        screen,
                        screen_intent.expect("validated campaign screen intent"),
                        cancel,
                    )
                    .await
                {
                    Ok(Delivered) => Ok(Dispatch::Complete(Completion::Delivered)),
                    Ok(Refused { partial, reason }) => Ok(Dispatch::Complete(if partial {
                        Completion::Partial(Some(reason))
                    } else {
                        Completion::Forbidden(Some(reason))
                    })),
                    Err(error) => Err(error.into()),
                }
            }
            RecipientCommand::Album(command) => {
                let backend = self.albums.as_ref().expect("validated album backend");
                match backend
                    .journal
                    .execute_retaining_forbidden(backend.transport.as_ref(), &command, cancel)
                    .await
                {
                    Ok(outcome) => Ok(Dispatch::Complete(completion(
                        outcome.deliveries.len(),
                        command.items.len(),
                    ))),
                    Err(error) => domain_error(error, Domain::Album, command.id, Evidence::Album)
                        .map_err(Into::into),
                }
            }
            RecipientCommand::Forward(command) => {
                let backend = self
                    .forwards
                    .as_ref()
                    .expect("validated forwarding backend");
                match backend
                    .journal
                    .execute_retaining_forbidden(backend.transport.as_ref(), &command, cancel)
                    .await
                {
                    Ok(outcome) => Ok(Dispatch::Complete(completion(
                        outcome.deliveries.len(),
                        command.messages.len(),
                    ))),
                    Err(error) => {
                        domain_error(error, Domain::Forward, command.id, Evidence::Forward)
                            .map_err(Into::into)
                    }
                }
            }
        }
    }
}

pub(super) fn retry_schedule<R: operation::Outcome>(
    error: &operation::Error<R>,
) -> Option<RetrySchedule> {
    use crate::store::StoreError;
    use operation::Error;
    match error {
        Error::Deferred(deadline)
        | Error::CooldownNotPublished {
            retry_at: deadline, ..
        }
        | Error::Transport(
            TransportError::FloodWait(deadline) | TransportError::QuotaWait(deadline),
        ) => Some(RetrySchedule::At(*deadline)),
        Error::Cancelled
        | Error::Store(
            StoreError::Unavailable(_)
            | StoreError::Busy { .. }
            | StoreError::Conflict
            | StoreError::LeaseLost,
        )
        | Error::Transport(TransportError::Retryable(_)) => {
            Some(RetrySchedule::After(Duration::from_secs(1)))
        }
        Error::Rate(error) if error.is_retryable() => {
            Some(RetrySchedule::After(Duration::from_secs(1)))
        }
        _ => None,
    }
}

#[cfg(all(test, any(feature = "archive", feature = "redb")))]
mod tests {
    use super::*;
    use crate::{
        broadcast::{Failure, Progress, Recipient, Status},
        event::RawFormat,
        model::{MessageId, Peer, UserId},
        store::{Record, State, Store},
        transport::RawResponse,
    };
    use uuid::Uuid;

    #[tokio::test]
    async fn blocked_forward_keeps_receipt_and_failure_prefix_across_storage() {
        let base = Scope::private(BotId(1), UserId(42));
        let request = Request {
            id: Uuid::from_u128(1),
            source: "audience".into(),
            snapshot: serde_json::json!({"max": u64::MAX, "offset": -0.0}),
            delivery: Delivery::Forward(ForwardTemplate {
                source: Peer::Channel(43),
                messages: vec![MessageId(1), MessageId(2)],
                silent: false,
                protect_content: false,
                operation: forwarding::Operation::Native {
                    mode: forwarding::NativeMode::Forward,
                    options: forwarding::NativeOptions::default(),
                },
            }),
        };
        let control = Broadcaster::control_scope(&base, request.id);
        let active = Recipient {
            key: "second".into(),
            target: Scope::private(base.bot, UserId(44)).target,
        };
        let RecipientCommand::Forward(command) = request
            .for_recipient(&control, active.target.clone())
            .unwrap()
        else {
            panic!("forward request must produce a forward command");
        };
        let command_id = command.id;
        let outcome = forwarding::Outcome {
            command: *command,
            deliveries: vec![forwarding::Delivery {
                source: Some(MessageId(1)),
                destination: MessageId(50),
            }],
            unresolved: vec![MessageId(2)],
            not_sent: vec![],
            skipped: None,
            raw: RawResponse {
                format: RawFormat::Mtproto { layer: 1 },
                bytes: bytes::Bytes::from_static(b"\x9f\xff\x00\xf0"),
            },
        };
        outcome.validate().unwrap();
        let record = Record {
            state: State {
                broadcast: Some(Box::new(Progress {
                    request,
                    status: Status::AwaitingResolution,
                    cursor: Some("first".into()),
                    delivered: 0,
                    forbidden: 1,
                    partial: 0,
                    skipped: 0,
                    active: Some(active),
                    active_is_last: true,
                    blocked: Some(Blockage {
                        domain: Domain::Forward,
                        command: command_id,
                        attempt: OperationId(Uuid::from_u128(2)),
                        evidence: Some(Evidence::Forward(Box::new(Ok(outcome)))),
                        evidence_omitted: false,
                        omitted_evidence: None,
                    }),
                    failures: vec![Failure {
                        recipient: "first".into(),
                        reason: "recipient refused".into(),
                    }],
                })),
                ..State::default()
            },
            ..Record::default()
        };
        #[cfg(feature = "archive")]
        {
            use crate::store::{MemoryStore, archive};
            let source = MemoryStore::default();
            assert!(
                source
                    .compare_exchange(&control, None, &record, None)
                    .await
                    .unwrap()
            );
            let config = archive::Config::default();
            let cancel = tokio_util::sync::CancellationToken::new();
            let mut bytes = Vec::new();
            archive::export(&source, &mut bytes, &config, &cancel)
                .await
                .unwrap();
            let mut prepared = archive::prepare(bytes.as_slice(), &config, &cancel)
                .await
                .unwrap();
            let destination = MemoryStore::default();
            prepared.apply(&destination, &cancel).await.unwrap();
            let restored = destination.load(&control).await.unwrap().unwrap();
            assert_eq!(restored.state.broadcast, record.state.broadcast);
        }

        #[cfg(feature = "redb")]
        {
            use crate::store::RedbStore;

            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("campaign");
            let store = RedbStore::open(&path).unwrap();
            assert!(
                store
                    .compare_exchange(&control, None, &record, None)
                    .await
                    .unwrap()
            );
            drop(store);
            let store = RedbStore::open(&path).unwrap();
            let restored = store.load(&control).await.unwrap().unwrap();
            assert_eq!(restored.state.broadcast, record.state.broadcast);
        }
    }
}
