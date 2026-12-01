use super::*;
use crate::store::{RecordChange, WriteDeadline, check_broadcast_evidence};

enum Publication<'a> {
    Authorize,
    Progress(&'a mut Progress),
    Finish(&'a mut Progress),
}

struct Checkpoint<'a> {
    status: Status,
    cursor: Option<String>,
    delivered: u64,
    forbidden: u64,
    partial: u64,
    skipped: u64,
    active: Option<Recipient>,
    active_is_last: bool,
    blocked: Option<Blockage>,
    new_failures: &'a mut Vec<Failure>,
}

impl Checkpoint<'_> {
    fn swap_owned(&mut self, progress: &mut Progress) {
        std::mem::swap(&mut self.cursor, &mut progress.cursor);
        std::mem::swap(&mut self.active, &mut progress.active);
        std::mem::swap(&mut self.blocked, &mut progress.blocked);
    }
}

impl Broadcaster {
    pub(super) fn validate_progress(
        &self,
        progress: &Progress,
        ids: &mut RecipientIds<'_>,
    ) -> Result<Option<OperationId>, BroadcastError> {
        let scope = ids.control();
        progress.request.validate_control(scope)?;
        let corrupt =
            || StoreError::Corrupt("invalid broadcast progress or resolution identity".into());
        let completed = progress.completed_recipients().ok_or_else(corrupt)?;
        let cursor = progress.cursor.as_deref();
        let active = progress.active.as_ref();
        let blocked = progress.blocked.as_ref();
        if cursor.is_some() != (completed != 0)
            || cursor.is_some_and(|key| !self.valid_key_after(key, None))
            || !self.valid_failure_samples(progress, cursor)
            || progress.status == Status::AwaitingResolution && blocked.is_none()
            || progress.status == Status::Running && blocked.is_some()
            || progress.status == Status::Complete && active.is_some()
            || match active {
                Some(active) => completed == u64::MAX || !self.valid_key_after(&active.key, cursor),
                None => blocked.is_some() || progress.active_is_last,
            }
        {
            return Err(corrupt().into());
        }
        progress.request.validate_submission(scope.bot)?;
        self.check_request_bound(&progress.request)?;
        let Some(active) = active else {
            return Ok(None);
        };
        let id = progress.request.validate_recipient(&active.target, ids)?;
        let Some(blocked) = blocked else {
            return Ok(id);
        };
        blocked
            .validate(&progress.request, &active.target, id, ids)
            .map_err(|_| corrupt())?;
        if let Some(evidence) = &blocked.evidence {
            check_broadcast_evidence(evidence, self.config.max_evidence_bytes).map_err(
                |error| match error {
                    PayloadSizeError::TooDeep => BroadcastError::Store(corrupt()),
                    _ => BroadcastError::Invalid(
                        "stored resolution evidence exceeds the configured limit".into(),
                    ),
                },
            )?;
        }
        Ok(None)
    }

    fn valid_failure_samples(&self, progress: &Progress, cursor: Option<&str>) -> bool {
        let samples = &progress.failures;
        let Some(last) = samples.last() else {
            return true;
        };
        if samples.len() > MAX_FAILURE_SAMPLES
            || samples.len() as u64 > progress.forbidden.saturating_add(progress.partial)
            || cursor.is_none_or(|cursor| last.recipient.as_str() > cursor)
        {
            return false;
        }
        let mut previous = None;
        for sample in samples {
            if !self.valid_key_after(&sample.recipient, previous)
                || sample
                    .reason
                    .chars()
                    .nth(MAX_FAILURE_REASON_CHARS)
                    .is_some()
            {
                return false;
            }
            previous = Some(&sample.recipient);
        }
        true
    }

    fn valid_key_after(&self, key: &str, previous: Option<&str>) -> bool {
        !key.is_empty()
            && key.len() <= self.config.max_cursor_bytes
            && previous.is_none_or(|previous| key > previous)
    }

    fn validate_page(
        &self,
        progress: &Progress,
        recipients: &mut [Recipient],
        recipient_ids: &mut RecipientIds<'_>,
    ) -> Result<std::vec::IntoIter<OperationId>, BroadcastError> {
        let Some(first) = recipients.first() else {
            return Ok(Vec::new().into_iter());
        };
        let count = recipients.len();
        let mut previous = progress.cursor.as_deref();
        if !unique_destinations(recipients) {
            return Err(BroadcastError::Invalid(
                "source destinations must be unique within a page".into(),
            ));
        }
        // Only albums and multi-message native forwards need the operation ID
        // for collision checks. Reuse their validated IDs in page order.
        let mut ids = None;
        let mut scope = progress
            .request
            .build_recipient_scope(first.target.clone(), recipient_ids)?;
        for recipient in recipients {
            if !self.valid_key_after(&recipient.key, previous) {
                return Err(BroadcastError::Invalid("source keys must advance".into()));
            }
            // Reuse the viewport without copying the complete target into a
            // fresh scope for each row. Always restore the owned audience row.
            std::mem::swap(&mut scope.target, &mut recipient.target);
            let id = progress
                .request
                .validate_recipient_scope(&scope, recipient_ids);
            std::mem::swap(&mut scope.target, &mut recipient.target);
            if let Some(id) = id? {
                ids.get_or_insert_with(|| Vec::with_capacity(count))
                    .push(id);
            }
            previous = Some(&recipient.key);
        }
        Ok(ids.unwrap_or_default().into_iter())
    }

    /// A frozen recipient and its dispatch authorization share one CAS. The
    /// control scope has no renderer work to settle between these operations.
    async fn checkpoint(
        &self,
        context: &Context,
        revision: u64,
        publication: Publication<'_>,
        saved_failures: &mut usize,
        cancel: &CancellationToken,
    ) -> Result<u64, HandlerError> {
        if cancel.is_cancelled() {
            return Err(self.handler_error(EngineError::Cancelled.into()));
        }
        let budget = self
            .engine
            .storage_budget("broadcast checkpoint timed out")
            .map_err(|error| self.handler_error(error.into()))?;
        let persisted = *saved_failures;
        let (progress, finish, job) = match publication {
            Publication::Authorize => (None, false, None),
            Publication::Progress(progress) => (Some(progress), false, None),
            Publication::Finish(progress) => {
                let job = match progress.status {
                    Status::Running => Some(next_job(progress.request.id)),
                    Status::AwaitingResolution => Some(Mutation::Cancel(job_id())),
                    _ => None,
                };
                (Some(progress), true, job)
            }
        };
        let fields = progress.map(|progress| Checkpoint {
            status: progress.status,
            cursor: if finish {
                progress.cursor.take()
            } else {
                progress.cursor.clone()
            },
            delivered: progress.delivered,
            forbidden: progress.forbidden,
            partial: progress.partial,
            skipped: progress.skipped,
            active: if finish {
                progress.active.take()
            } else {
                progress.active.clone()
            },
            active_is_last: progress.active_is_last,
            blocked: progress.blocked.take(),
            new_failures: &mut progress.failures,
        });
        let new_failures = fields
            .as_ref()
            .map_or(0, |fields| fields.new_failures.len());
        let scope = &context.envelope.scope;
        let acknowledge = self.engine.repository().decide_owned_before(
            scope,
            fields,
            budget,
            Some((cancel, || BroadcastError::from(EngineError::Cancelled))),
            |record, fields| {
                let view = record.view();
                view.handoff.require_available(scope)?;
                let now = self.clock.now();
                if let Some(lease) = view.lease
                    && lease.expires_at_ms > now
                {
                    return Err(StoreError::Busy {
                        until_ms: lease.expires_at_ms,
                    });
                }
                let lease =
                    view.inbox
                        .authorize_commit(context.fence, Some(&context.envelope.id), now)?;
                if view.state_revision != revision {
                    return Err(StoreError::Conflict);
                }
                require_control_state(view.state)?;
                let next_revision = if let Some(fields) = fields {
                    let record = record.to_mut();
                    let next_revision = revision
                        .checked_add(1)
                        .ok_or_else(|| StoreError::Invalid("state revision overflow".into()))?;
                    let generation = record
                        .state
                        .generation
                        .checked_add(1)
                        .ok_or_else(|| StoreError::Invalid("generation exhausted".into()))?;
                    let stored = record
                        .state
                        .broadcast
                        .as_deref_mut()
                        .filter(|stored| stored.failures.len() == persisted)
                        .ok_or_else(|| StoreError::Corrupt("invalid broadcast progress".into()))?;
                    fields.swap_owned(stored);
                    stored.status = fields.status;
                    stored.delivered = fields.delivered;
                    stored.forbidden = fields.forbidden;
                    stored.partial = fields.partial;
                    stored.skipped = fields.skipped;
                    stored.active_is_last = fields.active_is_last;
                    stored.failures.append(fields.new_failures);
                    record.state.generation = generation;
                    record.state_revision = next_revision;
                    if finish {
                        self.engine.apply_jobs(&mut record.inbox, job.as_slice())?;
                        self.engine
                            .retain_event(&mut record.state, context.envelope.id.clone());
                    }
                    next_revision
                } else {
                    revision
                };
                let expires_at = lease.expires_at_ms;
                let deadline = WriteDeadline::from_clock(&self.clock, expires_at)?;
                Ok(RecordChange::Fenced((next_revision, expires_at), deadline))
            },
            |mut record, fields| {
                if let Some(fields) = fields {
                    let mut attempted = record
                        .state
                        .broadcast
                        .take()
                        .expect("progress checkpoint proposal");
                    fields.swap_owned(&mut attempted);
                    fields
                        .new_failures
                        .extend(attempted.failures.drain(persisted..));
                }
            },
        );
        let (revision, expires_at) = acknowledge
            .await
            .map_err(|error| self.handler_error(error))?;
        // A late acknowledgement can persist a completed prefix, but cannot
        // authorize dispatch to the next recipient.
        if cancel.is_cancelled() {
            return Err(self.handler_error(EngineError::Cancelled.into()));
        }
        budget
            .check()
            .map_err(|error| self.handler_error(error.into()))?;
        if self.clock.now() >= expires_at {
            return Err(self.handler_error(StoreError::LeaseLost.into()));
        }
        *saved_failures += new_failures;
        Ok(revision)
    }

    pub(super) async fn process(&self, context: &Context) -> Result<(), HandlerError> {
        let Event::Internal { name, payload } = &context.envelope.event else {
            return Err(HandlerError::Rejected(
                "expected internal broadcast continuation".into(),
            ));
        };
        if name != EVENT {
            return Err(HandlerError::Rejected("unknown broadcast event".into()));
        }
        // A copied event name or payload is not a scheduler occurrence.
        if context.job_id.as_ref().is_none_or(|job| job.0 != KEY) {
            return Ok(());
        }
        let scope = &context.envelope.scope;
        let snapshot = self
            .read_control(scope, &context.cancel)
            .await
            .map_err(|error| self.handler_error(error))?;
        // The previous batch may have committed even if its handler never
        // received the acknowledgement. Do not dispatch the next batch under
        // the old event's receipt.
        if snapshot
            .state()
            .applied_events
            .contains(&context.envelope.id)
        {
            return Ok(());
        }
        let record = snapshot.view();
        record
            .handoff
            .require_available(scope)
            .map_err(|error| self.handler_error(error.into()))?;
        record
            .inbox
            .authorize_commit(context.fence, Some(&context.envelope.id), self.clock.now())
            .map_err(|error| self.handler_error(error.into()))?;
        let entry = record.inbox.queue.front().expect("authorized inbox head");
        // Neither the job hint nor the caller's envelope can substitute for
        // the durable scheduler occurrence.
        if entry.job.as_ref().is_none_or(|job| job.id.0 != KEY) {
            return Ok(());
        }
        if entry.envelope.event != context.envelope.event {
            return Err(HandlerError::Rejected(
                "broadcast continuation does not match the inbox claim".into(),
            ));
        }
        let id = Uuid::deserialize(payload.as_ref())
            .map_err(|_| HandlerError::Rejected("invalid broadcast identity".into()))?;
        require_control_state(snapshot.state())
            .map_err(|error| self.handler_error(error.into()))?;
        // Move the stored campaign out once the control record is no longer needed.
        let mut revision = snapshot.revision();
        let mut progress_writes = u64::MAX - revision.max(snapshot.state().generation);
        let progress = snapshot.into_state().broadcast;
        let mut recipient_ids = RecipientIds::new(scope);
        let (mut progress, mut active_id) = self
            .load_progress(progress, &mut recipient_ids)
            .map_err(|error| self.handler_error(error))?;
        if progress.request.id != id {
            return Err(HandlerError::Rejected(
                "broadcast continuation does not match the campaign".into(),
            ));
        }
        if progress.status != Status::Running {
            return Ok(());
        }
        let progress_exhausted =
            || HandlerError::Rejected("broadcast progress checkpoint exhausted".into());
        if progress_writes == 0 {
            return Err(progress_exhausted());
        }
        self.validate_backend(scope.bot, &progress.request.delivery)
            .map_err(|error| self.handler_error(error))?;
        let mut recipients = Vec::new().into_iter();
        let mut ids = Vec::new().into_iter();
        let mut page_done = false;
        let mut screen_intent = None;
        let mut saved_failures = progress.failures.len();
        // A worker only needs to carry newly collected samples. Each proposal
        // already owns the prefix it loaded at the expected revision.
        progress.failures.clear();
        let mut remaining = u64::MAX - progress.completed_recipients().expect("validated counters");
        for batch_left in (1..=self.config.batch_size).rev() {
            let freeze = progress.active.is_none();
            if freeze {
                if recipients.as_slice().is_empty() {
                    let source = self.sources.get(&progress.request.source).ok_or_else(|| {
                        HandlerError::Rejected("broadcast source is not registered".into())
                    })?;
                    // Reserve the final checkpoint before requesting new rows.
                    // At either limit, probe for an empty terminal page only.
                    let capacity = remaining.min(progress_writes - 1);
                    let limit = (batch_left as u64).min(capacity.max(1)) as usize;
                    let mut page = tokio::select! { biased;
                        _ = context.cancel.cancelled() => {
                            return Err(self.handler_error(EngineError::Cancelled.into()));
                        }
                        result = source.page(
                            &progress.request.snapshot,
                            progress.cursor.as_deref(),
                            limit,
                        ) => result?,
                    };
                    if context.cancel.is_cancelled() {
                        return Err(self.handler_error(EngineError::Cancelled.into()));
                    }
                    if page.recipients.len() > limit || page.recipients.is_empty() && !page.done {
                        return Err(HandlerError::Rejected(
                            "source returned an oversized or non-progressing page".into(),
                        ));
                    }
                    if page.recipients.len() as u64 > remaining {
                        return Err(HandlerError::Rejected("broadcast counter exhausted".into()));
                    }
                    if progress_writes == 1 && !page.recipients.is_empty() {
                        return Err(progress_exhausted());
                    }
                    ids = self
                        .validate_page(&progress, &mut page.recipients, &mut recipient_ids)
                        .map_err(|error| self.handler_error(error))?;
                    page_done = page.done;
                    recipients = page.recipients.into_iter();
                }
                let Some(recipient) = recipients.next() else {
                    // An empty page is valid only if the source is exhausted.
                    progress.status = Status::Complete;
                    break;
                };
                progress.active = Some(recipient);
                progress.active_is_last = page_done && recipients.as_slice().is_empty();
                active_id = ids.next();
            }
            if screen_intent.is_none()
                && let Delivery::Screen(screen) = &progress.request.delivery
            {
                screen_intent = Some(
                    crate::codec::json_digest(screen, self.config.max_request_bytes).map_err(
                        |_| {
                            HandlerError::Rejected("could not encode campaign screen intent".into())
                        },
                    )?,
                );
            }
            let recipient = progress.active.as_ref().expect("active recipient");
            let command = progress
                .request
                .for_validated_recipient(recipient.target.clone(), active_id, &mut recipient_ids)
                .map_err(|error| self.handler_error(error.into()))?;
            revision = self
                .checkpoint(
                    context,
                    revision,
                    if freeze {
                        Publication::Progress(&mut progress)
                    } else {
                        Publication::Authorize
                    },
                    &mut saved_failures,
                    &context.cancel,
                )
                .await?;
            progress_writes -= u64::from(freeze);
            match self
                .dispatch(command, screen_intent, &context.cancel)
                .await
                .map_err(|error| self.handler_error(error))?
            {
                Dispatch::Complete(completion) => {
                    progress.record_completion(
                        completion,
                        self.config.failure_samples.saturating_sub(saved_failures),
                    );
                }
                Dispatch::Blocked(mut blocked) => {
                    // A cancelled handler must not discard receipt evidence
                    // that the recipient journal might not have saved. This
                    // only settles the existing attempt, under the same fence.
                    let settlement = blocked.evidence.as_ref().map(|_| CancellationToken::new());
                    blocked
                        .bound_evidence(self.config.max_evidence_bytes)
                        .map_err(|error| self.handler_error(error))?;
                    progress.status = Status::AwaitingResolution;
                    progress.blocked = Some(blocked);
                    self.checkpoint(
                        context,
                        revision,
                        Publication::Finish(&mut progress),
                        &mut saved_failures,
                        settlement.as_ref().unwrap_or(&context.cancel),
                    )
                    .await?;
                    return Ok(());
                }
            }
            remaining -= 1;
            if progress.status == Status::Complete || progress_writes == 1 {
                // Keep the last writable checkpoint for the completed prefix.
                break;
            }
            if recipients.as_slice().is_empty() {
                if batch_left == 1 {
                    // Finish can atomically checkpoint progress and the next job.
                    break;
                }
                // Preserve the completed prefix before querying another page.
                revision = self
                    .checkpoint(
                        context,
                        revision,
                        Publication::Progress(&mut progress),
                        &mut saved_failures,
                        &context.cancel,
                    )
                    .await?;
                progress_writes -= 1;
            }
            // Otherwise the next freeze commits this cursor and the next
            // recipient together with the dispatch authorization.
        }
        self.checkpoint(
            context,
            revision,
            Publication::Finish(&mut progress),
            &mut saved_failures,
            &context.cancel,
        )
        .await?;
        Ok(())
    }
}
