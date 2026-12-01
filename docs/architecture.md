# Architecture

Uigram separates Telegram input, application decisions, and rendering. A `Scope` partitions state and FIFO event processing by bot, destination, optional owner, and viewport. Scoping is not authorization.

1. An adapter normalizes an update into an `Envelope`, retaining source evidence when available. Ingestion admits the event to the `Inbox` before acknowledging upstream. Deduplication is bounded by receipt retention.
2. The runtime claims the scope's head and runs middleware and the handler. Bind event-driven transitions to the current claim. If a decision depends on an earlier state read, use a repository snapshot and `Engine::transition_from` to reject stale decisions.
3. The handler describes an ordered `Screen` of stable message keys. The engine can commit application data and render intent together, then reconcile against confirmed Telegram messages. Retain messages that should outlive the screen; completed conversational turns release messages without deleting them.
4. The engine journals before dispatch and checkpoints confirmed effects. Telegram and the store do not share a transaction. A lost reply can require manual reconciliation; don't assume exactly-once delivery or replay arbitrary side effects.

## Storage boundaries

- Memory holds native Rust values and shares immutable inbox envelopes between queue snapshots and handlers. Persistent stores atomically commit fixed-width control metadata and independent, checksummed MessagePack fragments. A heartbeat touches only control metadata and, for an inbox lease, its readiness entry. Queue-only writes leave render state untouched; state-only checkpoints leave the queue untouched.
- A transactional index orders due scopes by deadline and scope key. The runtime pages that index and then claims the current head, so discovery does not visit idle scopes and a stale index page cannot grant a lease.
- Framework journals are typed. Application-defined workflow data is encoded directly from `Workflow::Data`; it does not require JSON-shaped types. Telegram wire evidence keeps its exact bytes. JSON remains useful for Bot API traffic, explicitly JSON-shaped application values, and portable archives.
- Each archive record line stores its scope and record directly as JSON. Retained Telegram updates and responses encode their wire bytes as padded Base64. The footer's SHA-256 covers the exact header and record lines; restore verifies it before writing to the destination.

## Durable tasks

- Schedules enter the same inbox as incoming updates. Use `TimeoutRouter` for workflow timers so ordinary events cannot impersonate scheduled occurrences.
- Render completed workflows from `Workflow::screen` when possible. A separate follow-up needs its own intent under the current claim and snapshot, not the completion event ID.
- Broadcasts advance through a stable, ordered audience snapshot. For a large audience, store a snapshot ID and page with an exclusive cursor; check current consent before yielding recipients. An audience read failure is not an empty audience.

See [Operations](operations.md) for deployment and recovery.
