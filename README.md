<h1 align="center">
  <img src="docs/images/uigram.svg" width="96" height="96" alt="">
  <br>
  Uigram
</h1>

<p align="center"><strong>Declarative, recoverable Telegram interfaces in Rust</strong></p>

Describe the messages and buttons a user should see; Uigram reconciles that description with what Telegram last confirmed. Your application decides what an interaction means, who may perform it, and how the bot is deployed.

## Try it offline

With [rustup](https://rustup.rs/) installed, run this from the repository root:

```sh
cargo run --locked --no-default-features --example preview
```

The example runs offline without a token or Telegram account. It prints the planned operations and the calls made by a simulated transport. Rendering the same screen again makes **zero** calls.

For a complete bot, follow the [counter quickstart](examples-consumer/README.md). The counter uses the HTTP Bot API and redb, edits its existing message when you press a button, and keeps the count across restarts. You can run it against Telegram or the included loopback simulator.

## Use it in your bot

Add Uigram as a Git dependency. This example selects the HTTP Bot API and embedded storage:

```toml
[dependencies]
uigram = { git = "https://github.com/levkoldas/uigram", default-features = false, features = ["bot-api", "redb"] }
```

For MTProto instead, omit `default-features` and `features` to use the defaults listed below. Pin the Git dependency to a reviewed commit with `rev` for deployment. Consumers need Rust 1.99 or newer; the checkout pins a newer contributor toolchain.

## The paradigm: state drives the interface

Treat a Telegram interface as a **projection of application state**, not a sequence of message API calls. In a counter bot, the button handler decides that the count changes from 3 to 4 and describes a screen showing 4. It does not need to find the old message or decide whether to call Telegram's edit API.

![Uigram architecture: Telegram updates enter a scoped inbox. The runtime calls your handler, and the render engine journals the desired changes before applying them to Telegram.](docs/images/architecture.svg)

1. **Scope the interaction.** A `Scope` identifies the bot, destination, optional owner, and viewport. It partitions state and the event queue. Two viewports can manage different messages in the same chat. An owner in the scope is not an authorization check.
2. **Handle the event.** An adapter normalizes the update into an `Envelope`. The `Inbox` admits it before upstream acknowledgement, and the `Runtime` gives the handler a fenced claim. Events run in FIFO order within a scope; other scopes can continue if one is waiting or held.
3. **Describe the next screen.** A `Screen` is an ordered collection of messages with stable application keys. Keep a key when the same message should stay in place; retain a message explicitly when it should outlive the screen. An event-bound transition can commit application data and the next screen together.
4. **Reconcile and recover.** The `Engine` compares the desired screen with confirmed remote identities, journals the plan before dispatch, and records confirmed outcomes. It edits where Telegram permits, sends or deletes where needed, and makes no render calls for an unchanged screen.

Managed screens suit menus and dashboards. Conversational turns use the same renderer, but release messages from completed turns so the conversation stays in Telegram instead of being rewritten on the next turn. Application state and transcript retention are separate decisions.

The engine can recover journaled intent, but **Telegram and the store do not share a transaction**. A lost response can leave delivery uncertain; recovery may require evidence and explicit review rather than another send. This is not an exactly-once guarantee, and it does not make arbitrary side effects in your handlers idempotent.

## Capabilities

### Screens and interaction

- **Message composition:** formatted and rich text, link previews, reply and quote options, inline and reply keyboards, media and upload options, stickers, locations, effects, and pagination helpers.
- **Rendering and ownership:** stable keys, retained messages, conversational turns, plan previews, explicit adoption of confirmed album, forward/copy, or callback-reply deliveries, and reconciliation against observed native deletions.
- **Routing and input:** middleware, typed command and callback routing, bounded inbox deduplication, scoped and localized command menus, transient callback acknowledgements, and durable callback replies. Supported updates become typed events; raw evidence can be retained for replay.
- **Inline and Mini App surfaces:** inline query results, chosen-result tracking, inline message edits, prepared messages, Mini App data and responses, guest replies, and widget observations. The `security` feature provides authenticated scope-bound callbacks and Mini App init-data verification.
- **Progressive output:** coalesced screen streaming and stoppable live drafts. A draft preview is temporary; final delivery commits through the render journal.
- **Localization:** optional Fluent catalogs with locale fallback, message attributes, and formatting.

### Durable application work

- **Schedules:** persistent jobs, including calendar schedules, enter the same scoped inbox as ordinary inputs.
- **Workflows and forms:** typed multi-step state, branching and validation, Back checkpoints, feedback, resume, and timeouts.
- **Delivery and broadcasts:** ordered albums and forward/copy operations with delivery evidence; resumable broadcasts of screens, albums, and forward/copy requests over paged audiences, with checkpointed progress and pause/resume.
- **Recovery and controls:** explicit chat-migration handoff for application data and jobs, shared flood-wait cooldowns, and optional outbound admission quotas.
- **Storage and media:** in-memory or persistent state, bounded archive export and restore, received-media metadata and adapter-specific transfer, and optional immutable, content-addressed asset storage with upload reuse.
- **Offline tooling:** simulated transport, render-plan explanations, synthetic inbox replay with redacted JSON or HTML reports, and a loopback Bot API simulator.

### Telegram-specific domains

Beyond screens, the crate has typed models and, where supported, adapter operations for:

| Domain | Coverage |
| --- | --- |
| Community and account | Forum topic controls, membership and join-request observations, chat migration and service events, boosts, reactions, profiles, business connections, managed bots, organization verification, suggested posts, and stories |
| Interactive messages | Polls, collaborative checklists, and Telegram games with launch callbacks and journaled score updates |
| Commerce | Invoices, shipping and checkout, payment reconciliation and fulfillment, refunds, paid media and paid messages, Stars balances and transactions, gifts, and wallet observations |

Coverage is not identical across adapters. A typed observation is not necessarily a supported outbound operation, and received permissions, wallet data, or upload success do not prove authorization, payment settlement, or publication. See [Operations](docs/operations.md) for adapter setup and recovery guidance.

## Cargo features

With `--no-default-features`, the transport-neutral model, engine, in-memory store, and simulator are still available. Select a live adapter and persistent backend as needed.

| Feature | Enables |
| --- | --- |
| `telegram` **(default)** | Grammers MTProto transport, ingestion, and native session support |
| `bot-api` | HTTP Bot API transport, long polling, and webhook ingestion for an app-owned HTTP server |
| `redb` **(default)** | Embedded persistent store and stopped-database diagnostics |
| `postgres` | PostgreSQL store |
| `redis` | Redis store |
| `security` **(default)** | Signed callbacks and Mini App verification |
| `archive` | Bounded export and restore of stored records |
| `localization` | Fluent catalogs |
| `assets` | Immutable asset snapshots, materialization, and upload reuse |
| `assets-aws`, `assets-azure`, `assets-gcp` | Enable `assets` with the corresponding cloud object-store provider |

## Documentation

- [Architecture](docs/architecture.md) — screens, scoped state, and durable intent.
- [Operations](docs/operations.md) — adapter setup, graceful shutdown, and recovery.
- [Development](docs/development.md) — feature flags, contributor checks, and the local simulator.
- [Build performance](docs/build-performance.md) — Cargo profiles and deployment tradeoffs.

Generate the local API reference with `cargo doc --locked --all-features --no-deps --open`.

## License

Copyright © 2026 Uigram contributors.

Licensed under the [GNU General Public License, version 3 only](LICENSE) (`GPL-3.0-only`).
