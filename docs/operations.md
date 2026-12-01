# Operations

## Choose an adapter

| Adapter | Credentials and ingress |
| --- | --- |
| `bot-api` | Bot token; `Poller::run` for long polling or `Webhook` behind your own HTTP server. |
| `telegram` | API ID, API hash, bot token, and session store; `Connection::run` or `Connection::run_routed`. |

Run one owner per upstream cursor or session. Check webhook configuration before starting polling. For webhooks, configure Telegram's secret token and enforce a request size limit. Treat tokens and MTProto session files as credentials. If native authorization is lost, preserve the session and recover it explicitly instead of resetting the cursor.

## Configure persistent stores

Choose a store when constructing the engine and inbox; both must use the same store.

| Store | Choose it for | Deployment requirements |
| --- | --- | --- |
| `MemoryStore` | Tests and ephemeral bots | Process-local; nothing survives restart. |
| `RedbStore` | A single host with embedded durable state | Keep the database on a local filesystem and run one process that opens it. |
| `PostgresStore` | Multiple workers sharing a durable database | UTF-8 on server and client; use a dedicated schema and configure durability. |
| `RedisStore` | Shared state on a standalone Redis-compatible server | Redis 7 or compatible; disable eviction and configure persistence before acknowledging upstream updates. Redis Cluster is not supported. |

redb rolls back a cancelled write if it has not reached the commit boundary. Once the durable commit starts, a cancelled caller may not receive its acknowledgement even though the write succeeds.

Reopening a redb store checks stored keys, queue rows, fragment lengths, and ready indexes for consistency, and fully decodes one record. Read-only held-record inspection decodes every record, even when a fingerprint filter is supplied.

PostgreSQL uses the pool's acquisition timeout (five seconds with `PostgresStore::connect`) to bound checkout and execution for both schema setup and ordinary requests. Writes can retry once within that deadline after a confirmed serialization failure or deadlock abort. Abandoned requests close their connection; a timed-out write may still commit and is not automatically replayed. To bound server-side work independently, configure PostgreSQL's `statement_timeout` for the store's connections.

Pass scope and ready-work scan cursors back unchanged. Persistent stores reject cursor keys larger than their maximum stored scope key.
Ordinary ready-work discovery reads only the index and scope control. Claim attempts on frozen, empty, held, delayed, or leased scopes skip the queue bodies. An inactive head is pruned from a validated full inbox after any outstanding lease expires; it is not fetched separately first. An eligible active claim checks the queue's structure and validates the head without decoding follower payloads. One read budget covers checkout, hashing, and decoding; redb also stops its read scan if the caller drops it. A successful claim commits the lease, fence, and attempt count without replacing payloads.

Redis checks an eligible claim's queue lengths and order in pages of up to 128 rows. Only the first page carries the head payload. If the scope changes between pages, the read starts over within the same budget.

An ordinary claim verifies the checksummed head metadata without hashing schedules or history. PostgreSQL and Redis omit those bytes from the reply. A scheduled claim also checks the schedules and compares the head with its retained revision, without building a second payload tree. Full reads and completion verify all sections.

The durable inbox metadata layout changed; recreate existing persistent stores rather than mixing layouts.

Claims and unstarted-claim refunds change only lease and attempt metadata and readiness. Memory does not copy the queue even if another reader holds a snapshot, and completes events in place when no reader holds a snapshot. At the runtime attempt limit, the worker skips the separate head payload read and holds the event from a full inbox snapshot. The store enforces the retry deadline even if the worker's clock is ahead. Schedule promotion also uses the full inbox.

Inbox attempt counts belong to the current head, not to individual queue entries. Archive records store the count as `inbox.head_attempts`; a successful claim reports its one-based value as `Claim::attempt`.

For ordinary and scheduled completion, persistent stores decode only the removed head and its successor, verify the remaining queue by checksum, and delete just the head. Completion validates internal JSON and raw updates directly in the stored bytes. Scheduled occurrences normally match their retained job payload byte for byte. Different encodings are compared directly, without building a JSON tree or copying payloads. Claims and full reads still return the original payloads. Completion updates the receipt, readiness, and the completed job's progress atomically. The store copies retained schedules and history as bytes and reuses the verified schedule checksum if no job changed. Pruning never reorders records, even if timestamps are out of order.

Completion reads reject a mismatched or already expired lease before loading queue payloads. PostgreSQL and Redis sample the cutoff after checking out a connection, so a lease that expired while waiting for a connection does not trigger a payload scan. If a matching lease expires after the read is sent, completion refreshes control before reporting lease loss. Redis rechecks the cutoff for every verification page and when retrying a cache miss.

All persistent backends check the completion deadline while hashing and decoding large head and successor rows. Checks run between wire tokens, not within a single scalar decode. These checks do not yield the PostgreSQL or Redis worker.

On PostgreSQL, completion verifies follower checksums without the scope's write lock and reads only inbox metadata, the head, and its successor. The write locks and matches the exact row version it validated, then reconstructs the replacement from that row and the worker's delta. PostgreSQL and Redis check the matched lease before staging the completion and again before publishing it. PostgreSQL rolls back a staged head removal if the lease expires before publication.

PostgreSQL and Redis completion writes send new head metadata, history, and any changed job progress. They reuse schedule payloads and other unchanged schedule bytes from the matched snapshot. The reconstructed value, not the smaller request, counts against storage limits.

redb verifies the queue in a read transaction. It checks for caller cancellation, timeout, or lease expiry during queue verification and while validating retained schedule tokens, checking draft-stop identities, scanning receipt history, and copying metadata. If the observed lease expires, redb refreshes the snapshot. Its completion writer matches the scope version and the head and metadata checksums without scanning the retained queue.

Redis verifies followers in pages of up to 128 rows and 4 MiB of checksummed data. It checks the frame and descriptor lengths before fetching the page with one bounded `HMGET`. The read that fetches the head and successor also verifies the first page when it fits. Completion checks the exact byte total across pages and restarts if the scope changes. An individual follower above the server's hashing budget is transferred alone; the client yields and checks its deadline between SHA-256 chunks.

Redis validates its connection and permissions together at startup. Allow `EVAL_RO`, `EVALSHA_RO`, `EVAL`, `EVALSHA`, `PING`, and `UNWATCH`. Grant the scripts access to the namespace's `:records`, `:index`, `:ready`, `:records:queue:*`, and `:records:queue-order:*` keys, including `PTTL`, hash and sorted-set reads, and `HSET`, `HDEL`, `ZADD`, and `ZREM`. Do not assign TTLs to these keys.

Redis operations share one deadline for checkout, execution, and script-cache recovery. The default is five seconds; a custom pool's positive wait timeout supplies this deadline. A timed-out write may still have committed, so the store does not automatically replay it.

Keep application and database host clocks synchronized. The store checks lease timing after obtaining write authority, including on the first write to a scope. It will not renew an expired lease or install an expired grant. PostgreSQL and Redis use time from the database server; if using Redis ACLs, allow `TIME` in the commit scripts.

Use a fresh application database or namespace and a fresh MTProto session file for this storage layout. The stores do not migrate older on-disk data, and archive restore requires the current format. Keep the application store and upstream checkpoint together in backups. If using immutable assets, keep their backing objects available as long as pending or recoverable work references them.

For PostgreSQL, use a fresh schema, not just a fresh namespace inside an older schema; the table layout is shared by all namespaces in that schema.

## Shut down in order

1. Stop Telegram ingress and await any in-flight ingress handling.
2. Stop the runtime and check its drain report while the transport is still available. A transient error on the final ready-index check is retried within the shutdown grace period without waiting for the normal polling interval. A completed drain does not imply held or future work is gone. If the runtime lost acknowledgement of an admission or worker write, the report cannot prove a drain: the write may still commit after the final scan.
3. For MTProto, shut down the connection. Recover an unacknowledged batch from the saved cursor; don't acknowledge it manually unless all its events are durable.

## Restore boot schedules

Use `Scheduler::ensure` to install a boot schedule without overwriting active or completed work. It can reinstall a cancelled or rejected job, so don't call it at every boot if cancellation must persist.

## Inspect a stalled scope

A held head blocks later events in its scope. List held heads from a **stopped** redb database or consistent backup:

```sh
cargo run --locked --no-default-features --features redb --example offline_held -- path/to/state.redb
```

Use `Inbox::inspect` and `Inbox::resolve_held` to review and resolve the exact head. A hold does not prove non-delivery. For an uncertain send, check Telegram and use `Engine::resolve_send` only with authoritative evidence of delivery or non-delivery. Keep the original journal and operation identity; a fresh send can duplicate a delivery. For a blocked album or forward campaign, resolve the recorded delivery attempt before resuming.
