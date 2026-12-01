use super::super::Suite;

const COMMON: &[&str] = &[
    "Offline synthetic workload; no Telegram calls. Selected server backends use private temporary databases.",
    "Each repetition/scenario runs in a fresh process; setup is excluded from latency/store counters.",
    "All samples retained up to bounded event count; approximate Linux RSS includes instrumentation, allocator, Tokio and simulator.",
    "VmHWM is a process-lifetime peak including setup; unavailable procfs fields are null.",
    "Database server memory is excluded; version and persistence settings are recorded per run.",
    "Each run records its storage filesystem; tmpfs results exclude persistent-device flush latency.",
    "Store counters report operations, not physical disk, network, or WAL bytes. Render-lease operations are counted separately.",
    "Timer delay requests are minima, not precise simulated storage/handler durations.",
    "For ordinary runs, subprocess wall time includes launch, exit detection and output capture, not parent-side JSON processing.",
    "No latency thresholds: shared-host noise can dominate small runs.",
    "Requested file output is atomically checkpointed between runs. Only status=complete covers the entire planned matrix; running/failed/interrupted checkpoints retain completed runs without treating unfinished work as a timing sample.",
];

const QUEUES: &[&str] = &[
    "Finite fixed arrival schedule; producer delays/backpressure remain in scheduled-to-completion latency.",
    "Elapsed time ends at the last observed durable completion, excluding the coordinator's completion poll delay.",
    "Fairness and restart preload a finite backlog; their timing starts when dispatch begins.",
    "Crash-restart uses a verified SIGKILL of one claimed worker; the database server stays alive. Replay and one stale-completion probe are included in recovery timing.",
];

const NATIVE: &[&str] = &[
    "Real GrammersTransport request mapping, reference cache/retry and engine journal with an in-process TL RPC fixture; no sender runner, encryption, network or live Telegram.",
    "Native workloads are closed-loop; concurrency applies to coalesced and bounded-refetch cases. Refetch delay is a timer minimum, not a network measurement.",
    "Native recovery constructs a new engine, adapter and reference cache in the same process. The fixture models either a deduplicated receipt or RANDOM_ID_DUPLICATE requiring evidence resolution.",
    "TL byte counts exclude MTProto framing/encryption and count only generated request/result/error payloads. No file uploads are performed.",
    "RPC counts cover rendering calls; source_refreshes counts simulated provider reads separately. Real message-origin refreshes add their own network RPCs.",
    "Warm-cache seed and final unchanged-render validation are excluded from timing/store counters; every unchanged rerender must make zero RPCs.",
    "Native-crash scenarios use an independent TL fixture over bounded loopback JSON frames, not MTProto. A verified SIGKILL occurs after acceptance and an InFlight journal; a fresh worker rejects the live lease, takes over, replays the original random ID and rejects the stale owner. The fixture and database survive worker death.",
    "Native-crash operation latency starts after opening storage and constructing the recovery adapter; it includes remaining-lease wait and any evidence resolution. Replay latency excludes lease wait. Store opening and total subprocess wall time are separate; fixture publication includes fsync and is part of measured replay IO. Fixture/server/sender memory is excluded from recovery-process RSS.",
];

const DOMAINS: &[&str] = &[
    "Real native adapter, album journal and broadcast scheduler/runtime with an in-process TL fixture. No sender runner, network, authentication, file upload or live Telegram costs.",
    "Album workloads are bounded closed-loop operations; each album has 2..10 reusable documents. Captions, per-item random IDs, grouped receipt correlations and reusable origins are validated. Refresh changes credentials only; uncertain albums require explicit evidence and never resend.",
    "Broadcasts split the configured recipient count across independent campaigns sharing a bounded runtime. A synthetic immutable keyset source generates only one bounded page at a time; this is not a database audience-query benchmark.",
    "Broadcast measurement includes initial submission and all continuation jobs. Campaign progress latency ends at the first committed Complete progress record; overall time includes runtime drain. Resume reconstructs the broadcaster, adapter and journal in one process, rejects unresolved resume and resolves exact album evidence.",
    "Every invoked broadcast continuation must have a matching durable transition receipt. A job that replaces or cancels itself can commit before runtime lease renewal cancels its returning handler; runtime completed counters and observed-return latency samples can therefore be smaller than committed_continuations. Both counts are reported separately.",
    "Fixture TL serialization, receipt construction, canonical comparisons and retained evidence contribute overhead. Final receipt inspection, confirmed replay and idempotent campaign resubmission checks are excluded from timing/store counters and must make zero RPCs or continuations.",
];

const LOAD: &[&str] = &[
    "Sustained phases preserve every intended arrival through bounded per-scope producers. Backpressure delays submission without resetting event clocks or dropping scheduled events. This is a finite duration/rate schedule, not an unlimited open-loop generator.",
    "Warmup/load/recovery latency cohorts follow intended arrival, including events completed during later phases or drain. Interval histograms instead include events acknowledged within each observed wall-clock interval; these are different populations.",
    "HDR histograms use fixed bounds, three significant digits and microseconds rounded up to at least one. Every real sample is recorded once; there are no coordinated-omission synthetic samples or per-event sample vectors.",
    "Telemetry retains at most scopes*(capacity+1) in-flight entries, 16 fixed histograms per event population used by the scenario, and a timeout-bounded observation vector. Receipt tails and fixture state are bounded independently of total events. RSS includes these allocations, allocator retention, client caches and periodic histogram/procfs observation work; server memory is excluded.",
    "Elapsed time ends at the later of scheduled arrivals end and the last observed durable completion; drain time counts only durable completion after arrivals end.",
    "Render load alternates changed and unchanged text per scope through the real engine and Grammers adapter. A bounded in-process TL fixture retains one remote message per scope, verifies every edit and counts wire bytes; no network, authentication, encryption or live Telegram is involved.",
    "Setup/seeding and final exact-tail, duplicate-admission and unchanged-render checks are excluded from measured counters/timing. Phase rate increases do not assert overload; inspect scheduled backlog and late completions to determine the measured behavior.",
];

const UPLOADS: &[&str] = &[
    "Real HTTP adapter against a bounded local keep-alive fixture; no Telegram service or TLS latency.",
    "Upload workloads are closed-loop; they do not measure overload queue latency.",
    "Fixture hashes all uploaded file bytes with a 32KiB buffer; body bytes exclude HTTP headers/TCP overhead.",
    "Immutable asset preparation is measured separately; receipt-cache cold cases still share the asset spool cache.",
    "Upload-reopen uses a separate preparation process and persisted file-ID metadata; OS caches are not flushed.",
    "Upload-uncertain cases reconstruct the engine, hold replay, and use fixture delivery evidence to resolve; human evidence-gathering time is excluded.",
    "Upload-crash cases kill one worker per operation after independent HTTP acceptance. A fresh process waits for its lease, holds InFlight replay and resolves from fixture evidence. Recovery-only timings exclude the original send; per-operation process data and total wall time are retained.",
    "Upload-crash fixture counts include the optional single reuse seed; workload_verified_file_bytes excludes it. The HTTP fixture and database server survive every worker death.",
];

pub(super) fn for_suite(suite: Suite) -> Vec<&'static str> {
    let notes = match suite {
        Suite::Queues => QUEUES,
        Suite::Uploads => UPLOADS,
        Suite::Native => NATIVE,
        Suite::Domains => DOMAINS,
        Suite::Load => LOAD,
    };
    let mut result = Vec::with_capacity(COMMON.len() + notes.len());
    result.extend_from_slice(COMMON);
    result.extend_from_slice(notes);
    result
}
