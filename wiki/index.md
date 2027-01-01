# Wiki Index

Project: kafkaman
Stage: M7 hardening complete. Phase 0 validated the distinct-row panic breaker.
Phase 1 completed storage-growth policy by keeping outbox as the only purged
table family and adding read-only ingest quarantine summaries. Phase 2 hardened
facade runtime supervision with early clean-exit errors, named loop failures,
and bounded drain. Phase 3 added explicit subsystem selection and a no-HTTP
product worker. Phase 4 completed the Redpanda/Postgres full-loop acceptance
pass. Phase 5 promoted the V1 acceptance envelope and closed implementation
status. A pre-merge hardening pass then fixed seventeen stale proof citations,
added MSRV, lockfile, and advisory gates, made the crates publishable, and split
`kafkaman-axum` into modules with an unchanged public API. Release tagging
remains outside the M7 implementation milestone; the ordering it needs is
recorded in `just publish-order`. A Kafka broker authentication proposal is open
for review; nothing is implemented against it.
Updated: 2027-01-01

One-line: A Rust library plus optional worker runtime for Kafka-backed
distributed caches of compact domain entity snapshots, using Postgres as the
durable entity propagation ledger and local cache store.

## Specs

- [specs/m1-durable-send.spec.md](specs/m1-durable-send.spec.md) - Validated M1
  durable-send behavior: transactional enqueue, per-type outbox DDL, minimal
  migrate, claim-lease relay, publisher boundary, Harness seed, and Axum example.
  M7 adds real-broker evidence that ack-before-mark republish duplicates are
  absorbed before dispatch side effects repeat. Status: Active.
- [specs/m2-change-engine-config.spec.md](specs/m2-change-engine-config.spec.md) -
  Validated M2 behavior: `kafkaman.toml` loader, fail-fast resolved config,
  migration reports, checksums, `applied_by`, `changelog!`, dry-run, and guarded
  send-side `Replay`. Status: Active.
- [specs/m4-retry-backoff-dlq.spec.md](specs/m4-retry-backoff-dlq.spec.md) -
  Validated M4 reliability behavior: per-type retry policy resolution, jittered
  exponential backoff with due-gated dispatch, terminal table-backed DLQ on exhaustion,
  bounded error history, the `received_failed_rows`/`received_failed_count` DLQ
  inspect surface with `ReceivedFailureFilter`, and guarded `Replay::received`
  redrive (kind filter, history-preserving by default, opt-in `clear_history`).
  M7 adds broker-input retry/DLQ/redrive acceptance evidence.
  Status: Active.
- [specs/entity-first-propagation.spec.md](specs/entity-first-propagation.spec.md)
  - Validated M5 entity-cache behavior: required `entity_key`, per-type cache
  tables, received-row entity identity, offset-guarded cache upsert,
  per-entity outbox supersede and claim-time pending collapse,
  `Replay::outbox` rejection, wire-carried producer metadata, jittered retry,
  and opt-in outbox retention. Status: Active.
- [specs/m3-durable-receive.spec.md](specs/m3-durable-receive.spec.md) -
  Validated M3 durable receive behavior: Kafka ingest writes a durable received
  row or quarantine row before committing offsets, idempotency-key dedup,
  message-id conflict quarantine, dispatcher row claiming, locked-row receive
  failure accounting with handler savepoints, `Replay::received`, production
  ingest/dispatcher loops, and atomic consume-then-produce through `ReceivedMeta` plus
  `enqueue_on_connection`. Status: Active.
- [specs/m6-observability-operability.spec.md](specs/m6-observability-operability.spec.md)
  - Validated M6 observability/operability behavior: runtime observability
  config with per-message overrides (three fields reserved, four live), direct
  OpenTelemetry metrics behind a default-on `metrics` feature, index-served SQL
  queue depth/age/stuck inspection, sanitized Axum admin/health routes with
  bounded destructive input, correlation middleware, draining runtime
  supervision, and descriptor-driven received DLQ redrive. Includes the
  pre-merge review remediation. Corrected 2026-08-26 on four counts that had gone
  stale: the sampler is proportional rather than every `n`-th, the destructive
  redrive route lives in its own router, the queue gauges read a snapshot a
  background loop maintains rather than querying from the callback, and M6 ships
  no example-application change at all — `apps/` is byte-identical to `main`.
  M7 adds read-only ingest quarantine summaries to the admin route surface.
  Status: Active.
- [specs/v1-acceptance.spec.md](specs/v1-acceptance.spec.md) - Validated V1
  acceptance envelope after M7: compact entity-cache propagation; durable send
  and receive; retry, DLQ, and redrive; entity cache convergence; runtime
  builder and worker topology; bounded supervision; admin/telemetry surfaces;
  explicit storage-growth policy; and the fast plus testcontainers evidence
  that backs those claims. Status: Active.

## Reviews

- [reviews/m6-opentelemetry-readiness-review.reference.md](reviews/m6-opentelemetry-readiness-review.reference.md)
  - External readiness review of the post-M6 OpenTelemetry state, scored 6.5/10.
  All twelve line citations verified accurate; all five gaps confirmed. Records
  where the review understates (metrics are unconditionally inert, not
  conditionally), where it is generous (credits same-day decision pages as
  practice), and the two findings adopted into the plan — logs promoted to a
  named signal, and example SDK wiring moved from last to Phase 0. Status: Sourced.
- [reviews/m1-durable-send-implementation-review.reference.md](reviews/m1-durable-send-implementation-review.reference.md)
  - Sourced verification of the post-implementation M1 durable-send review,
  confirming the main gaps around status centralization, clock ownership,
  Redpanda/full-loop scope, idempotency durability, worker resilience, and
  migration concurrency. Status: Sourced.
- [reviews/m1-durable-send-implementation-rereview.reference.md](reviews/m1-durable-send-implementation-rereview.reference.md)
  - Fresh re-review after attempted fixes. Confirms several fixes, but identifies
  the missing idempotency schema-upgrade migration as a blocker, with Redpanda
  full-loop scope, Harness concurrency, strict clippy, and reserved Kafka header
  handling still open. Status: Sourced.
- [reviews/m2-change-engine-config-implementation-review.reference.md](reviews/m2-change-engine-config-implementation-review.reference.md)
  - Line-by-line review of the M2 change-engine + config implementation. Confirms
  the engine and config loader are largely delivered, but flags retry-config
  validation never being wired into any boot path, the checksum being FNV-1a (not
  the specified SHA-256), a non-side-effect-free dry-run, and stale `attempts` on
  replay. Status: Sourced.
- [reviews/m3-durable-receive-implementation-review.reference.md](reviews/m3-durable-receive-implementation-review.reference.md)
  - Review of the first M3 durable-receive slice. Follow-up implementation
  resolves the stale failure-accounting race, the Harness send/receive
  registration conflict, the missing stale-failure/crash/randomized-redelivery/
  bounded-error-ring/transient-processing-write/missing-received-row gates, and
  the handler metadata-access (`ReceivedMeta`) and `correlation_id` nullability
  findings. All H/M/L findings are closed; only out-of-scope new M3 surface area
  (`FromMessage`/`Rx`/Tower, `Replay::received`, injected clock, macros, Kafka
  ingest, full-loop) remains, tracked in the plan. Status: Resolved.
- [reviews/m3-durable-completion-implementation-review.reference.md](reviews/m3-durable-completion-implementation-review.reference.md)
  - Adversarial review of the M3 durable-completion slice (ingest loop,
  dispatcher loop, `Replay::received`). Original F1-F9 findings are closed by
  the 2026-06-22 follow-up implementation: deterministic ingest skips with
  offset commit, receive insert conflict hardening, dispatcher drain and
  mid-dispatch shutdown tests, retryable-only `Replay::received`, structured
  receive failure causes, and Redpanda poison/redelivery/topic-provenance
  coverage. Broader M3 closure gates remain in the active plan. Status: Sourced.
- [reviews/m3-durable-completion-implementation-rereview.reference.md](reviews/m3-durable-completion-implementation-rereview.reference.md)
  - Second pass after the review-fix slice. Confirms F1-F5 closed and test-pinned,
  but finds the fixes traded partition stalls for silent drops: deterministic
  ingest skip loses data with no durable trace (G1), schema skew is treated as
  poison and silently dropped topic-wide (G2), untargeted `ON CONFLICT` silently
  drops a different logical message on `message_id` collision (G3), failure `kind`
  is derived from the error variant not the failure domain (G4), and replay erases
  the error history of the rows it targets (G5). Follow-up implementation adds
  durable ingest quarantine, a consecutive-skip circuit breaker, explicit
  message-id conflict outcome/quarantine, handler-domain SQL classification, and
  replay history preservation. Status: Sourced.

- [reviews/m3-m4-pre-merge-branch-review.reference.md](reviews/m3-m4-pre-merge-branch-review.reference.md)
  - Adversarial pre-merge review of branch `implementation/m3-durable-receive`
    against local `main`. Finds two high-severity idempotency-contract gaps
    (send-side optional idempotency vs receive-side required header, and accepted
    empty idempotency keys), medium DLQ/redrive time-semantics mismatches, and a
    low-severity outbox replay checksum no-op issue. Verification: workspace
    all-features compile/tests and clippy passed; default durable-send package
    test had one `PoolTimedOut` flake that passed in isolation. Carries a
    2026-08-12 resolution section closing all five findings, and recording two
    places the fix departed from the review's proposed remedy: the suggested
    `errors -> -1 ->> 'occurred_at'` cast is not viable, and failure-time
    ordering needed a `created_at` tiebreak to make bounded redrive
    deterministic. Status: Sourced.

## Compatibility

- [compatibility/v1-legacy-removal.compat.md](compatibility/v1-legacy-removal.compat.md)
  - Everything deleted before the V1 tag because it existed only for a database
  or a caller that never existed: the duplicate `kafkaman-axum` supervision
  surface, all nine upgrade changesets (received template slot 1 → 0, so V1 is
  one create per table), the nullable `changelog_history` checksum path, and the
  pre-RFC-9457 `ReceivedError` field aliases. Also records the legacy-string
  idempotency namespace rename, which changes every string-derived digest, and
  the two things that read as legacy and were deliberately kept. Read this
  before assuming any older compat note's upgrade path still exists.
  Status: Active.
- [compatibility/m1-durable-send-schema-and-api-changes.compat.md](compatibility/m1-durable-send-schema-and-api-changes.compat.md)
  - Records the review-fix schema/API changes: durable `idempotency_key` column
  plus its `AddIdempotencyKey` upgrade changeset for pre-existing tables,
  `mark_publish_failed` retry-duration signature, and reserved `kafkaman-` header
  rejection. Status: Active.
- [compatibility/m2-change-engine-config-schema-and-api.compat.md](compatibility/m2-change-engine-config-schema-and-api.compat.md)
  - M2 schema/API changes: nullable `checksum` and `applied_by`
    `changelog_history` columns, `migrate(..., MigrationContext, ...) ->
    MigrationReport` signature break, dry-run, and guarded replay behavior.
    Status: Active.
- [compatibility/m3-durable-receive-review-fix-api.compat.md](compatibility/m3-durable-receive-review-fix-api.compat.md)
  - M3 receive review-fix API and operational-data changes:
    `IngestStats.skipped`, `RdkafkaConsumer::Error::UnexpectedTopic`,
    `RdkafkaConsumer::Error::ConsecutiveSkipLimitExceeded`,
    `IngestLoopStats`, `RdkafkaConsumer::run_ingester`,
    `kafkaman-test` ingest/dispatch hook APIs, `ReceivedError.kind`,
    `ReceivedIngestFailureKind`, `ReceivedInsertOutcome`, deterministic ingest
    quarantine, receive insert conflict classification, and retryable-only
    `Replay::received`. Status: Active.

- [compatibility/m4-retry-backoff-runtime-api.compat.md](compatibility/m4-retry-backoff-runtime-api.compat.md)
  - M4 retry/backoff runtime API and behavior changes: default retry policy,
    `ResolvedConfig.retry`, `ReceivedTable.retry`, scheduled `next_attempt_at`,
    terminal `Failed` status, and configured error-history bounds. Status:
    Active.
- [compatibility/typed-idempotency-identity-api.compat.md](compatibility/typed-idempotency-identity-api.compat.md)
  - Compatibility note for typed SHA-256 idempotency identity,
    `idempotency_source` JSON retention, digest Kafka headers, typed row fields,
    and transactional invalid-send audit rows. Also records stored failure
    records becoming RFC 9457 problem details with RFC 9557 timestamps, the new
    `last_failed_at` / `last_failure_kind` columns that replace casting the audit
    JSON, and the resulting changeset checksum changes. Verified against
    Docker-backed PostgreSQL and Redpanda. Status: Active.
- [compatibility/m5-entity-first-cache-api.compat.md](compatibility/m5-entity-first-cache-api.compat.md)
  - M5 first-slice API and behavior changes after the entity-only narrowing:
    required `KafkaMessage::entity_key`, removal of `RetentionClass`,
    `KafkaMessage::retention_class`, and `MessageDescriptor.retention_class`,
    plus `CacheTable`, `CreateCacheTable`, received-row entity-key persistence,
    and receive dispatch cache upsert guarded by Kafka offset for registered
    entity message types. Status: Active.
- [compatibility/state-sourced-republish-api.compat.md](compatibility/state-sourced-republish-api.compat.md)
  - Additive `kafkaman::sqlx::resync` API with ordered key batches, pacing,
    per-key loaders under the enqueue lock, committed progress, and resume cursors.
    Phase 4 closes both read/enqueue race directions and transaction-start-order
    inversions. Outbox slot 1 adds migrated enqueue ordering; pagination guards
    and batch-boundary pacing are pinned. Wire format unchanged. Status: Implemented.
- [compatibility/m5-entity-first-outbox-supersede.compat.md](compatibility/m5-entity-first-outbox-supersede.compat.md)
  - M5 outbound schema/API and relay behavior changes: `OutboxStatus::Superseded`,
    `OutboxRow.entity_key`, nullable outbox `entity_key`, `AddOutboxEntityKey`,
    entity-type advisory enqueue serialization, pending-row supersede, and
    same-entity `Publishing` rows blocking newer pending relay claims. Status:
    Active.
- [compatibility/m5-code-audit-remediation.compat.md](compatibility/m5-code-audit-remediation.compat.md)
  - Public API, schema, and behavior changes from the full-workspace code audit
    remediation: received-table `entity_key` column and `AddReceivedEntityKey`,
    `Replay::outbox` rejected as unsafe, `CacheApplyOutcome` /
    `Error::CacheOriginMismatch`, `OutboxRow::record_key`, wire-carried
    `occurred_at` and idempotency source, jittered retry backoff, and removal of
    the panicking `Envelope::with_idempotency_key`. Amended by the review pass:
    per-entity Pending collapse at claim time, terminal disposition for
    deterministic cache errors, and the deleted `kafkaman-entity-key` resolution
    tier. Status: Active.

- [compatibility/m5-outbox-retention.compat.md](compatibility/m5-outbox-retention.compat.md)
  - Outbox retention surface: `PurgeConfig`/`PurgeStats`, `purge_outbox_once`,
    `run_purger`, the optional `[retention]` config section, and the terminal-status
    partial index emitted by `CreateOutboxTable` plus `AddOutboxRetentionIndex` for
    existing tables. Retention is opt-in; absent config nothing is deleted. Records
    that the index build blocks writes, because changesets apply inside a
    transaction and `CONCURRENTLY` is therefore unavailable. Status: Active.
- [compatibility/module-test-separation-internal-hooks.compat.md](compatibility/module-test-separation-internal-hooks.compat.md)
  - Source-organization and test API cleanup: production test hook features are
    renamed to hidden `internal-hooks`, consumer-facing hook ergonomics live in
    `kafkaman-test`, and large production/test files are split into focused
    `mod` modules with explicit imports and named root re-exports, keeping public
    paths and `rustfmt` coverage intact. Carries one behavior change — `migrate`
    now scopes its advisory lock to a transaction, so a cancelled migration
    cannot leave a pooled connection holding it — and requires a pool of at
    least two connections. Status: Active.
- [compatibility/kafkaman-otel-surface.compat.md](compatibility/kafkaman-otel-surface.compat.md)
  - The `kafkaman-otel` public surface, purely additive and in a new crate:
    nothing existing changed shape. Records why there is no `kafkaman::otel`, the
    companion versioning that ties the crate to `opentelemetry` 0.32, why there
    is no `tls` feature (declaring one would make every `--all-features` build in
    the workspace compile `aws-lc-rs`), and the adopter-side one-liner that gets
    TLS anyway. Status: Active.
- [compatibility/m6-observability-operability-api.compat.md](compatibility/m6-observability-operability-api.compat.md)
  - M6 public API/config/dependency changes: `ResolvedConfig.observability`,
    observability config types, SQL queue inspection and runtime redrive helpers,
    OpenTelemetry metrics, and the new `kafkaman-axum` crate/facade feature.
    Dynamic Redpanda test ports came from the module-separation refactor, not
    from M6; the note carries the attribution correction. Now also carries the
    metric provider-ordering contract: install the `MeterProvider` before
    constructing kafkaman components or starting loops, since the publisher binds
    its instruments earlier than the loops do, and the full metric schedule —
    names, kinds, units, bucket boundaries, attributes — as a public
    compatibility surface, plus the `run_queue_metrics` sampler loop and the
    trace-context surface: two nullable columns on every outbox and received
    table, `TraceContext` and the row fields that carry it, the `traces` feature,
    the W3C header namespace, and the four kafkaman span names. Amended
    2026-08-29 for APM waterfall traces: route-shaped exported HTTP names,
    HTTP route/method/status fields, summary-shaped exported SQL names, example
    and kafkaman `db.query` child spans, debug-level empty scheduler poll spans,
    `kafkaman-otel` layer filtering, span kind/status normalization, relay mark
    SQL under the publish span, and `KafkaTraceHandoff` with a linked default
    plus parented example mode for one-trace APM waterfalls. The example
    collector now also copies resource `service.name` onto each span as
    `attributes.service.name` for easier per-row service identification.
    Amended again 2026-08-29 after review: `kafkaman-core` gains the public
    `db_span!`/`db_poll_span!` macros and `record_error` with a bounded status
    description, the observability policy structs gain `Copy`, an unmatched HTTP
    request reports `http.route = "<unmatched>"`, seven scheduler poll summaries
    are debug-level rather than three, and the trace-volume knobs are documented.
    Amended 2026-08-30: recorded receive failures now also mark
    `kafkaman.dispatch` failed and carry `error.type` plus bounded
    `kafkaman.failure.{kind,type,stage}` attributes; the example dashboard splits
    failed transactions from failure-detail spans.
    Status: Active.
- [compatibility/m7-hardening-api.compat.md](compatibility/m7-hardening-api.compat.md)
  - M7 hardening surface. Phase 1 adds the SQL
  `received_ingest_failure_summary` and read-only
  `GET /ingest-failures` admin route for schema-wide quarantine growth
  visibility, without adding any quarantine purge behavior. Phase 2 adds bounded
  facade runtime drain, early clean-exit supervision errors, named loop panic
  reporting, and role/message-specific builder task names. Phase 3 adds
  `Subsystems`, `RuntimeBuilder::subsystems`, the no-purge `PIPELINE` preset,
  ingest-scoped consumer-group validation, and the `product-worker` no-HTTP
  example. Phase 4 adds no public surface but records broker-backed acceptance
  for relay ack-before-mark republish dedupe and Redpanda-input
  retry/DLQ/redrive. Phase 5 adds no API surface and records the V1 acceptance
  spec/docs closeout.
  Status: Active.

- [compatibility/dispatch-handler-ordering.compat.md](compatibility/dispatch-handler-ordering.compat.md)
  - Breaking and **silent**: `MessageRouter::handler` now runs after the cache
    upsert, so a handler that compensated for seeing its own entity one version
    stale now double-counts, and nothing about that is a compile error. Adds
    `handler_before`, `HandlerFlow`, and `BeforeHandlerFuture`; records the
    `Ignored` skip (a post-upsert handler is no longer guaranteed to run once per
    row, so auditing belongs pre-upsert, and a redrive after deploying new
    handler code will not run it), the savepoint moving ahead of the upsert, and
    `ReceivedMeta` becoming `#[non_exhaustive]` with a reserved `deleted` flag.
    Status: Active.
- [compatibility/runtime-builder-and-axum.compat.md](compatibility/runtime-builder-and-axum.compat.md)
  - Additive: `RuntimeBuilder`, `Runtime`, `RuntimeContext`, `RuntimeTasks`,
    `HandlerCtx`, `Subsystems`, `BuildError`/`RuntimeError`, and a re-exported
    `CancellationToken` on the facade behind the existing `rdkafka` feature, plus
    a new `axum` feature carrying `kafkaman::axum`. Adds `Role`/`RoleRegistry`
    and the generated-version scheme to `kafkaman-sqlx`. Records that generated
    identity keys on the **table kind** rather than the registration role,
    that adopting the builder on a hand-migrated database is safe but leaves
    orphan history rows, the never-edit-a-template rule and why
    `checksum_material` makes it necessary, the builder's steady-state connection
    demand, the now-wired opt-in purger, and that `.meter(..)` is deferred until
    M6 merges. Status: Active.
- [compatibility/topic-convergence-api.compat.md](compatibility/topic-convergence-api.compat.md)
  - Breaking: `MessageDescriptor` gains `topic_spec`, `CacheApplyOutcome` gains
  `Migrated`. Adds `kafkaman_core::topics`, `[topics] mode`, and
  `TopicAdmin`/`converge_topics`. Records that a cross-topic cache-origin change
  is no longer always terminal, and that metadata reads are deliberately
  configured so they cannot auto-create the very topic they are checking. This
  supersedes the M5 closeout's statement that any topic or partition mismatch
  fails as `CacheOriginMismatch`; the M5 compatibility notes are left as release
  records and the entity-first spec carries the correction. Revised 2026-08-25
  for phase 5: `ResolvedConfig` gains `topics: TopicMode`, both example services
  call `converge_topics` at boot, and a verified deployment now needs its topics
  provisioned first. Revised 2026-10-12: `[topics] prefix`, overridden by
  `KAFKAMAN_TOPICS_PREFIX`, is prepended to every registered topic at run time
  (`TOPIC` stays bare; checksums stay on the bare topic), and
  `Error::UnexpectedTopic.expected` becomes a `String`. Status: Active.
- [compatibility/recovery-entry-point.compat.md](compatibility/recovery-entry-point.compat.md)
  - Additive: `kafkaman::recovery` resyncs and redrives from a declared source
  list, `[recovery]` paces it and caps redrives, `Config::with_schema` and
  `Config::with_worker_id` override per deployment, and the table probe now
  requires schema `USAGE`. Status: Implemented.
- [compatibility/ingest-takes-failed-record-again.compat.md](compatibility/ingest-takes-failed-record-again.compat.md)
  - A turn that could not store its record goes back to it. Before, the next
  record's commit acknowledged it, and every database outage lost records with
  no lag to show for it. Adds `Error::CannotGoBack` and `Error::HoldsNul`.
  Status: Active.
- [compatibility/loop-failure-pacing.compat.md](compatibility/loop-failure-pacing.compat.md)
  - Additive: a loop that fails waits longer each time, up to `[loops]
  max_failure_wait`, and logs once that it fails and once that it goes on.
  Status: Active.

## Decisions

- [decisions/apm-waterfall-trace-shape.decision.md](decisions/apm-waterfall-trace-shape.decision.md)
  - Accepts the trace shape for APM-style waterfalls: build timing views from
  spans rather than logs, keep SDK/exporter ownership with the host/reference
  stack, make inbound HTTP the application server root, add SQL child spans
  without high-cardinality data, keep the existing kafkaman phase span names, and
  preserve link-based Kafka propagation by default while accepting
  `kafka_trace_handoff = "parented"` as the explicit single-record APM mode used
  by the examples. Status: Accepted.
- [decisions/handler-panic-containment-and-fault-injection.decision.md](decisions/handler-panic-containment-and-fault-injection.decision.md)
  - A panicking application handler no longer takes the service down: the panic is
  caught at the handler call boundary, becomes a retryable
  `ReceivedFailureKind::Handler`, and dead-letters like any other failure, while
  isolated panics leave the loop running. A run of ten consecutive handler
  panics stops the dispatcher with a breaker error and records panic-specific
  row/duration metrics. Panics in kafkaman's own loops still fail fast. Fault
  injection lives in `examples/product` and no published crate. Records the two
  bugs that only a deliberate failure could surface — every operator summary
  route returning 500 for any service that both publishes and consumes, and
  `RuntimeBuilder` discarding the whole `[retry]` config section. Status:
  Accepted.
- [decisions/failure-taxonomy-and-blame-separation.decision.md](decisions/failure-taxonomy-and-blame-separation.decision.md)
  - A failure's persisted class is a function of the error alone; the frame it
  surfaced in is recorded separately as `FailureStage` rather than folded into
  that class. Fixes a database error returned by a handler reading
  `urn:kafkaman:problem:infrastructure` on its span and `urn:kafkaman:problem:handler`
  in its row — one failure, one URI namespace, two values — which meant an
  operator filtering the dead-letter queue for infrastructure failures found none
  of the rows a pool exhaustion had parked there. Replaces two independent
  classifiers with one, and `ReceivedFailureKind::coarsening` becomes the single
  tested relationship between the fifteen-value telemetry vocabulary and the four
  persisted values. Changes values written into rows and makes three deterministic
  cache errors terminal from any frame. Status: Accepted.
- [decisions/failures-as-typed-exceptions.decision.md](decisions/failures-as-typed-exceptions.decision.md)
  - Every failure on the durable path emits an OpenTelemetry `exception` span
  event, which is what populates Elastic APM's error groups — a red span alone
  produced a failed transaction with nothing behind it to open. The class comes
  from the error's own Rust type through the new public `kafkaman_core::ProblemType`
  trait, so a call site cannot mislabel a failure and a new error variant does not
  compile until someone decides how it appears in APM. Establishes fifteen
  permanent `urn:kafkaman:problem:*` URIs, deliberately finer than the four
  persisted `ReceivedFailureKind` values, so a handler panic groups separately
  from a returned error while both dead-letter under the same stored kind. One
  failure produces one error document; `db.query` spans carry status only. Status:
  Accepted.
- [decisions/method-level-timing-and-span-depth.decision.md](decisions/method-level-timing-and-span-depth.decision.md)
  - Spans mark boundaries and waits; profiles measure code. Adds `kafkaman.handler`
  as a stable phase span at the default filter, puts kafkaman's own internals
  behind their own target with unstable function-derived names, and fixes the rule
  that durable trace capture must name the span it means — code that reads the
  ambient span must never itself be wrapped in one. Amended 2026-08-30 twice:
  recorded receive failures also mark the enclosing `kafkaman.dispatch` transaction
  so APM can split messaging work by ok/failed; and the internal tier is split by
  level rather than being off wholesale — a function that runs because there is a
  message is `info` and in the default trace, one that runs on a timer stays
  `debug` behind `RUST_LOG=info,kafkaman::internal=debug`. The split is what makes
  a gapless waterfall affordable: measured, the message-path half costs eight spans
  per service per request and the polling half costs 2322 spans per idle service
  per two minutes. Status: Accepted.
- [decisions/example-telemetry-integration-test-boundary.decision.md](decisions/example-telemetry-integration-test-boundary.decision.md)
  - Accepted test boundary for proving the examples' own OpenTelemetry wiring:
  launch the order and product binaries as child processes, capture decoded
  OTLP/HTTP metrics/traces/logs through the receiver extracted from `otlp_wire`,
  keep `tests/distributed-cache` in-process, and leave the collector/Elastic
  stack as deployment proof rather than the first automated gate. Records two
  bounds: the gate stops the children with SIGINT because that is all the
  examples handle — leaving SIGTERM-based orchestrators uncovered, as compose's
  `stop_signal` already concedes — and it stretches every export interval past
  its own lifetime so that arrival proves the shutdown flush rather than a timer.
  Status: Accepted.
- [decisions/kafkaman-otel-extraction.decision.md](decisions/kafkaman-otel-extraction.decision.md)
  - Ships the pipeline as `crates/kafkaman-otel`, an opt-in leaf crate the facade
    deliberately does not re-export — a `kafkaman::otel` would put the SDK into
    `crates/kafkaman`'s graph and fail the boundary check. Amends
    pipeline-ownership item 6 from two exporter locations to three, and adds a
    `cargo tree` assertion that the facade cannot reach the crate, so the
    omission from the forbidden list is enforced rather than trusted.
    Status: Accepted.
- [decisions/telemetry-pipeline-ownership.decision.md](decisions/telemetry-pipeline-ownership.decision.md)
  - Host owns the OpenTelemetry SDK; library crates depend on the API crate only.
  Instruments move from a process-wide `OnceLock` to per-run-loop construction,
  fixing a silent binding hazard that made the metric surface both fragile and
  untestable. Status: Accepted.
- [decisions/metric-instrument-and-attribute-schema.decision.md](decisions/metric-instrument-and-attribute-schema.decision.md)
  - Metric names, kinds, units, and attributes as a public compatibility surface:
  keep the `kafkaman.*` namespace, add standard messaging attributes, add latency
  histograms and queue-depth gauges, and pin the ingest disjointness invariant
  with a test rather than a `debug_assert`. Status: Accepted.
- [decisions/trace-context-propagation-and-w3c-headers.decision.md](decisions/trace-context-propagation-and-w3c-headers.decision.md)
  - W3C `traceparent`/`tracestate` as a third Kafka header namespace, amending the
  ratified two-namespace model; trace context persisted on the outbox row so the
  publish span stays causally linked to the enqueue that created it; consumer
  spans link by default, with an explicit parented handoff mode for APM
  waterfalls. Amended 2026-08-29: capture names its span, closing the gap between
  what the decision assumed and what the code enforced. Status: Accepted.
- [decisions/telemetry-backend-and-example-topology.decision.md](decisions/telemetry-backend-and-example-topology.decision.md)
  - Elastic as the reference backend (not a required one); the collector is the
  production topology. Amended 2026-08-29: the example collector is Elastic Agent
  in OpenTelemetry mode, for the `elasticapm` components Kibana's APM views read,
  and its traces pipeline drops `/health` spans. Amended 2026-08-27: the example
  runs a collector too. The
  direct path was reversed on measurement — Elasticsearch's native `/_otlp`
  endpoint is metrics-only, so the example had been discarding every span and log
  record. Status: Accepted.
- [decisions/missing-handler-dispatch-policy.decision.md](decisions/missing-handler-dispatch-policy.decision.md)
  - Missing handlers are row-level durable dispatch failures recorded under the
    claimed row lock, parking the row without head-of-line blocking younger
    rows. Amended 2026-08-26: the router lookup stays ahead of the cache upsert
    when handlers move after it, so an unregistered type still parks its row
    without advancing the cache — and a builder `cache::<T>()` role installs a
    no-op handler, so builder-registered types cannot reach this path at all.
    Status: Accepted.
- [decisions/outbox-retention-policy.decision.md](decisions/outbox-retention-policy.decision.md)
  - Only the outbox is purged: `Published` and `Superseded` rows past a configured
    window, in bounded batches, with `Failed` audit rows spared unless opted in.
    Received tables are never purged because their dedupe window *is* their
    retention window; cache tables are the state. Scope is inherited from the
    restore proposal's drop/protect/rebuild split rather than argued fresh. Status:
    Accepted.
- [decisions/observability-operability-policy.decision.md](decisions/observability-operability-policy.decision.md)
  - M6 accepts tracing as the span/event surface, direct OpenTelemetry metrics,
    low-cardinality labels, runtime observability config with per-message
    overrides, sanitized reusable Axum admin routes, and host-owned exporters,
    subscribers, and admin-route access control. Status: Accepted.
- [decisions/dispatch-infrastructure-error-classification.decision.md](decisions/dispatch-infrastructure-error-classification.decision.md)
  - Post-handler infrastructure errors, including poisoned transactions after a
    swallowed SQL error, are recorded as receive failure accounting with a
    separate-connection fallback when rollback cannot run. Status: Accepted.
- [decisions/dispatch-stats-semantics.decision.md](decisions/dispatch-stats-semantics.decision.md)
  - `DispatchStats.failed` counts committed durable failure records; competing
    dispatchers skip a locked row while failure accounting is in flight. Status:
    Accepted.
- [decisions/kafka-ingest-identity-and-ordering.decision.md](decisions/kafka-ingest-identity-and-ordering.decision.md)
  - Kafka ingest requires an idempotency key, writes the received row before
    committing the broker offset, and preserves reserved kafkaman metadata
    headers separately from user headers. Status: Accepted.
- [decisions/ingest-poison-quarantine-policy.decision.md](decisions/ingest-poison-quarantine-policy.decision.md)
  - Ingest may commit past deterministic poison only after a durable quarantine
    row is written; repeated schema/deserialization skips trip a circuit breaker;
    message-id conflicts are identity anomalies, not normal duplicates. Status:
    Accepted.
- [decisions/receive-handler-surface-scope.decision.md](decisions/receive-handler-surface-scope.decision.md)
  - M3 keeps the closure + `ReceivedMeta` handler surface and adds
    `enqueue_on_connection` for consume-then-produce atomicity; the larger Tower
    handler surface remains deferred. Status: Accepted.
- [decisions/typed-idempotency-identity-and-error-row-symmetry.decision.md](decisions/typed-idempotency-identity-and-error-row-symmetry.decision.md)
  - Idempotency is a typed SHA-256 digest plus retained caller-provided JSON
    source, while send and receive share transactional error-row semantics:
    record invalid/problem work, return an error, allow rollback, and have
    workers claim only non-error rows. Bounds the rule to sends that are safe to
    persist, so a reserved-header rejection deliberately leaves no audit row —
    recording it would write the offending header into the ledger. Explains the
    send/receive difference as transaction ownership rather than inconsistency,
    and why rollback is recovered by redelivery rather than by the audit row.
    Status: Accepted.

- [decisions/entity-first-propagation-model.decision.md](decisions/entity-first-propagation-model.decision.md)
  - Propagation is now kafkaman's product purview: compact domain entity
    snapshots, durable entity outbox/inbox plumbing, guarded cache tables,
    advisory origin intent, and soft-delete-first deletion. **Amended
    2026-08-13:** the
    convergence ordinal is the Kafka offset already stored on received rows,
    made trustworthy by key-serialized per-entity outbox supersede. Removes the
    producer-side version, the high-water table, the monotonicity constraint, the
    `kafkaman-entity-version` header, and the domain-version override; adds
    state-sourced republish and topic-lifecycle invalidation. **Amended
    2026-08-14:** non-entity work items, commands, jobs, emails, payments,
    analytics events, and direct transport are outside kafkaman's product scope.
    Status: Accepted.

- [decisions/messaging-scope-and-receive-model.decision.md](decisions/messaging-scope-and-receive-model.decision.md)
  - Originally accepted a durable-execution-first core, Kafka-only transport in
  v1, and fire-and-forget receive with durable status. **Amended 2026-08-14:**
  compact entity-cache propagation is the v1 product scope; non-entity durable
  work and direct transport are outside purview. Status: Accepted.
- [decisions/message-identity-and-header-namespace.decision.md](decisions/message-identity-and-header-namespace.decision.md)
  - V1 persisted messages require an `idempotency_key`; received tables dedup on
  per-type unique idempotency keys; `kafkaman-*` Kafka headers are reserved and
  user headers with that prefix are rejected. Status: Accepted.
- [decisions/retry-backoff-dlq-policy.decision.md](decisions/retry-backoff-dlq-policy.decision.md)
  - Retry/backoff/DLQ policy is runtime config in `kafkaman.toml`, with common
  defaults plus per-message-type overrides, injected-clock tests, and a
  table-backed V1 DLQ surface. Status: Accepted.
- [decisions/v1-roadmap-execution-policy.decision.md](decisions/v1-roadmap-execution-policy.decision.md)
  - Draft decisions may contain accepted sub-decisions while full status waits
  for milestone validation; V1 work may use dependency-aware parallel worktrees.
  Status: Accepted.
- [decisions/schema-and-change-management.decision.md](decisions/schema-and-change-management.decision.md)
  - Dedicated `kafkaman` schema; distinct per-type tables from one template; a
  Rust Flyway-style change engine; no SQL functions. Amended 2026-08-26 with the
  standing rule that a table template is never edited in place — add an upgrade
  changeset and bump `template_version` — because `checksum_material` does not
  cover DDL, which makes an in-place edit invisible to the migration engine.
  Status: Accepted.
- [decisions/configuration-and-environment-model.decision.md](decisions/configuration-and-environment-model.decision.md)
  - One flat `kafkaman.toml`, rendered per environment by CI/CD from vault;
  `apply(env)` selects values not structure; tunable settings, including
  per-message retry/backoff/DLQ policy, are runtime config, not changesets.
  Status: Accepted.
- [decisions/runtime-composition-and-topology.decision.md](decisions/runtime-composition-and-topology.decision.md)
  - Schedulers are spawnable units; topology is a host choice; send-side Axum UX
  is opinionated around request transactions but M1 implements only the generic
  enqueue/relay core. Amended 2026-08-26: the planned `kafkaman-axum` crate
  becomes `kafkaman::axum` behind a feature on the facade. The HTTP-free core
  boundary this decision draws is unchanged and is why the later decision holds;
  only the crate boundary became a module boundary. Amended 2026-08-31:
  subsystem selection ships with `RuntimeBuilder::new()` defaulting to
  `Subsystems::all()` for compatibility, while `Subsystems::PIPELINE` is the
  no-purge worker preset. Ratified 2026-08-31 at the V1 gate; point 5's
  `axum-sqlx-tx` `Sender` extractor and quarantined non-transactional send were
  never built, so the send-side UX is point 6's explicit
  `kafkaman::sqlx::enqueue`. Status: Accepted.
- [decisions/runtime-builder-and-axum-composition.decision.md](decisions/runtime-builder-and-axum-composition.decision.md)
  - Core kafkaman gets a role-driven runtime builder for
    publish/cache/handle/handle_before declarations, generated kafkaman
    changelogs identified by `(role, message_type, template_version)`, topic
    convergence, migrations, worker loops, and shutdown wiring. Axum composition
    ships as a facade feature rather than a separate crate, retiring the planned
    `kafkaman-axum`. A normative list of host-owned concerns keeps the Tokio
    runtime, business schema, signals, process exit, telemetry install, config
    discovery, and the **topic-creation decision** with the caller —
    `build()` runs convergence in whatever mode the host configured and never
    defaults to or upgrades to `create`. Generated version bands carry a
    normative width, reserved range, hash-stability rule, and collision error.
    The Tower layer surface stays explicitly out of scope. Status: Accepted.
- [decisions/dispatch-handler-ordering.decision.md](decisions/dispatch-handler-ordering.decision.md)
  - Application handlers move to run *after* the cache upsert inside the
    received-row transaction, with `handle_before` as the explicit pre-image
    opt-in, and the dispatch savepoint moves ahead of the upsert so a failed
    handler still unwinds it. Neither position may suppress the upsert —
    convergence is non-negotiable and there is no ingest-time filter hook —
    while `MissingHandler` keeps short-circuiting ahead of the upsert unchanged.
    A post-upsert handler is skipped when the cache apply outcome is `Ignored`,
    so `DispatchStats.processed` stops implying the handler ran. The handler
    signature must be able to carry a tombstone before publication; the shape is
    deliberately **not** settled here. Promotion target:
    `specs/entity-first-propagation.spec.md`. Status: Accepted.
- [decisions/message-consumption-and-handler-model.decision.md](decisions/message-consumption-and-handler-model.decision.md)
  - Amended 2026-08-26 twice: the handler's position relative to the cache
    upsert is now fixed by the handler-ordering decision, and the sketch's
    `kafkaman_axum::serve` reads as `kafkaman::axum::serve`. Its Tower/extractor
    surface remains unbuilt future design space — `MessageRouter` has only `new`
    and `handler` — which the runtime builder neither builds nor forecloses.
    Receive side uses ingest and dispatch schedulers, per-type received tables,
    required idempotency-key dedup-as-log, bounded errors, and a Tower-style
    message handler stack. M3 accepts the closure + `ReceivedMeta` surface with
    `enqueue_on_connection` for atomic consume-then-produce. Status: Accepted.
- [decisions/library-test-strategy.decision.md](decisions/library-test-strategy.decision.md)
  - kafkaman tests itself with unit, Postgres integration, and full-loop tiers;
  dogfooding-first where tests sit at or above toolkit abstractions. Durable-send
  Postgres tests now use owned containers per test/harness because
  Testcontainers cleanup is `Drop`-based and static `OnceCell<ContainerAsync<_>>`
  sharing leaked containers. Ratified 2026-08-31 at the V1 gate; point 5's
  injected `Clock` was never built — retry eligibility comes from the database
  clock, so time-dependent tests set `next_attempt_at` directly. Status: Accepted.
- [decisions/consumer-test-tooling.decision.md](decisions/consumer-test-tooling.decision.md)
  - `kafkaman-test` is the consumer-facing test toolkit with Harness,
  deterministic one-step drivers, and future macro sugar. Ratified 2026-08-31 at
  the V1 gate as direction only: the `tower` `oneshot` handler tests, the
  injectable `Clock`, `#[kafkaman::test]` and its macro crate, the `TestMessage`
  builders and assertion family, and the `testcontainers` feature were never
  built. What ships is the smaller explicit `Harness`. Status: Accepted.

- [decisions/topic-convergence-and-rebuild.decision.md](decisions/topic-convergence-and-rebuild.decision.md)
  - A topic's required configuration belongs on `MessageDescriptor`, defaulted to
  `cleanup.policy=compact` alone by the model rather than declared per contract,
  and is converged at boot: `verify` by default, `create` opt-in, `off` as an
  escape hatch. Repartitioning is never performed — topics are **rebuilt** by
  republishing every entity from the owner's state, which the entity-first model
  makes possible because the log is a derived artifact, at a cost bounded by
  entity count rather than event count. The declared topic is what authorizes
  cache-origin invalidation, so a migration converges while a misconfigured
  consumer still fails terminally. Provisioning covers environment (databases,
  topics) and never schema (tables). Status: Accepted.

## Roadmaps

- [roadmaps/path-to-v1.roadmap.md](roadmaps/path-to-v1.roadmap.md) - Seven
  milestones to V1. M1 durable send, M2 change-engine/config, M3 durable
  receive, M4 retry/DLQ, M5 entity-first propagation, M6 observability, and M7
  hardening are completed and promoted to specs or closeout records.
  **Updated 2026-08-13:** entity-first propagation was inserted as M5 ahead of
  observability, because it changes the table layout dashboards would otherwise
  be built on; observability and hardening shift to M6 and M7. **Updated
  2026-08-14:** M5 is compact entity-cache purview only; delete-retention
  work-item APIs are removed from the public surface. **Updated 2026-08-24:**
  M5 is completed; M6 observability proceeded in parallel with the two-service
  example. **Updated 2026-08-24:** M6 is completed and M7 hardening was the
  remaining V1 milestone. **Updated 2026-08-31:** M7 is completed,
  `v1-acceptance.spec.md` records the accepted envelope, and the roadmap is
  ready for a V1 tag. Status: Completed.

## References

- [references/rust-kafka-outbox-ecosystem.reference.md](references/rust-kafka-outbox-ecosystem.reference.md)
  - Rust Kafka clients, nearest Rust outbox crate, and JVM/.NET comparables.
  Status: Sourced.

## Proposals

- [proposals/01-kafkaman-objectives.proposal.md](proposals/01-kafkaman-objectives.proposal.md)
  - What kafkaman is, its core promise, crate shape, and design requirements.
  Status: Proposed.
- [proposals/02-messaging-scope-kafka-command-vs-durable-execution.proposal.md](proposals/02-messaging-scope-kafka-command-vs-durable-execution.proposal.md)
  - Kafka-command-first vs propagation-first vs durable-execution-first. Status:
  Accepted, promoted to the messaging-scope decision.
- [proposals/03-direct-transport-mode.proposal.md](proposals/03-direct-transport-mode.proposal.md)
  - Explicit non-durable direct Kafka producer and consumer modes for
  high-throughput or low-durability workloads. Status: Proposed.
- [proposals/04-observability-logging-policy.proposal.md](proposals/04-observability-logging-policy.proposal.md)
  - Configurable tracing, logging, metrics, payload safety, and per-message-type
  observability policy. Status: Accepted, promoted to the observability
  operability decision and M6 spec.
- [proposals/05-deep-durability-testing.proposal.md](proposals/05-deep-durability-testing.proposal.md)
  - Reviewed living catalog of adversarial concurrency, crash, ingest, send,
  cancellation, identity-collision, atomic-chain, observability, and chaos/model
    tests for durable-execution paths. Tracks landed receive regressions and
    prioritizes rare-failure tests such as `MissingHandler` head-of-line
    blocking, failure-accounting crash windows,
  poisoned transactions after swallowed handler DB errors, consume-then-produce
  API gaps, suppressed stale-failure stats, ambiguous commit, identity conflicts,
  reserved status drift, received message-version drift, and timestamp
  test-oracle precision. Status: Proposed.
- [proposals/06-typed-idempotency-identity-and-error-row-symmetry.proposal.md](proposals/06-typed-idempotency-identity-and-error-row-symmetry.proposal.md)
  - Accepted proposal to replace raw string idempotency with a typed SHA-256
    digest plus retained JSON source and to make send/receive invalid-work
    recording symmetric and transactional. Status: Accepted.
- [proposals/07-tombstone-and-deletion-semantics.proposal.md](proposals/07-tombstone-and-deletion-semantics.proposal.md)
  - Revised 2026-08-12: the emission half is superseded by soft-delete-first in
    proposal 09, because real tombstones are reclaimed after
    `delete.retention.ms` and a long-offline cache can miss a delete. Residual
    scope is per-message-type opt-in real-tombstone *ingestion*, still required
    for foreign producers such as Debezium. Amended 2026-08-26: its *Handler
    surface* section — deletion travels in `ReceivedMeta` rather than changing
    the shape of `P` — is now on the critical path, because the runtime builder
    publishes the handler signature and absence cannot be retrofitted into `T`.
    Settled in Phase 0 of the builder plan, 2026-08-26, and written back here:
    `ReceivedMeta` is `#[non_exhaustive]` and carries a reserved `deleted` flag.
    Status: Proposed.
- [proposals/08-listen-notify-scheduler-wakeup.proposal.md](proposals/08-listen-notify-scheduler-wakeup.proposal.md)
  - Postgres LISTEN/NOTIFY as a best-effort accelerator for the relay and
    dispatch schedulers, with the interval sweep retained as the correctness
    path and as the bound on retry punctuality. Noted 2026-08-26 as wanted for
    the next developer-UX increment, paired with `max_in_flight` from proposal
    15 — the two both change `run_dispatcher` and decide different things (*when*
    a dispatcher wakes versus *how many* rows are in flight). Its own
    self-demotion to "an efficiency proposal, not a latency proposal" should
    survive implementation. Status: Proposed.
- [proposals/09-entity-first-propagation.proposal.md](proposals/09-entity-first-propagation.proposal.md)
  - Entity-first reference propagation as the headline use case: three identity
    axes, one message type across an inbox plus a guarded per-entity cache
    table, advisory `#[non_exhaustive]` origin intent, and soft-delete-first
    deletion. **Revised 2026-08-13:** selects Kafka offset as the convergence
    ordinal paired with key-serialized per-entity outbox supersede, replacing the
    outbox sequence and domain override; adds ordinal validity boundaries and
    state-sourced republish. Status: Accepted, promoted to the entity-first
    propagation decision.
- [proposals/10-cache-bootstrap-and-readiness.proposal.md](proposals/10-cache-bootstrap-and-readiness.proposal.md)
  - **Revised 2026-08-26: written for a per-process cache, which kafkaman's is
    not.** The cache is a shared Postgres table every replica queries, so the
    per-instance consumer groups it is built around all dissolve, along with its
    first open question. The hazard it misses is worse: a fresh database under a
    surviving consumer group starts at that group's committed offset, and every
    entity below it is missing permanently and silently. The replay survives,
    reframed as assign-based and non-committing; the readiness typestate survives
    too, now gating the *qualified table name* rather than a `get()` that
    deliberately does not exist. Original open questions 1-5 are dissolved or answered in place; two
    new ones replace them, and `RuntimeTasks::wait()` treating a completing loop
    as a shutdown signal is a blocking prerequisite. Status: Proposed.
- [proposals/11-restore-retention-and-schema-boundaries.proposal.md](proposals/11-restore-retention-and-schema-boundaries.proposal.md)
  - Names the operational invariants durability silently depends on: entity
    topics use compaction alone (never with delete-by-age), the outbox is
    excluded from backups and starts empty, the inbound ledger is never rewound
    past its processed-markers, a business restore needs a resync sweep, and
    irreversible actions carry their own idempotency record in an independent
    restore domain. **Amended 2026-08-24:** adds storage growth of kafkaman's own
    Postgres tables (nothing purges any table) and the invariant that index-adding
    changesets block writes, since changesets apply inside a transaction. Splits kafkaman's tables three ways by reconstructibility —
    drop / protect / rebuild — while recording that PITR is cluster-wide, so the
    split buys backup-set composition rather than independent restore. GDPR
    erasure is resolved by publishing a redacted entity; storage growth is not.
    Status: Proposed.
- [proposals/12-entity-only-message-model.proposal.md](proposals/12-entity-only-message-model.proposal.md)
  - Collapses the message model to compact entity-cache propagation only.
    **Revised 2026-08-13 after review:** temporarily selected a uniform entity
    model with a declared `compact` / `delete` retention class. **Revised
    2026-08-14:** supersedes that model and selects hard purview exclusion for
    non-entity work: emails, payments, commands, analytics events, generic jobs,
    `mutation_jobs`-style queues, and direct transport belong outside kafkaman.
    The same-day implementation removes the public retention-class API instead
    of carrying `delete` compatibility forward. Status: Accepted, promoted as
    amendments to the entity-first propagation and messaging-scope decisions.

- [proposals/23-topic-convergence-and-environment-provisioning.proposal.md](proposals/23-topic-convergence-and-environment-provisioning.proposal.md)
  - Closes the deferred boot-time compact-topic validation, and establishes topic
  rebuild as the answer to repartitioning. Motivated by direct evidence: the
  example services were observed running with `cleanup.policy=delete` on both
  `products` and `orders`, silently unable to support the rebuild the model
  promises. Rejects fixing it with a broker default, rejects a per-contract
  `topic_spec()`, and rejects a provisioner that creates tables. Status: Accepted.
- [proposals/24-kafka-broker-authentication.proposal.md](proposals/24-kafka-broker-authentication.proposal.md)
  - kafkaman offers no built-in authenticated broker connection, which contradicts
  a `verify`-by-default topic mode chosen because application principals are
  routinely ACL-denied. Proposes SASL_SSL with SCRAM through an optional `[kafka]`
  section, settles where broker credentials live, and closes a confirmed
  credential leak in config parse errors. Status: Proposed.
- [proposals/14-runtime-builder-and-axum-composition.proposal.md](proposals/14-runtime-builder-and-axum-composition.proposal.md)
  - Accepted developer-UX proposal to replace the example's manual config,
  topic, changelog, migration, relay, ingest, dispatch, and shutdown wiring with
  a repeatable publish/cache/handle/handle_before runtime builder, while keeping
  HTTP and every host-owned concern out of core kafkaman. Records why changeset
  identity must come from a library-owned table template version rather than a
  contract-side wire version, and the supporting finding that
  `checksum_material` does not cover DDL at all. Revised 2026-08-26: the
  generated-version band is now normative (width, reserved range, hash
  stability, collision error), topic-creation *authority* rather than the
  mechanism is host-owned, and the Tower layer section is corrected — that
  surface does not exist and the handler-model decision calls it future design
  space. Status: Accepted.

- [proposals/15-dispatch-concurrency-and-middleware.proposal.md](proposals/15-dispatch-concurrency-and-middleware.proposal.md)
  - Opt-in concurrent dispatch (`max_in_flight`, default 1) plus the
    three-times-deferred Tower question. Concurrency is opt-in rather than a
    tuning knob because of one finding: `recompute_availability` reads a `SUM`
    and writes it back, so two orders for one product dispatched concurrently
    under READ COMMITTED both compute a partial sum and the last writer wins —
    correct today *only* because dispatch is serial. Rejects `tower::Service`
    (handlers borrow the transaction connection, so the future is lifetime-bound;
    `retry`/`buffer` need `Clone`/`'static` requests a unique mutable borrow
    cannot give) and adopts its vocabulary instead: a `Layer` trait carrying
    `'a`. The claim layer is already concurrent-ready — `received_rows.rs:38`
    uses `FOR UPDATE SKIP LOCKED`. Leaves open whether `max_in_flight` is
    per-type or runtime-wide, and which config section owns it.
    Status: Proposed.
- [proposals/16-message-contract-derive.proposal.md](proposals/16-message-contract-derive.proposal.md)
  - `#[derive(KafkaMessage)]` for the 18 hand-written impls in the tree. Fixes
    two rules that matter more than the macro: `message_type` and `topic` stay
    explicit rather than inferred from the type name, because inferring makes a
    struct rename a silent wire-contract change; and the derive is sugar that
    never becomes load-bearing, per the standing principle that dropped
    `#[kafkaman::handler]`. Settles the finding that both example contracts define
    `partition_key` returning the same value as `entity_key`: redundant for
    routing, but load-bearing for headers, because `outbox_enqueue.rs:54` tests
    the *declared* key rather than the effective record key and so would start
    emitting `kafkaman-entity-key` on every record the moment a derive omitted it.
    Narrowing that condition is a prerequisite for the derive's default, not a
    follow-up. Status: Proposed.
- [proposals/17-kafkaman-otel-convenience-crate.proposal.md](proposals/17-kafkaman-otel-convenience-crate.proposal.md)
  - Extracts the 243-line OpenTelemetry pipeline the example services install
    into an opt-in `kafkaman-otel` crate, with a two-tier surface: one call for
    the common case, and a builder that hands back layers for a host that owns
    its subscriber. Triggered by the Phase 4 condition that deferred it — the
    wiring turned out to be the same file twice, byte for byte. Names the cost it
    accepts: every signature is an `opentelemetry` 0.32 type, so the crate breaks
    when that line breaks, and the fallback is copying the source.
    Status: Accepted.
- [proposals/18-example-telemetry-integration-tests.proposal.md](proposals/18-example-telemetry-integration-tests.proposal.md)
  - Accepted proposal to add an opt-in integration gate that starts the
    `example-order` and `example-product` binaries themselves with OTLP enabled,
    drives a real two-service flow, captures decoded OTLP metrics/traces/logs
    locally, and proves the example-owned `main.rs` telemetry init/shutdown path
    that current example, observability, and `kafkaman-otel` tests cover only
    around. The flush claim is arranged rather than hoped for: export intervals
    are pushed past the test's lifetime, so anything captured was forced out by
    `Telemetry::shutdown()`. Status: Accepted.
- [proposals/22-failure-taxonomy-and-blame.proposal.md](proposals/22-failure-taxonomy-and-blame.proposal.md)
  - Accepted proposal asking why one failure gets two different
  `urn:kafkaman:problem:*` values depending on which surface it is read from, and
  answering that `ReceivedFailureKind` is three taxonomy values and one blame
  value in the same enum, so whichever is assigned last erases the other.
  Proposes separating the two axes rather than merging the vocabularies: the
  class becomes a function of the error alone and the frame becomes its own
  field. Records why persisting the stage alone does not work, and why storing a
  second URI beside the first makes the duplication worse. Status: Accepted.
- [proposals/21-failure-examples-and-panic-containment.proposal.md](proposals/21-failure-examples-and-panic-containment.proposal.md)
  - Accepted proposal to make the example stack's failure paths drivable, asserted
  and visible, prompted by a measurement: 227,394 spans indexed with none carrying
  a failure status, no log record above `INFO`, and every DLQ empty, so the error
  half of the observability story was unproven rather than merely undemonstrated.
  Proposes a fault switch on `product`, mounting the operator routes, a six-
  scenario walkthrough, a Kibana failures panel — and containing handler panics in
  the library, because the answer to "what happens if a handler panics" turned out
  to be that one bad message killed the service permanently. Status: Accepted.
- [proposals/20-method-level-timing.proposal.md](proposals/20-method-level-timing.proposal.md)
  - Accepted proposal answering "can we time every Rust method": not in the form a
  JVM agent gives, because Rust has no runtime agent and inlining erases most
  call frames. Proposes three tiers instead — the handler phase span, an opt-in
  internal tier, and a measurement of whether continuous profiling can answer the
  rest. Status: Accepted.
- [proposals/19-apm-waterfall-traces.proposal.md](proposals/19-apm-waterfall-traces.proposal.md)
  - Accepted proposal to extend exported OpenTelemetry signals into APM-style
  waterfalls for debugging request and message latency: HTTP server spans,
  database child spans, enriched kafkaman phase spans, Elastic APM reference
  stack support, and sparse trace-correlated logs rather than increased log
  volume. Status: Accepted.
- [proposals/13-telemetry-pipeline-completion.proposal.md](proposals/13-telemetry-pipeline-completion.proposal.md)
  - Completes OpenTelemetry from instrumentation-only to a working pipeline:
  metrics, traces, logs, W3C context across the outbox and Kafka hops, and an
  Elastic/Kibana reference deployment. Records that no `opentelemetry_sdk` exists
  in the workspace, so every M6 counter is inert. Status: Accepted.

## Plans

- [plans/m7-v1-hardening.plan.md](plans/m7-v1-hardening.plan.md)
  - Completed execution plan for the final V1 hardening milestone. Phase 0
  validated the distinct-row panic breaker on 2026-08-31; Phase 1 added
  quarantine-growth visibility without adding purge behavior; Phase 2 hardened
  facade runtime shutdown ordering and supervision; Phase 3 added explicit
  subsystem selection and a no-HTTP `product-worker` example; Phase 4 completed
  broker-backed full-loop acceptance for the highest-risk durable windows; Phase
  5 promoted the V1 acceptance envelope and closed docs/examples status.
  Status: Completed.
- [plans/failure-taxonomy-separation.plan.md](plans/failure-taxonomy-separation.plan.md)
  - Executes the taxonomy/blame decision in five phases: the single coarsening in
  `kafkaman-core`, one disposition function replacing two, `FailureStage` made
  public and persisted on `ReceivedError`, regression tests for the exact
  disagreement and for old rows still reading, and the compatibility note
  carrying the stored-value migration. Status: Completed.
- [plans/failure-examples.plan.md](plans/failure-examples.plan.md)
  - Completed 2026-08-29. The panic boundary and its three deliberate-breakage
  tests, expanded by review into pre-upsert, mid-query, destructor, and
  consecutive-panic breaker coverage; the `/faults` switch;
  `examples/faults.sh` with six asserted scenarios; and the Kibana failures
  panel built on a field name verified against a real error document
  (`status.code: Error`, with `status.message` and
  `attributes.handler.outcome`). Records both bugs found by writing the
  scenarios: the operator summaries 500ing for any one-sided message type, fixed
  with `service_tables` asking the schema; and `RuntimeBuilder` ignoring
  `[retry]`, caught by a permanently failing handler taking 64s and ten attempts
  to dead-letter against a config declaring eight and ~19s. Status: Completed.
- [plans/method-level-timing.plan.md](plans/method-level-timing.plan.md)
  - Completed 2026-08-29. Records the continuous-profiling measurement and why it
  was not adopted (eBPF profiling works on Docker Desktop arm64 and sees the Rust
  binaries, but native frames are unsymbolised and Kibana ships no profiling UI),
  the `kafkaman.handler` span, the 74-function `kafkaman::internal` tier and its
  fifteen deliberate exclusions, and the durable-capture bug the tier uncovered:
  `capture_trace_context()` read the ambient span, so a nested span silently
  changed what was written to the outbox row and to the Kafka header. Status:
  Completed.
- [plans/apm-waterfall-traces.plan.md](plans/apm-waterfall-traces.plan.md)
  - Active plan whose first implementation slice landed 2026-08-29: Elastic
  Agent in OTel mode with APM enrichment, route-shaped HTTP server span names,
  bounded summary-shaped SQL child span names for example and kafkaman SQL,
  kafkaman span kind/status normalization, the relay mark under the publish
  span, `KafkaTraceHandoff` with linked default and parented example mode,
  dashboard/README workflow docs, a span-level service-name transform in the
  example collector, a handoff saved-search panel plus `just examples handoffs`
  for linked-mode/debug producer/consumer URLs, and a binary telemetry gate that
  asserts the representative HTTP -> SQL -> enqueue -> outbox SQL -> relay ->
  ingest -> dispatch -> cache SQL waterfall in one trace, OTLP span kinds, and
  exclusion of default empty scheduler poll spans. A review-fix slice the same day
  bounded the unmatched HTTP route, documented how to bound trace volume
  (`RUST_LOG`, `OTEL_TRACES_SAMPLER`, and a collector filter that drops `/health`
  spans), collapsed the `db.query` span shape and the error-status idiom into
  `kafkaman-core`, shared one Kafka round-trip drive between the linked and
  parented trace tests, and corrected the recorded reason for the `kafkaman-otel`
  layer-filter change. Residual work: slow-query proof, failure-status assertions,
  and browser-level APM UI evidence. Status: Active.
- [plans/example-telemetry-integration-tests.plan.md](plans/example-telemetry-integration-tests.plan.md)
  - Completed 2026-08-29. The binary-level telemetry gate, `tests/example-telemetry`
  behind `just examples telemetry-test`: the capture receiver extracted from
  `otlp_wire` into `tests/otlp-capture` and hardened for connection reuse, both
  example binaries launched as child processes against real Postgres/Redpanda —
  each with its own working directory for `Config::discover`, paths passed in as
  `EXAMPLE_*_BIN`, SIGINT through `rustix` because `unsafe_code` is forbidden,
  and a `Drop` guard so nothing outlives a failed assertion — asserting metrics,
  traces, logs, service names, and flush. Both deliberate breaks demonstrated;
  the second established that dropping `Telemetry` does not flush, so the
  `shutdown()` call is load-bearing. Status: Completed.
- [plans/kafkaman-otel-extraction.plan.md](plans/kafkaman-otel-extraction.plan.md)
  - Five phases: the crate with a typed error and builder tier, moving the SDK
    boundary assertion, repointing both examples, four tests the example never
    had, and the documentation. The `tls` feature was dropped mid-flight;
    the Outcome section records why. Status: Completed.
- [plans/opentelemetry-completion.plan.md](plans/opentelemetry-completion.plan.md)
  - Turns M6's OpenTelemetry instrumentation into a working pipeline: SDK-backed
  export, the provider-ordering fix, latency histograms and queue-depth gauges,
  `tracing`-to-OTel span bridging, W3C trace context across the outbox and Kafka
  hops, an OTel log appender, and a `tests/observability/` suite. Phase 0 is
  completed 2026-08-25: instruments are built by the loop or component that owns
  them instead of a process-wide `OnceLock`, counters declare units,
  and `tests/observability/provider_ordering` pins that an SDK installed after a
  relay has run still collects. Phase 1 completed the same day: latency histograms,
  observable queue-depth gauges behind a sampler loop, semconv messaging
  attributes, and five `tests/observability` binaries. Phases 2 and 3 followed:
  W3C trace context persisted on outbox *and* received rows through an additive
  migration, four kafkaman spans, a third Kafka header namespace, and sampled
  success events emitted inside the publish span so they carry the trace they
  belong to. Phases 5 and 6 followed: fourteen `tests/observability` binaries
  including an OTLP export asserted on the wire, and the M6 spec corrected.
  Two review passes followed on 2026-08-25/26: the first verified
  ten findings and fixed all ten, the largest being that the `metrics`/`traces`
  opt-out was defeated by internal crates depending on `kafkaman-core` with
  default features — now asserted on the dependency graph rather than on a build
  that succeeds either way. The second narrowed the OpenTelemetry features per
  axis, closed the last doors into an unvalidated `TraceContext`, moved
  `kafkaman.ingest` ahead of envelope decoding, added the two received-table
  changesets the DLQ queries require, and replaced `otlp_wire`'s byte-string
  search with real protobuf decoding. Phase 4's example wiring was then ported
  onto the rebased two-service example on 2026-08-27: the `order` and `product`
  binaries install the host-owned metrics/traces/logs pipeline from the
  `kafkaman-otel` crate when an OTLP endpoint is configured, the compose
  stack has an opt-in OTLP-collector/Elasticsearch/Kibana profile, and
  `just examples observe` starts the observed stack. A third review pass the same
  day fixed a `?` inside a `select!` arm that skipped both the drain and the
  telemetry flush on the failure path, and restored four `kafkaman-axum` items an
  enumerated facade re-export had dropped. The end-to-end exit was then finally
  run on 2026-08-27 — and failed: Elasticsearch's `/_otlp` is metrics-only, so
  the example had been discarding every span and log record, and the queue gauges
  had never been sampled at all because nothing called `run_queue_metrics`. Both
  are fixed; all three signals and 13 of 15 instruments now verified end to end.
  The data view and a saved-search dashboard shipped 2026-08-29 with
  `just examples all`; the dashboard now separates signals and uses a four-hour
  example window so one-shot smoke traces/logs remain visible after the run.
  Amended 2026-08-30: failed receive attempts mark `kafkaman.dispatch`, the
  dashboard separates failed transactions from failure-detail spans, and
  `tests/observability/dispatch_failure_status` pins the APM failure status
  surface. Remaining dashboard work is visual polish rather than basic
  discoverability.
  Status: Active.
- [plans/first-poc-outbox-publisher.plan.md](plans/first-poc-outbox-publisher.plan.md)
  - Smallest durable-send slice: per-type outbox table, minimal `migrate()`,
  claim-lease relay, publisher, Axum example, and crash/idempotency gates. Status:
  Completed.
- [plans/m1-durable-send-implementation.plan.md](plans/m1-durable-send-implementation.plan.md)
- Code-level M1 implementation plan for workspace/crate layout, core types,
SQLx DDL/primitives, relay, Harness, tests, and example. Status: Completed.
- [plans/m2-change-engine-config.plan.md](plans/m2-change-engine-config.plan.md)
- Completed M2 execution plan for config parsing, changelog history checksums,
  dry-run previews, migration context, and the original replay guardrails later
  narrowed by entity-first outbox replay rejection. Status: Completed.
- [plans/m3-durable-receive.plan.md](plans/m3-durable-receive.plan.md)
- M3 execution plan for durable receive: received tables, deterministic
  dispatch, handler API, Harness maturity, and Kafka ingest. First Postgres
  storage/dispatch slice implemented 2026-06-21; closed 2026-08-31, with the
  extractor/Tower, `Clock`, test-macro, and derive work recorded as deferred
  rather than pending. Status: Completed.
- [plans/m3-durable-completion.plan.md](plans/m3-durable-completion.plan.md)
- Sequenced completion of M3 after the first slice and its review fixes.
  Tests-lead phases: harden the `dispatch_once` seam against the deep-testing
  catalog (gap-revealing C1/C3/M3-stats + forced decisions), then operational
  replay/injected clock, Kafka ingest + dispatcher loop, the decision-gated
  handler surface, and spec promotion. Completed by
  [specs/m3-durable-receive.spec.md](specs/m3-durable-receive.spec.md);
  remaining chaos/model cases stay in the deep-durability hardening backlog.
  Status: Completed.

- [plans/m4-retry-backoff-dlq.plan.md](plans/m4-retry-backoff-dlq.plan.md)
- M4 reliability plan for policy-driven receive retry scheduling, table-backed
  terminal `Failed`/DLQ state, bounded error history, and redrive/admin
  surfaces. Completed by
  [specs/m4-retry-backoff-dlq.spec.md](specs/m4-retry-backoff-dlq.spec.md).
  Status: Completed.

- [plans/entity-first-propagation.plan.md](plans/entity-first-propagation.plan.md)
- Completed M5 execution plan for entity-first propagation. Validated behavior
  is promoted to `specs/entity-first-propagation.spec.md`; deferred work remains
  cache bootstrap/readiness, boot-time broker topic validation, advisory origin
  intent, proactive topic-lifecycle
  re-bootstrap hooks, soft-delete workflow/reclamation, and the two-service
  wiring example. Phase 4's state-sourced republish API, enqueue-order migration,
  transaction-isolation race gates, pagination guards, and batch-boundary pacing
  shipped 2026-10-09. Status: Completed.
- [plans/two-service-distributed-cache-example.plan.md](plans/two-service-distributed-cache-example.plan.md)
- Replaces the single send-only example app with two services — `product` and
  `order` — proving entity-first cache convergence end to end over HTTP alone.
  Records that the current example **cannot start** (no `kafkaman.toml` exists, and
  its test bypasses `Config::discover`), that nothing today tests wiring above
  `Harness`, and the derive-don't-decrement argument: availability is recomputed
  from converged state rather than decremented, so redelivery cannot double-count
  and cancellation restores the count with no compensating logic. Also records the
  handler-runs-before-cache-upsert constraint and the exclude-and-substitute
  correction it forces. Shipped 2026-08-24: `examples/{contracts,order,product}`
  and `tests/distributed-cache`, with the dispatcher-missing and
  cache-table-missing breaks demonstrated to fail the test. Two deviations, both
  recorded in the plan: per-entity version columns carry the idempotency identity,
  and the availability-only rejection runs before discontinuation rather than
  after. **Superseded in part 2026-08-26:** the handler-runs-before-cache-upsert
  constraint recorded here, and the exclude-and-substitute correction it forces,
  are reversed by
  [decisions/dispatch-handler-ordering.decision.md](decisions/dispatch-handler-ordering.decision.md);
  the rest of the plan stands. Status: Completed.
- [plans/runtime-builder-and-axum-composition.plan.md](plans/runtime-builder-and-axum-composition.plan.md)
- Completed execution plan for the accepted builder split. All seven phases
  shipped 2026-08-26: `RoleRegistry` and the generated changelog, the dispatch
  reorder with the savepoint move, `RuntimeBuilder` plus `HandlerCtx`,
  `kafkaman::axum`, and both example services refactored — `service.rs` down from
  229 to 51 lines in `order` and 201 to 55 in `product`, with
  `examples/product/src/service_manual.rs` proving the low-level path equivalent
  under the same end-to-end suite. Three plan items were revised by
  implementation: identity keys on table kind rather than registration role, the
  `handle_before` example role was dropped because skipping the recompute would
  delete the event the end-to-end test waits on, and `.meter(..)` is deferred
  until M6 merges. The four original open questions were resolved before
  implementation, and the tombstone representation was settled onto proposal 07. Seven phases:
  symbol-absence and handler-signature spec, roles plus generated changelog
  identity, the dispatch handler reorder (landable ahead of the builder, but not
  alone — it ships with the `examples/product` simplification), the core
  builder, handler context and the Axum feature, example refactor with a
  hand-wired `service_manual.rs` proving equivalence under the same end-to-end
  suite, and closeout. Carries the cross-worktree coordination items owed to
  `implementation/m6-observability`, which are the only part still outstanding.
  Status: Completed.
- [plans/outbox-retention.plan.md](plans/outbox-retention.plan.md)
- Two changes proposed together after measuring R1. The claim-order index was
  **refuted by measurement and not shipped** — the candidate predicate is an `OR`
  across two statuses, so no index can order it, and the plan is byte-identical with
  and without the index. Outbox retention shipped, with its index verified
  index-served rather than assumed. Status: Completed.
- [plans/typed-idempotency-identity-error-row-fix.plan.md](plans/typed-idempotency-identity-error-row-fix.plan.md)
- Completed fix plan for typed idempotency identity, transactional send/receive
  error-row symmetry, DLQ latest-failure-time semantics, and outbox replay
  checksum cleanup before merging M3/M4. All five pre-merge review findings are
  closed and every verification gate passes. Status: Completed.

- [plans/topic-convergence.plan.md](plans/topic-convergence.plan.md)
- Five-phase execution of the topic-convergence decision, in dependency order:
  declaration and config with no I/O, `verify`, `create`, authorized cache-origin
  invalidation, then the `examples/provision` binary. Records that the
  provisioner is Phase 5 rather than Phase 1 because it is a thin caller of
  `create` mode. Each phase carries its own deliberate-break gate, and all three
  were demonstrated by deliberate breakage rather than assumed. All five phases
  landed 2026-08-25: `example-provision` builds the databases and the compacted
  topics, both services verify at boot, `examples/initdb` is gone, and both M5
  compatibility notes strike the boot-time-validation deferral. Status: Completed.

## Checklists

(none yet)

## Archive

(none yet)
