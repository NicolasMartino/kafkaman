# Loop Failure Pacing

- Document Class: Compatibility Note
- Status: Active
- Date: 2027-01-01
- Category: Worker and ingest loops
- Scope: How long the loops wait between failed tries and what they log
  meanwhile; `[loops]` in `kafkaman.toml`
- Sources:
  - crates/kafkaman-core/src/failure_pacing.rs
  - crates/kafkaman-worker/src/run_loop.rs
  - crates/kafkaman-rdkafka/src/consumer.rs
  - crates/kafkaman-config/src/sections.rs
  - kafkaman.example.toml
  - tests/durable-send/tests/loop_failure_pacing.rs
- Related:
  - wiki/compatibility/ingest-takes-failed-record-again.compat.md

## Behaviour before

The relay, the dispatcher, the purger and the ingester tried again at a fixed
pace and wrote an error line for every try. A service polling every 100 ms wrote
up to ten identical lines a second for each loop while its database was away.

## Behaviour now

- The first wait after a failure is the loop's own: its `poll_interval`, and for
  the ingester its `retry_delay`. Each further one is twice the last, up to
  `max_failure_wait`, five seconds by default. A cycle that goes well starts it
  again. A loop whose own wait is longer keeps it.
- A loop logs one `error` when it fails and one `info` when it goes on. A failure
  in other words is logged too, and so is one that returns after more than a
  minute of silence. Repetitions are `debug`.
- The ingester keeps troubles apart: a row the database refuses is its
  partition's, and a database that is away is the loop's. Both lines name the
  partition and the offset.
- Errors of the broker connection are read at `retry_delay` as before, without
  growing. The client queues one for each of its own tries, and at a longer wait
  they would still be being read long after the broker is back.
- The exception event of a failed `kafkaman.ingest` span (target
  `kafkaman::telemetry`) follows the same rule inside `run_ingester`: one for a
  failure, none for its repetitions, whose spans are still marked failed.
- The error counters and `IngestLoopStats::transient_errors` still count every
  failed try. There are fewer tries, so they grow more slowly in an outage.
- The queue sampler keeps its interval and also says so once.

## Log lines

| Before, for every try | Now, once | When it is over |
| --- | --- | --- |
| `relay cycle failed; retrying after poll interval` | `relay cycle failed; retrying until it goes on` | `relay cycle goes on again` |
| `receive dispatch cycle failed; …` | `receive dispatch cycle failed; …` | `receive dispatch cycle goes on again` |
| `outbox retention sweep failed; …` | `outbox retention sweep failed; …` | `outbox retention sweep goes on again` |
| `Kafka ingest failed; retrying` | `Kafka ingest failed; retrying until it goes on` | `Kafka ingest goes on again`, or `Kafka ingest receives again` for the broker |
| `queue metrics refresh failed; …`, `… timed out; …` | `queue metrics refresh failed; …` | `queue metrics refresh goes on again` |

An alert that counts error lines should use the error counters instead: a loop
that is down for an hour now writes one line, not thousands.

## Public surface and semver

Additive, a minor release:

- `kafkaman_core::{FailurePacing, FailurePacer, PacedFailure}`.
- `kafkaman_worker::{run_paced, run_dispatcher_paced, run_purger_paced}` take a
  `FailurePacing`. `run`, `run_dispatcher` and `run_purger` keep their
  signatures and use the default.
- `RdkafkaConsumer::with_failure_pacing`.
- `[loops] max_failure_wait`, `Config::loops()`, `LoopsSection`,
  `ResolvedConfig::failure_pacing` and `with_failure_pacing`. The runtime builder
  hands it to every loop.

The setting is not a field of `RelayConfig`, `DispatcherConfig` or `PurgeConfig`
because those are built as literals by adopters, and a new field would break
them.

## Migration

None. A host that assembles its own loops and wants another limit passes
`cfg.failure_pacing` to the `_paced` functions and to the consumer. To keep the
fixed pace, set `max_failure_wait = "0s"`; the lines are still said once.
