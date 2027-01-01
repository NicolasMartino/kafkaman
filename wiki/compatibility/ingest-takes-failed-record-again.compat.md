# Ingest Takes A Failed Record Again

- Document Class: Compatibility Note
- Status: Active
- Date: 2027-01-01
- Category: Durable receive ingest safety
- Scope: What `RdkafkaConsumer::ingest_once` and `run_ingester` do with a record
  that was not stored; which records are quarantined instead
- Sources:
  - crates/kafkaman-rdkafka/src/client.rs
  - crates/kafkaman-rdkafka/src/consumer.rs
  - crates/kafkaman-rdkafka/src/error.rs
  - crates/kafkaman-rdkafka/src/ingest_record.rs
  - tests/durable-send/tests/redpanda_full_loop/storage_failures.rs
- Related:
  - wiki/specs/m3-durable-receive.spec.md
  - wiki/decisions/ingest-poison-quarantine-policy.decision.md

## The fault

Every version up to `5cba3ef` lost records while the database was away. The
client moves past a record when it hands it out, and a turn whose store failed
returned its error without going back. The next turn took the next record, and
committing that one's offset acknowledged both. The first was never stored, was
not quarantined, and the consumer group showed no lag. Every outage cost the
records that were tried while it lasted, on every partition.

A turn whose future was dropped between the record and its commit (a shutdown
during the insert, when the same consumer was used again) lost its record in the
same way, and so did a quarantine row that could not be written.

## Behaviour now

- A turn that ends without its offset commit leaves its record owed. That covers
  an error, a panic and a dropped future, and costs the executor nothing: only
  the offset is noted.
- The next turn goes back to every owed record before it receives anything, by a
  seek to its topic, partition and offset. The client may answer late, so this
  runs on a blocking thread of the runtime and can be given up by a shutdown.
- Nothing is asked of the broker and the group does not rebalance, so the other
  members are not disturbed.
- If the partition was taken away meanwhile, nothing is owed any more: its next
  holder starts from the committed offset, which is this record or an earlier
  one.
- If going back fails while the partition is still held, the turn returns
  `Error::CannotGoBack` and receives nothing, on any partition. The next turn
  tries again; `run_ingester` waits in between like after any other failure.
- A record that was stored but whose offset commit failed is taken again too. It
  is known by its idempotency key and its offset is committed then, so a quiet
  partition no longer shows a lag until its next record.
- After `ConsecutiveSkipLimitExceeded` the record that tripped the breaker is the
  next one taken, also by the same consumer. Calling again after the breaker used
  to step over it. The breaker counts records, not turns: one that is skipped
  again counts once, also when several partitions take turns.

## A record the database refuses

A failed record is tried until it is stored, so it holds its partition
meanwhile. Two cases:

- The record proves that it is why: Postgres refuses a character (`22P05`,
  `22021`) and the payload, a header or the source of the key does hold a NUL,
  which Postgres has in neither `jsonb` nor `text`. It is quarantined as
  `InvalidPayload`, and the breaker counts it like any other. The quarantine row
  replaces a NUL in headers and error text by U+FFFD; the payload is kept byte
  for byte.
- Anything else is not proved to be the record's fault, because a code alone
  does not prove it. `54000` is an entity key too long for its index, but also a
  database short of MultiXacts; `22P05` is also a database whose encoding lacks a
  character; a constraint was added by someone; a panic or a type that does not
  serialize is mended by a deployment. The partition stands
  still on purpose. It shows as the loop's error line, as a growing
  `kafkaman.kafka.ingest.errors` and as lag on that partition, and it goes on by itself
  when the refusal ends. To give a record up, move the group past it with
  the broker's own tool.

## Public surface and semver

Additive: `kafkaman_rdkafka::Error` is `#[non_exhaustive]` and gains
`CannotGoBack` and `HoldsNul`. No signature, setting, table or topic changes. A patch or
minor release.

## Migration

Take the revision; nothing to configure. Records lost before are not brought
back. They are still on the topic while its retention lasts: compare the offsets
in the received table with the topic, and move the group back to the first one
that is missing. Records stored already are known by their keys.

A host that calls `ingest_once` itself and dealt with this by seeking, or by
making a new consumer after a failure, can drop that code.

## Evidence

`storage_failures.rs` runs against a real broker and database. Without the
repair every test in it fails; the numbers are in the log entry of this date.
