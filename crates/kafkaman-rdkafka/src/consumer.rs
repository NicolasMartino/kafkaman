use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kafkaman_config::KafkaTraceHandoff;
use kafkaman_core::{
    Envelope, FailurePacer, FailurePacing, InstrumentDb, KafkaMessage, PacedFailure, ProblemType,
    ReceivedIngestFailureKind,
};
use kafkaman_sqlx::{
    insert_received_ingest_failure, insert_received_with_outcome, ReceivedInsertOutcome,
    ReceivedTable, ResolvedConfig,
};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Message};
use serde::de::DeserializeOwned;
use serde::Serialize;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::client::{locked, Client};
#[cfg(feature = "internal-hooks")]
use crate::hooks::{IngestCommitEvent, PostDurableWriteObserver};
use crate::ingest_record::{ingest_failure_record, record_envelope, RecordHeaders};
use crate::metrics::IngestMetrics;
use crate::{Error, IngestLoopStats, IngestStats, Result};

/// Where a record sits in the log.
///
/// Read once, at the top of [`RdkafkaConsumer::ingest_once`], and then passed
/// down. The breaker error, the commit observer, and the returned stats all
/// report a position, and reading it from the message separately at each of
/// those points is how they would come to disagree about which record they are
/// describing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RecordLocation {
    partition: i32,
    offset: i64,
}

impl RecordLocation {
    fn of<M: Message>(message: &M) -> Self {
        Self {
            partition: message.partition(),
            offset: message.offset(),
        }
    }
}

/// A record that was taken and is not acknowledged yet.
///
/// Dropping this leaves the record owed, which covers every way a turn can end
/// before its commit: an error, a panic, and a caller who stops waiting for it.
struct Unacknowledged<'a> {
    client: &'a Client,
    topic: &'a str,
    at: RecordLocation,
    acknowledged: bool,
}

impl Drop for Unacknowledged<'_> {
    fn drop(&mut self) {
        if !self.acknowledged {
            self.client
                .owe(self.topic, self.at.partition, self.at.offset);
        }
    }
}

/// How the storing of records goes, over the turns of one loop.
struct Storing {
    pacer: FailurePacer,
    /// The record of the last turn, if it received one.
    took: Option<RecordLocation>,
    /// How that record's storing failed.
    failed: Option<PacedFailure>,
}

impl Storing {
    fn new(pacer: FailurePacer) -> Self {
        Self {
            pacer,
            took: None,
            failed: None,
        }
    }

    /// Note a failure. True when it is no repetition.
    ///
    /// A row the database refuses is its partition's trouble, and the next
    /// partition's is another. A database that is away is the loop's, whichever
    /// record met it.
    fn failed(&mut self, partition: Option<i32>, err: &Error) -> bool {
        let about = partition
            .filter(|_| err.refuses_the_row())
            .map_or_else(String::new, Self::about);
        let failed = self.pacer.failed(&about, &err.to_string());
        self.failed = Some(failed);
        failed.new
    }

    /// Note a success, which ends both kinds of trouble. True when nothing fails
    /// any more and something did.
    fn succeeded(&mut self, partition: i32) -> bool {
        self.pacer.succeeded("") | self.pacer.succeeded(&Self::about(partition))
    }

    fn about(partition: i32) -> String {
        format!("partition {partition}")
    }
}

/// What became of one record, and the refusal to report if it was refused.
///
/// A quarantined record is a *handled* failure: the diagnosis is written, the
/// offset advances, the loop continues, and `ingest_once` returns `Ok`. All of
/// that is right, and it used to be the whole story — so `kafkaman.ingest`
/// reported success for a record the ingester had rejected. A poison message
/// produced no exception, no failed transaction, and no entry in any error list;
/// the only trace of it was a row in a table nobody queries. Handled is not the
/// same as fine.
///
/// The refusal travels out to `ingest_once` rather than being reported where it
/// is decided, because `kafkaman.ingest` is that function's span. Recorded from
/// inside `store` or `quarantine` it would land on those functions' own spans,
/// which are a different span from the one an operator opens and whose names are
/// deliberately not a compatibility surface.
struct IngestOutcome {
    stats: IngestStats,
    refusal: Option<Refusal>,
}

impl IngestOutcome {
    /// A record that became a row.
    const fn stored(stats: IngestStats) -> Self {
        Self {
            stats,
            refusal: None,
        }
    }

    /// A record the ingester would not store.
    fn refused(stats: IngestStats, kind: ReceivedIngestFailureKind, detail: String) -> Self {
        Self {
            stats,
            refusal: Some(Refusal { kind, detail }),
        }
    }
}

/// Why a record was refused, in the shape [`kafkaman_core::record_exception`] wants.
///
/// A value implementing `ProblemType` and `Display` rather than a URI and a
/// string passed side by side, so the ingest span is classified from the failure
/// itself — the same rule the dispatch and publish paths follow, and the reason a
/// call site cannot label a refusal as something it is not.
struct Refusal {
    kind: ReceivedIngestFailureKind,
    detail: String,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

impl ProblemType for Refusal {
    fn problem_type(&self) -> &'static str {
        self.kind.problem_type()
    }
}

pub struct RdkafkaConsumer {
    /// Shared with the thread that goes back.
    client: Arc<Client>,
    /// The records skipped since one was last stored. Records rather than a
    /// count: one that is taken again is still one, also when two partitions
    /// take turns at it.
    skipped: Mutex<BTreeSet<(String, i32, i64)>>,
    max_consecutive_skips: usize,
    failure_pacing: FailurePacing,
    #[cfg(feature = "internal-hooks")]
    post_durable_write_observer: Option<Arc<PostDurableWriteObserver>>,
}

impl std::fmt::Debug for RdkafkaConsumer {
    /// The rdkafka consumer handle has no representation; report the breaker
    /// state, which is what an operator debugging a stalled ingest needs.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RdkafkaConsumer")
            .field("consecutive_skips", &locked(&self.skipped).len())
            .field("max_consecutive_skips", &self.max_consecutive_skips)
            .finish_non_exhaustive()
    }
}

impl RdkafkaConsumer {
    const DEFAULT_MAX_CONSECUTIVE_SKIPS: usize = 10;

    pub fn new(consumer: StreamConsumer) -> Self {
        Self {
            client: Arc::new(Client::new(consumer)),
            skipped: Mutex::default(),
            max_consecutive_skips: Self::DEFAULT_MAX_CONSECUTIVE_SKIPS,
            failure_pacing: FailurePacing::default(),
            #[cfg(feature = "internal-hooks")]
            post_durable_write_observer: None,
        }
    }

    pub fn with_max_consecutive_skips(mut self, max_consecutive_skips: usize) -> Self {
        self.max_consecutive_skips = max_consecutive_skips.max(1);
        self
    }

    /// How [`Self::run_ingester`] waits between failed tries.
    pub fn with_failure_pacing(mut self, failure_pacing: FailurePacing) -> Self {
        self.failure_pacing = failure_pacing;
        self
    }

    #[cfg(feature = "internal-hooks")]
    #[doc(hidden)]
    pub fn with_seek_observer<F>(self, hook: F) -> Self
    where
        F: Fn(i32, i64) -> bool + Send + Sync + 'static,
    {
        *locked(&self.client.seek_observer) = Some(Box::new(hook));
        self
    }

    #[cfg(feature = "internal-hooks")]
    #[doc(hidden)]
    pub fn with_post_durable_write_observer<F>(mut self, hook: F) -> Self
    where
        F: Fn(IngestCommitEvent) -> Result<()> + Send + Sync + 'static,
    {
        self.post_durable_write_observer = Some(Arc::new(hook));
        self
    }

    pub fn from_brokers(brokers: &str, group_id: &str) -> Result<Self> {
        let consumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", group_id)
            .set("auto.offset.reset", "earliest")
            // Offsets are committed explicitly, after the receive row is
            // durable. Auto-commit could acknowledge a record whose row was
            // never written, which is the one loss this design must not have.
            .set("enable.auto.commit", "false")
            .create()?;
        Ok(Self::new(consumer))
    }

    pub fn subscribe(&self, topics: &[&str]) -> Result<()> {
        self.client.consumer.subscribe(topics)?;
        Ok(())
    }

    /// Consume one record and store it durably, or quarantine it.
    ///
    /// The offset is committed only after the receive row has committed, so a
    /// crash anywhere in between redelivers rather than loses. Redelivery is
    /// safe because the insert deduplicates on the idempotency key.
    ///
    /// A turn that fails, or whose future is dropped, puts the consumer back to
    /// its record, so the next turn takes the same one and no later record can
    /// acknowledge it. That holds for the breaker too: after
    /// [`Error::ConsecutiveSkipLimitExceeded`] the record that tripped it is
    /// taken again. A record the database keeps refusing therefore holds its
    /// partition until the refusal ends, unless the record itself is the reason,
    /// in which case it is quarantined. One turn at a time: two at once on the
    /// same consumer would acknowledge each other's records.
    pub async fn ingest_once<P>(&self, pool: &PgPool, cfg: &ResolvedConfig) -> Result<IngestStats>
    where
        P: KafkaMessage + DeserializeOwned + Serialize,
    {
        let pacer = self.failure_pacing.pacer(Duration::ZERO);
        self.turn::<P>(pool, cfg, &mut Storing::new(pacer)).await
    }

    /// [`Self::ingest_once`], as one of several whose failures belong together.
    async fn turn<P>(
        &self,
        pool: &PgPool,
        cfg: &ResolvedConfig,
        storing: &mut Storing,
    ) -> Result<IngestStats>
    where
        P: KafkaMessage + DeserializeOwned + Serialize,
    {
        // The registered topic, prefix included, resolved before a record is
        // taken: an unregistered type fails here without consuming anything.
        let topic = cfg.descriptor_for::<P>()?.topic;
        storing.took = None;
        // Before anything is received: behind an owed record there may be no
        // other, and `recv` would wait for one.
        if let Err(err) = self.go_back().await {
            storing.failed(None, &err);
            return Err(err);
        }
        let message = self.client.consumer.recv().await?;
        let at = RecordLocation::of(&message);
        storing.took = Some(at);
        // Declared after the message and so dropped before it, and armed before
        // anything that can fail.
        let mut taken = Unacknowledged {
            client: &self.client,
            topic: message.topic(),
            at,
            acknowledged: false,
        };
        // Headers are readable before the payload is, and that is what lets the
        // span open before the work it describes. Decoding first put the decode
        // cost outside the span and put a record that *failed* to decode outside
        // it entirely — so the one record an operator goes looking for was the
        // one with no span to find. The header scan is done once and handed to
        // both the span and the decode.
        let headers = RecordHeaders::of(&message);
        let trace_handoff = cfg
            .observability
            .policy_for(P::MESSAGE_TYPE)
            .kafka_trace_handoff;
        let span = ingest_span::<P>(&at, &topic, headers.trace_context().as_ref(), trace_handoff);
        // Captured from the ingest span by name. What lands in the received row's
        // `traceparent` is the phase, not whichever inner function happened to be
        // on the stack when the insert ran.
        let trace = kafkaman_core::capture_trace_context_of(&span);
        let result = self
            .ingest_decoded::<P>(pool, cfg, &message, at, &topic, &headers, trace)
            .instrument(span.clone())
            .await;
        // Every `Ok` has committed its offset.
        taken.acknowledged = result.is_ok();
        match &result {
            // Both arms are failures worth reporting, and only one of them is an
            // `Err`. A refusal is absorbed by design — that is what keeps the
            // partition moving — but the operator reading the error list is the
            // same one who has to go and look at the quarantine row.
            Ok(outcome) => {
                if let Some(refusal) = &outcome.refusal {
                    kafkaman_core::record_exception(&span, refusal);
                }
            }
            // The same failure is one exception to a loop, however often
            // the record is taken again. The span is marked failed each time.
            Err(err) => {
                if storing.failed(Some(at.partition), err) {
                    kafkaman_core::record_exception(&span, err);
                } else {
                    kafkaman_core::record_error(&span, err);
                }
            }
        }
        result.map(|outcome| outcome.stats)
    }

    /// Go back to what an earlier turn left unacknowledged, off the executor.
    async fn go_back(&self) -> Result<()> {
        if !self.client.owes() {
            return Ok(());
        }
        let client = Arc::clone(&self.client);
        tokio::task::spawn_blocking(move || client.go_back())
            .await
            // A panic, or a runtime that is shutting down. What is owed stays so.
            .map_err(|err| KafkaError::Seek(err.to_string()))?
    }

    /// Acknowledge the record to the broker, synchronously.
    ///
    /// A blocking network round trip on the durable path, and until it had a
    /// span of its own it was unattributed time inside `kafkaman.ingest` — the
    /// most likely thing to be slow there, and the least visible.
    #[tracing::instrument(level = "info", target = "kafkaman::internal", skip_all)]
    fn commit_record(&self, message: &BorrowedMessage<'_>) -> Result<()> {
        self.client
            .consumer
            .commit_message(message, CommitMode::Sync)?;
        Ok(())
    }

    /// Decode one record and route it to storage or quarantine.
    ///
    /// Split from [`Self::ingest_once`] only so the whole of it — decode
    /// included — runs inside one `.instrument`, rather than each arm opening a
    /// span of its own after the decision has already been made.
    #[tracing::instrument(level = "info", target = "kafkaman::internal", skip_all)]
    #[allow(clippy::too_many_arguments)]
    async fn ingest_decoded<P>(
        &self,
        pool: &PgPool,
        cfg: &ResolvedConfig,
        message: &BorrowedMessage<'_>,
        at: RecordLocation,
        expected_topic: &str,
        headers: &RecordHeaders,
        trace: Option<kafkaman_core::TraceContext>,
    ) -> Result<IngestOutcome>
    where
        P: KafkaMessage + DeserializeOwned + Serialize,
    {
        match record_envelope::<P, _>(message, expected_topic, headers) {
            Ok(record) => {
                self.store::<P>(pool, cfg, message, at, &record.envelope, record.key, trace)
                    .await
            }
            Err(err) => match err.ingest_failure_kind() {
                // A record that can never be read is quarantined and
                // acknowledged, so the partition advances past it instead of
                // every later record queueing behind one that will never parse.
                Some(kind) => {
                    self.quarantine::<P>(pool, cfg, message, at, kind, err.to_string())
                        .await
                }
                None => Err(err),
            },
        }
    }

    /// Write the receive row, then acknowledge the record.
    #[tracing::instrument(level = "info", target = "kafkaman::internal", skip_all)]
    // One more than clippy's threshold, and the same trade `dispatch_claimed_row`
    // makes: the alternative is a struct that exists only to carry them.
    #[allow(clippy::too_many_arguments)]
    async fn store<P>(
        &self,
        pool: &PgPool,
        cfg: &ResolvedConfig,
        message: &BorrowedMessage<'_>,
        at: RecordLocation,
        envelope: &Envelope<P>,
        key: Option<Vec<u8>>,
        trace: Option<kafkaman_core::TraceContext>,
    ) -> Result<IngestOutcome>
    where
        P: KafkaMessage + Serialize,
    {
        // Resolved here as well as inside the insert, so the transaction spans can
        // name the relation they act on. Construction is a string format and a
        // validation, and a config that cannot name the table fails the insert
        // either way.
        let table = ReceivedTable::for_message::<P>(cfg)?;
        let mut tx = pool
            .begin()
            .instrument_db(kafkaman_core::db_span!(
                "BEGIN",
                table.qualified_name(),
                "open ingest transaction",
            ))
            .await?;
        let outcome = match insert_received_with_outcome(
            &mut tx,
            cfg,
            envelope,
            at.partition,
            at.offset,
            key.as_deref(),
            trace,
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(err) => {
                let err = Error::of_insert(err, envelope);
                // The same policy as for a record that does not decode: one the
                // database can never hold is set aside, and anything else is
                // the database's trouble and is tried again.
                let Some(kind) = err.ingest_failure_kind() else {
                    return Err(err);
                };
                let _ = tx
                    .rollback()
                    .instrument_db(kafkaman_core::db_span!(
                        "ROLLBACK",
                        table.qualified_name(),
                        "abandon ingest transaction",
                    ))
                    .await;
                return self
                    .quarantine::<P>(pool, cfg, message, at, kind, err.to_string())
                    .await;
            }
        };

        // Rendered once rather than at each of the two places that need it: the
        // quarantine row's diagnosis and the ingest span's exception message are
        // the same sentence, and two `format!` calls are two sentences waiting to
        // disagree.
        let conflict = (outcome == ReceivedInsertOutcome::MessageIdConflict).then(|| {
            format!(
                "message_id {} conflicts with an existing receive row for another idempotency key",
                envelope.message_id
            )
        });
        let conflicted = conflict.is_some();
        if let Some(detail) = conflict.clone() {
            // The same `message_id` already identifies a different logical
            // message. Record it in the same transaction as the (rejected)
            // insert, so the audit row exists exactly when the rejection does.
            let failure = ingest_failure_record::<P, _>(
                message,
                &table.descriptor.topic,
                ReceivedIngestFailureKind::MessageIdConflict,
                detail,
            );
            insert_received_ingest_failure(&mut tx, cfg, &failure).await?;
        }
        tx.commit()
            .instrument_db(kafkaman_core::db_span!(
                "COMMIT",
                table.qualified_name(),
                "commit ingest transaction",
            ))
            .await?;

        // A conflict is a skip, and counts against the same breaker as an
        // unparseable record: a producer emitting colliding ids is as stuck as
        // one emitting malformed payloads.
        if conflicted {
            self.count_skip(message.topic(), at)?;
        } else {
            locked(&self.skipped).clear();
        }

        #[cfg(feature = "internal-hooks")]
        self.run_post_durable_write_observer(IngestCommitEvent {
            partition: at.partition,
            offset: at.offset,
            outcome,
        })?;

        self.commit_record(message)?;

        let stats = IngestStats {
            consumed: 1,
            inserted: usize::from(outcome == ReceivedInsertOutcome::Inserted),
            duplicates: usize::from(outcome == ReceivedInsertOutcome::DuplicateIdempotencyKey),
            skipped: usize::from(conflicted),
            committed: 1,
            partition: at.partition,
            offset: at.offset,
        };
        report_ingest_result(&stats);
        Ok(match conflict {
            Some(detail) => {
                IngestOutcome::refused(stats, ReceivedIngestFailureKind::MessageIdConflict, detail)
            }
            None => IngestOutcome::stored(stats),
        })
    }

    /// Store an unreadable record for triage, then acknowledge it.
    ///
    /// The quarantine row is written in its own transaction, so a breaker trip
    /// on the following line cannot roll it back — the record's diagnosis
    /// survives even when the loop stops. Redelivery after a trip re-runs this,
    /// which the `(topic, partition, offset)` primary key absorbs.
    #[tracing::instrument(level = "info", target = "kafkaman::internal", skip_all)]
    async fn quarantine<P>(
        &self,
        pool: &PgPool,
        cfg: &ResolvedConfig,
        message: &BorrowedMessage<'_>,
        at: RecordLocation,
        kind: ReceivedIngestFailureKind,
        error: String,
    ) -> Result<IngestOutcome>
    where
        P: KafkaMessage,
    {
        let table = ReceivedTable::for_message::<P>(cfg)?;
        let failure =
            ingest_failure_record::<P, _>(message, &table.descriptor.topic, kind, error.clone());
        let mut tx = pool
            .begin()
            .instrument_db(kafkaman_core::db_span!(
                "BEGIN",
                table.qualified_name(),
                "open ingest quarantine transaction",
            ))
            .await?;
        insert_received_ingest_failure(&mut tx, cfg, &failure).await?;
        tx.commit()
            .instrument_db(kafkaman_core::db_span!(
                "COMMIT",
                table.qualified_name(),
                "commit ingest quarantine transaction",
            ))
            .await?;

        // Before the Kafka offset commit: a tripped breaker must leave the offset
        // uncommitted, so the operator's fix is not raced by the loop moving on.
        self.count_skip(message.topic(), at)?;
        self.commit_record(message)?;

        let stats = IngestStats {
            consumed: 1,
            inserted: 0,
            duplicates: 0,
            skipped: 1,
            committed: 1,
            partition: at.partition,
            offset: at.offset,
        };
        report_ingest_result(&stats);
        Ok(IngestOutcome::refused(stats, kind, error))
    }

    /// Count one skip against the poison breaker, failing when it trips.
    fn count_skip(&self, topic: &str, at: RecordLocation) -> Result<()> {
        let mut skipped = locked(&self.skipped);
        // At the limit the record is not committed, so the set ends there.
        if skipped.len() < self.max_consecutive_skips {
            skipped.insert((topic.to_owned(), at.partition, at.offset));
        }
        if skipped.len() >= self.max_consecutive_skips {
            return Err(Error::ConsecutiveSkipLimitExceeded {
                limit: self.max_consecutive_skips,
                partition: at.partition,
                offset: at.offset,
            });
        }
        Ok(())
    }

    /// Runs the receive ingester until `shutdown` is cancelled or the poison breaker trips.
    ///
    /// Transient Kafka/SQL errors are retried with the same record: nothing is passed over,
    /// however long the database is away. The first wait is `retry_delay` and later ones go by
    /// [`Self::with_failure_pacing`]. A failure is logged once, and once more when the loop
    /// goes on; `transient_errors` and the error counter count every try. Deterministic
    /// poison records are handled by [`Self::ingest_once`]; if the consecutive skip limit is
    /// reached, the breaker error is returned without committing the breaker record.
    pub async fn run_ingester<P>(
        &self,
        pool: &PgPool,
        cfg: &ResolvedConfig,
        retry_delay: Duration,
        shutdown: CancellationToken,
    ) -> Result<IngestLoopStats>
    where
        P: KafkaMessage + DeserializeOwned + Serialize,
    {
        let mut loop_stats = IngestLoopStats::default();
        // Resolved at loop start, not at first record: an instrument binds to
        // whichever meter provider is installed when it is built. Building it
        // here means a host that installs its pipeline before starting the
        // ingester is reported, regardless of what else the process did first.
        //
        // The registered topic, so the series names the topic actually consumed.
        let topic = cfg.descriptor_for::<P>()?.topic;
        let metrics = IngestMetrics::new(P::MESSAGE_TYPE, topic);

        // The client queues an error for each of its own tries of a broker that is
        // away. Those are read at the first, short wait: at a longer one they
        // would still be being read long after the broker is back.
        let mut receiving = self.failure_pacing.pacer(retry_delay);
        let mut storing = Storing::new(self.failure_pacing.pacer(retry_delay));

        loop {
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Ok(loop_stats),
                result = self.turn::<P>(pool, cfg, &mut storing) => result,
            };

            if storing.took.is_some() && receiving.succeeded("") {
                tracing::info!(
                    message_type = P::MESSAGE_TYPE,
                    "Kafka ingest receives again"
                );
            }
            match result {
                Ok(stats) => {
                    if storing.succeeded(stats.partition) {
                        tracing::info!(
                            message_type = P::MESSAGE_TYPE,
                            "Kafka ingest goes on again"
                        );
                    }
                    // The per-record result is reported by `ingest_once`, inside
                    // the span that produced it. Reporting it here instead put
                    // the line outside every span the record has, which is where
                    // it stopped being findable from the trace.
                    metrics.stats(&stats);
                    loop_stats.record_cycle(&stats);
                }
                Err(err @ Error::ConsecutiveSkipLimitExceeded { .. }) => {
                    metrics.error("consecutive_skip_limit");
                    tracing::error!(error = %err, "Kafka ingest stopped after consecutive skips");
                    return Err(err);
                }
                Err(err) => {
                    loop_stats.transient_errors += 1;
                    metrics.error("transient");
                    // `None`: nothing was received.
                    let paced = storing.failed.take();
                    let new = paced.map_or_else(
                        || receiving.failed("", &err.to_string()).new,
                        |paced| paced.new,
                    );
                    let wait = paced.map_or(retry_delay, |paced| paced.wait);
                    let (partition, offset) = (
                        storing.took.map(|at| at.partition),
                        storing.took.map(|at| at.offset),
                    );
                    let retry_ms = wait.as_millis() as u64;
                    if new {
                        tracing::error!(
                            error = %err,
                            message_type = P::MESSAGE_TYPE,
                            partition,
                            offset,
                            retry_ms,
                            "Kafka ingest failed; retrying until it goes on"
                        );
                    } else {
                        tracing::debug!(
                            error = %err,
                            message_type = P::MESSAGE_TYPE,
                            partition,
                            offset,
                            retry_ms,
                            "Kafka ingest failed again"
                        );
                    }
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => return Ok(loop_stats),
                        _ = tokio::time::sleep(wait) => {}
                    }
                }
            }
        }
    }

    #[cfg(feature = "internal-hooks")]
    fn run_post_durable_write_observer(&self, context: IngestCommitEvent) -> Result<()> {
        if let Some(hook) = &self.post_durable_write_observer {
            hook(context)?;
        }
        Ok(())
    }
}

/// The span one consumed record is processed in.
///
/// By default it **links** to the producer rather than descending from it. A
/// consumer can poll a batch that holds records from many unrelated traces, so
/// parenting would attach unrelated work to whichever trace happened to be
/// first; messaging semantic conventions prescribe a link for that shape.
/// `KafkaTraceHandoff::Parented` is the explicit single-record opt-in for
/// backends that should display one distributed waterfall across the broker hop.
/// Without a producer context it is simply a root span, which is what an
/// uninstrumented producer should yield.
///
/// The receive row written inside this span stores *this* span's context, not
/// the producer's, so the dispatch that runs later descends from the ingest that
/// stored it.
fn ingest_span<P: KafkaMessage>(
    at: &RecordLocation,
    topic: &str,
    producer_trace: Option<&kafkaman_core::TraceContext>,
    trace_handoff: KafkaTraceHandoff,
) -> tracing::Span {
    let span = tracing::info_span!(
        "kafkaman.ingest",
        "otel.kind" = "consumer",
        "otel.status_code" = tracing::field::Empty,
        "otel.status_description" = tracing::field::Empty,
        "error.type" = tracing::field::Empty,
        message_type = P::MESSAGE_TYPE,
        messaging.system = "kafka",
        messaging.destination.name = topic,
        messaging.operation.name = "receive",
        messaging.kafka.partition = at.partition,
        messaging.kafka.offset = at.offset,
    );
    if let Some(trace) = producer_trace {
        match trace_handoff {
            KafkaTraceHandoff::Linked => kafkaman_core::add_link(&span, trace),
            KafkaTraceHandoff::Parented => kafkaman_core::set_parent(&span, trace),
        }
    }
    span
}

/// Report one record's classification, inside the span that produced it.
///
/// Called from `store` and `quarantine`, both of which run under the
/// `kafkaman.ingest` span `ingest_once` builds for the record. That placement is
/// the whole point: the same lines emitted from the loop after `ingest_once`
/// returns carry no trace context at all, because the span has closed by then
/// and the appender stamps records from whatever context is current.
///
/// Synchronous, so the attached context — whose guard is not `Send` — cannot be
/// held across an `await` and attribute unrelated work to this record.
fn report_ingest_result(stats: &IngestStats) {
    let span = tracing::Span::current();
    let _scope = kafkaman_core::attach(&span);

    if stats.skipped > 0 {
        tracing::warn!(
            parent: &span,
            partition = stats.partition,
            offset = stats.offset,
            skipped = stats.skipped,
            committed = stats.committed,
            "Kafka ingest skipped and quarantined record"
        );
    } else {
        tracing::debug!(
            parent: &span,
            partition = stats.partition,
            offset = stats.offset,
            inserted = stats.inserted,
            duplicates = stats.duplicates,
            committed = stats.committed,
            "Kafka ingest stored record"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn skip(consumer: &RdkafkaConsumer, topic: &str, partition: i32, offset: i64) -> Result<()> {
        consumer.count_skip(topic, RecordLocation { partition, offset })
    }

    #[tokio::test]
    async fn two_partitions_that_take_turns_are_two_skips() {
        let consumer = RdkafkaConsumer::from_brokers("127.0.0.1:1", "nobody")
            .unwrap()
            .with_max_consecutive_skips(3);
        for _ in 0..4 {
            skip(&consumer, "orders", 0, 5).unwrap();
            skip(&consumer, "orders", 1, 5).unwrap();
        }
        // The third record trips it, each time it is taken.
        for _ in 0..2 {
            assert!(matches!(
                skip(&consumer, "returns", 0, 5),
                Err(Error::ConsecutiveSkipLimitExceeded { offset: 5, .. })
            ));
        }
    }
}
