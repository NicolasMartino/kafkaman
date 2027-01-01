use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};

use kafkaman_core::{
    panic_message, Envelope, IdempotencyIdentity, IdempotencyKey, IdempotencySource, KafkaMessage,
    ReceivedIngestFailureKind, TraceContext, RESERVED_HEADER_PREFIX,
};
use kafkaman_sqlx::ReceivedIngestFailure;
use rdkafka::message::{Headers, Message};
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::{Error, Result};

/// `expected_topic` is the registered topic, prefix included, which is what the
/// quarantine row should say the record ought to have arrived on.
pub(crate) fn ingest_failure_record<P, M>(
    message: &M,
    expected_topic: &str,
    kind: ReceivedIngestFailureKind,
    error: String,
) -> ReceivedIngestFailure
where
    P: KafkaMessage,
    M: Message,
{
    ReceivedIngestFailure {
        source_topic: message.topic().to_owned(),
        source_partition: message.partition(),
        source_offset: message.offset(),
        key: message.key().map(Vec::from),
        headers: all_headers(message.headers()),
        payload: message.payload().map(Vec::from),
        message_type: P::MESSAGE_TYPE.to_owned(),
        expected_topic: expected_topic.to_owned(),
        kind,
        // An error may quote the value it refuses.
        error: without_nul(&error),
    }
}

/// Every header on the record, quarantined verbatim for triage.
///
/// A list per key, because Kafka permits repeats and a quarantine record that
/// silently kept only the last one would misrepresent the thing it exists to
/// preserve. Values are lossy-decoded rather than rejected: this runs on the
/// path already handling a record known to be malformed. That includes a NUL,
/// which Postgres cannot hold: a quarantine row that cannot be written would
/// stop the partition at the very record it exists to get past.
///
/// Built as a JSON object directly instead of through `serde_json::to_value`,
/// so the signature carries no error case for a conversion that cannot fail.
/// Draining a `BTreeMap` also fixes key order regardless of whether anything in
/// the dependency graph enables serde_json's `preserve_order`.
fn all_headers<H: Headers>(headers: Option<&H>) -> serde_json::Value {
    let mut grouped: BTreeMap<String, Vec<String>> = BTreeMap::new();
    if let Some(headers) = headers {
        for header in headers.iter() {
            let value = header
                .value
                .map(|value| without_nul(&String::from_utf8_lossy(value)))
                .unwrap_or_default();
            grouped
                .entry(header.key.to_owned())
                .or_default()
                .push(value);
        }
    }

    serde_json::Value::Object(
        grouped
            .into_iter()
            .map(|(key, values)| {
                let values = values.into_iter().map(serde_json::Value::String).collect();
                (key, serde_json::Value::Array(values))
            })
            .collect(),
    )
}

fn without_nul(text: &str) -> String {
    text.replace('\0', "\u{FFFD}")
}

/// One consumed record, decoded.
pub(crate) struct DecodedRecord<P> {
    pub envelope: Envelope<P>,
    pub key: Option<Vec<u8>>,
}

/// Decode one record's payload and reserved metadata into an [`Envelope`].
///
/// Takes headers the caller has already decoded rather than decoding them
/// itself. That is not a micro-optimization: the ingest span's producer
/// handoff uses the trace context in those headers, and the span has to be open
/// before the decode it exists to describe. Scanning the header list once and
/// handing the result to both is what lets the ordering be right without paying
/// for a second pass on every record.
///
/// `expected_topic` is the registered topic, `[topics] prefix` included, rather
/// than `P::TOPIC`: a record on the bare name, or under another environment's
/// prefix, is someone else's and is refused as `UnexpectedTopic`.
pub(crate) fn record_envelope<P, M>(
    message: &M,
    expected_topic: &str,
    headers: &RecordHeaders,
) -> Result<DecodedRecord<P>>
where
    P: KafkaMessage + DeserializeOwned,
    M: Message,
{
    if message.topic() != expected_topic {
        return Err(Error::UnexpectedTopic {
            expected: expected_topic.to_owned(),
            actual: message.topic().to_owned(),
        });
    }

    let payload = message.payload().ok_or(Error::MissingPayload)?;
    let payload = catch_unwind(AssertUnwindSafe(|| serde_json::from_slice::<P>(payload)))
        .map_err(|payload| Error::PayloadPanicked(panic_message(payload)))??;
    let key = message.key().map(Vec::from);

    let mut envelope = Envelope::new(payload);
    envelope.headers = headers.user_headers();

    let idempotency_key = headers
        .get("kafkaman-idempotency-key")
        .ok_or(Error::MissingIdempotencyKey)?;
    let idempotency_key =
        IdempotencyKey::from_hex(idempotency_key).map_err(|err| Error::InvalidHeader {
            name: "kafkaman-idempotency-key",
            message: err.to_string(),
        })?;
    // Prefer the producer's source over an opaque digest, so the received row's
    // `idempotency_source` column survives the broker hop. An unparseable source
    // is not fatal: the digest is what dedupe compares, and the source is
    // explanatory metadata.
    envelope.idempotency_key = Some(
        match headers
            .get("kafkaman-idempotency-source")
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .and_then(|value| IdempotencySource::new(value).ok())
        {
            Some(source) => IdempotencyIdentity::from_parts(idempotency_key, source),
            None => IdempotencyIdentity::from_key(idempotency_key),
        },
    );
    // Event time comes from the producer when it is on the wire. Falling back to
    // `Envelope::new`'s `now()` would silently record consumer arrival time.
    if let Some(occurred_at) = headers.get("kafkaman-occurred-at") {
        envelope.occurred_at =
            kafkaman_core::rfc9557::parse(occurred_at).map_err(|err| Error::InvalidHeader {
                name: "kafkaman-occurred-at",
                message: err.to_string(),
            })?;
    }
    if let Some(message_id) = headers.get("kafkaman-message-id") {
        envelope.message_id = parse_uuid_header("kafkaman-message-id", message_id)?;
    }
    if let Some(correlation_id) = headers.get("kafkaman-correlation-id") {
        envelope.correlation_id = parse_uuid_header("kafkaman-correlation-id", correlation_id)?;
    }
    if let Some(causation_id) = headers.get("kafkaman-causation-id") {
        envelope.causation_id = Some(parse_uuid_header("kafkaman-causation-id", causation_id)?);
    }

    Ok(DecodedRecord { envelope, key })
}

/// A record's headers, decoded and split by namespace in one pass.
///
/// Envelope construction reads five reserved headers. Scanning the raw header
/// list once per lookup made that five passes over every record on the ingest
/// hot path, so this decodes once and indexes.
///
/// The maps are kept apart rather than filtered on demand because they are
/// treated differently in ways that must not be mixed up. Reserved keys are
/// matched ASCII case-insensitively and stored lowercased, so a producer writing
/// `Kafkaman-Message-Id` cannot slip a reserved key past the strip by changing
/// its case. User keys keep the case the producer wrote, because they are opaque
/// application data that is persisted and republished verbatim. And Kafka permits
/// repeated keys, which the two namespaces resolve in opposite directions — see
/// [`RecordHeaders::of`].
pub(crate) struct RecordHeaders {
    /// Producer-set headers, keys exactly as written.
    user: BTreeMap<String, String>,
    /// Reserved `kafkaman-` headers, keys lowercased for lookup.
    reserved: BTreeMap<String, String>,
    /// W3C trace headers — exactly `traceparent` and `tracestate` — lowercased.
    ///
    /// A third namespace rather than a corner of either existing one. They are
    /// not `kafkaman-` prefixed, because the whole point of the standard is that
    /// anyone can read them; and they are not user headers, because a producer
    /// did not set them, a tracing SDK did. Handing them to application code as
    /// though the producer had sent them would misrepresent both.
    trace: BTreeMap<String, String>,
}

impl RecordHeaders {
    pub(crate) fn of<M: Message>(message: &M) -> Self {
        let mut user = BTreeMap::new();
        let mut reserved = BTreeMap::new();
        let mut trace = BTreeMap::new();

        if let Some(headers) = message.headers() {
            for header in headers.iter() {
                // A valueless header is indistinguishable from an absent one
                // here, and neither carries anything worth persisting.
                let Some(value) = header.value else {
                    continue;
                };
                let value = String::from_utf8_lossy(value).into_owned();
                let lowercased = header.key.to_ascii_lowercase();

                // The two namespaces resolve duplicates in opposite directions,
                // and both directions are load-bearing rather than incidental.
                //
                // Reserved: first occurrence wins, so a producer cannot append a
                // second `kafkaman-message-id` to override the one the relay
                // wrote.
                //
                // User: last occurrence wins, because that is what a `BTreeMap`
                // built with `insert` does, and it is what these headers have
                // always been persisted as. Nothing about kafkaman prefers
                // either end of a duplicate run — but silently swapping which
                // copy is stored changes what lands in a received row's
                // `headers` column, so it stays as it was.
                // Trace: first occurrence wins, matching the reserved treatment
                // rather than the user one. A duplicated `traceparent` is either
                // a mistake or an attempt to redirect the trace, and neither
                // deserves the later copy.
                //
                // `tracestate` is treated the same way, and that is a deliberate
                // departure from the Recommendation, which says values from
                // multiple headers should be combined with commas. That rule
                // exists because HTTP lets one logical field be split across
                // lines, so joining restores what the sender wrote. Kafka
                // headers are a genuine multimap: two `tracestate` records are
                // two values, not one split in half. Joining them would
                // manufacture a list nobody sent — and, since each half may
                // carry the same vendor key, one the grammar forbids.
                if crate::publisher::is_trace_header(&lowercased) {
                    trace.entry(lowercased).or_insert(value);
                } else if lowercased.starts_with(RESERVED_HEADER_PREFIX) {
                    reserved.entry(lowercased).or_insert(value);
                } else {
                    user.insert(header.key.to_owned(), value);
                }
            }
        }

        Self {
            user,
            reserved,
            trace,
        }
    }

    /// The producer's trace context, if the record carries a usable one.
    ///
    /// Never an error. A record from an uninstrumented producer has none, a
    /// malformed value is dropped, and ingest proceeds identically either way —
    /// trace context is never required for a message to be correct.
    pub(crate) fn trace_context(&self) -> Option<TraceContext> {
        TraceContext::from_parts(
            self.trace.get("traceparent").cloned(),
            self.trace.get("tracestate").cloned(),
        )
    }

    /// A reserved `kafkaman-` header's value, if the record carries it.
    fn get(&self, name: &str) -> Option<&str> {
        debug_assert!(
            name.starts_with(RESERVED_HEADER_PREFIX) && name == name.to_ascii_lowercase(),
            "reserved lookups use the lowercase form of a `kafkaman-` key"
        );
        self.reserved.get(name).map(String::as_str)
    }

    /// The headers the producer set, with the reserved and trace namespaces
    /// removed.
    ///
    /// Stripping rather than trusting is what stops a foreign producer from
    /// spoofing kafkaman metadata by setting `kafkaman-message-id` itself. The
    /// trace keys are removed for a different reason: a handler that received a
    /// `traceparent` among its user headers would reasonably conclude the
    /// producer had sent it as application data.
    fn user_headers(&self) -> BTreeMap<String, String> {
        self.user.clone()
    }
}

fn parse_uuid_header(name: &'static str, value: &str) -> Result<Uuid> {
    Uuid::parse_str(value).map_err(|err| Error::InvalidHeader {
        name,
        message: err.to_string(),
    })
}
