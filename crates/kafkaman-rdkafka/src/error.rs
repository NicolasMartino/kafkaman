use kafkaman_core::ReceivedIngestFailureKind;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error(transparent)]
    Kafka(#[from] rdkafka::error::KafkaError),

    #[error(transparent)]
    Sqlx(#[from] kafkaman_sqlx::Error),

    #[error(transparent)]
    Database(#[from] sqlx::Error),

    #[error(transparent)]
    Serde(#[from] serde_json::Error),

    #[error("delivery failed: {0}")]
    Delivery(String),

    #[error(transparent)]
    Core(#[from] kafkaman_core::Error),

    #[error("topic `{topic}`: {message}")]
    TopicAdmin { topic: String, message: String },

    /// An `internal-hooks` observer returned an error.
    ///
    /// Named for what it is in this crate rather than for who uses it: the
    /// feature is `internal-hooks`, the seam is an observer, and the test
    /// vocabulary belongs in `kafkaman-test`. `TestHook` was the last of it left
    /// in a production crate's public error surface.
    #[cfg(feature = "internal-hooks")]
    #[error("ingest observer failed: {0}")]
    Observer(String),

    #[error("Kafka record had no payload")]
    MissingPayload,

    #[error("payload deserializer panicked: {0}")]
    PayloadPanicked(String),

    #[error("Kafka record must include kafkaman-idempotency-key")]
    MissingIdempotencyKey,

    #[error("invalid Kafka header `{name}`: {message}")]
    InvalidHeader { name: &'static str, message: String },

    #[error("Kafka record arrived on topic `{actual}` while `{expected}` was expected")]
    UnexpectedTopic { expected: String, actual: String },

    /// The client could not be moved back to a record that is not stored.
    /// Nothing is received meanwhile, and going back is tried again.
    #[error(
        "could not go back to partition {partition} offset {offset}, which is not stored: {source}"
    )]
    CannotGoBack {
        partition: i32,
        offset: i64,
        source: Box<rdkafka::error::KafkaError>,
    },

    /// The record holds a NUL, which Postgres has in neither `jsonb` nor `text`.
    #[error("the record holds a NUL, which Postgres cannot store: {0}")]
    HoldsNul(Box<kafkaman_sqlx::Error>),

    #[error(
        "consecutive ingest skip limit {limit} reached at partition {partition} offset {offset}"
    )]
    ConsecutiveSkipLimitExceeded {
        limit: usize,
        partition: i32,
        offset: i64,
    },
}

impl Error {
    /// The quarantine class for a failure that is a property of the record
    /// itself, or `None` when the failure is environmental and a redelivery
    /// could still succeed.
    ///
    /// This is the crate's whole poison-record policy, and deliberately one
    /// list rather than two. A separate "is it deterministic?" predicate
    /// alongside a separate "what kind is it?" mapping drifts the moment a
    /// variant is added to one and not the other — and the way that drift
    /// surfaces is a transient broker error filed permanently in the ingest
    /// failure table as `InvalidPayload`, which is a lie a human then has to
    /// debug.
    ///
    /// `Some` means: quarantine the record, acknowledge the offset, and move
    /// the partition on. Retrying cannot change the outcome, so stalling on it
    /// would block every later record behind one that can never be read.
    pub(crate) fn ingest_failure_kind(&self) -> Option<ReceivedIngestFailureKind> {
        match self {
            Error::MissingPayload => Some(ReceivedIngestFailureKind::MissingPayload),
            Error::PayloadPanicked(_) => Some(ReceivedIngestFailureKind::InvalidPayload),
            Error::MissingIdempotencyKey => Some(ReceivedIngestFailureKind::MissingIdempotencyKey),
            Error::Serde(_) => Some(ReceivedIngestFailureKind::InvalidPayload),
            Error::InvalidHeader { .. } => Some(ReceivedIngestFailureKind::InvalidHeader),
            Error::UnexpectedTopic { .. } => Some(ReceivedIngestFailureKind::UnexpectedTopic),
            Error::HoldsNul(_) => Some(ReceivedIngestFailureKind::InvalidPayload),
            Error::Kafka(_)
            | Error::Sqlx(_)
            | Error::Database(_)
            | Error::Delivery(_)
            | Error::Core(_)
            | Error::TopicAdmin { .. }
            | Error::CannotGoBack { .. }
            | Error::ConsecutiveSkipLimitExceeded { .. } => None,
            #[cfg(feature = "internal-hooks")]
            Error::Observer(_) => None,
        }
    }
}

impl Error {
    /// Whether the database was there and refused this one row: a data exception,
    /// a broken constraint, or a limit.
    pub(crate) fn refuses_the_row(&self) -> bool {
        let (Error::Database(err) | Error::Sqlx(kafkaman_sqlx::Error::Sqlx(err))) = self else {
            return false;
        };
        err.as_database_error()
            .and_then(|err| err.code())
            .is_some_and(|code| {
                ["22", "23", "54"]
                    .iter()
                    .any(|class| code.starts_with(class))
            })
    }
}

impl Error {
    /// Why a record's row could not be inserted.
    ///
    /// A failed record is taken again until it is stored, so one that can never
    /// be stored has to be told apart or it stops its partition. Only what the
    /// record itself proves counts, because the other mistake is worse: a good
    /// record set aside for good. A SQLSTATE proves nothing by itself. The codes
    /// for a NUL also stand for a character the database's encoding lacks, and
    /// the one for a value over a limit also for a database short of MultiXacts;
    /// an operator can mend both. A panic while the row is made is the adopter's
    /// code, which a deployment mends. Whatever is not proved is tried again, and
    /// shows as a loop that fails and a partition whose lag grows.
    pub(crate) fn of_insert<P: serde::Serialize>(
        err: kafkaman_sqlx::Error,
        envelope: &kafkaman_core::Envelope<P>,
    ) -> Self {
        let code = match &err {
            kafkaman_sqlx::Error::Sqlx(sqlx::Error::Database(err)) => err.code(),
            _ => None,
        };
        // `untranslatable_character` in `jsonb`, `character_not_in_repertoire`
        // in `text`.
        if matches!(code.as_deref(), Some("22P05" | "22021")) && holds_nul(envelope) {
            return Self::HoldsNul(Box::new(err));
        }
        err.into()
    }
}

/// Whether a value the producer sent holds a NUL. Asked only after a refusal, so
/// that no good record pays for it.
pub(crate) fn holds_nul<P: serde::Serialize>(envelope: &kafkaman_core::Envelope<P>) -> bool {
    fn within(value: &serde_json::Value) -> bool {
        use serde_json::Value;
        match value {
            Value::String(text) => text.contains('\0'),
            Value::Array(items) => items.iter().any(within),
            Value::Object(fields) => fields
                .iter()
                .any(|(name, value)| name.contains('\0') || within(value)),
            Value::Null | Value::Bool(_) | Value::Number(_) => false,
        }
    }
    let source = envelope
        .idempotency_key
        .as_ref()
        .and_then(|key| key.source.as_ref());
    envelope
        .headers
        .iter()
        .any(|(name, value)| name.contains('\0') || value.contains('\0'))
        || source.is_some_and(|source| within(source.value()))
        || serde_json::to_value(&envelope.payload).is_ok_and(|payload| within(&payload))
}

impl kafkaman_core::ProblemType for Error {
    fn problem_type(&self) -> &'static str {
        use kafkaman_core::problem;
        match self {
            // Both wrappers are `#[error(transparent)]`, so they carry the inner
            // error's message; they carry its classification for the same reason.
            Self::Sqlx(error) => error.problem_type(),
            Self::Core(error) => error.problem_type(),

            Self::Kafka(_) | Self::Database(_) | Self::CannotGoBack { .. } => {
                problem::INFRASTRUCTURE
            }
            #[cfg(feature = "internal-hooks")]
            Self::Observer(_) => problem::INFRASTRUCTURE,

            Self::Serde(_)
            | Self::HoldsNul(_)
            | Self::MissingPayload
            | Self::InvalidHeader { .. } => problem::INVALID_PAYLOAD,

            Self::PayloadPanicked(_) => problem::APPLICATION_PANICKED,
            Self::MissingIdempotencyKey => problem::IDEMPOTENCY,
            Self::UnexpectedTopic { .. } => problem::MESSAGE_ROUTING,
            Self::Delivery(_) => problem::PUBLISH,
            Self::TopicAdmin { .. } => problem::TOPIC,
            Self::ConsecutiveSkipLimitExceeded { .. } => problem::BREAKER_TRIPPED,
        }
    }
}
