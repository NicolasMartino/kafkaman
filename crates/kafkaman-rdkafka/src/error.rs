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

    /// The client could not be moved back to a record that was not stored, and
    /// handed out one behind it. Nothing of it was kept: going back is tried
    /// again.
    #[error(
        "record at partition {partition} offset {offset} has to wait: offset {unstored} before it \
         is not stored yet"
    )]
    BehindUnstoredRecord {
        partition: i32,
        offset: i64,
        unstored: i64,
    },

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
            Error::Sqlx(err) if never_storable(err) => {
                Some(ReceivedIngestFailureKind::InvalidPayload)
            }
            Error::Kafka(_)
            | Error::Sqlx(_)
            | Error::Database(_)
            | Error::Delivery(_)
            | Error::Core(_)
            | Error::TopicAdmin { .. }
            | Error::BehindUnstoredRecord { .. }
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

/// Whether the record itself is why its row could not be written.
///
/// A failed record is taken again until it is stored, so one that can never be
/// stored has to be told apart or it stops its partition. Kept narrow, because
/// the other mistake is worse: a good record filed away because the database was
/// in trouble. Whatever is not listed is retried, and shows as a loop that fails
/// and a partition whose lag grows.
fn never_storable(err: &kafkaman_sqlx::Error) -> bool {
    match err {
        kafkaman_sqlx::Error::ApplicationPanicked { .. } | kafkaman_sqlx::Error::Serde(_) => true,
        kafkaman_sqlx::Error::Sqlx(sqlx::Error::Database(err)) => {
            err.code().is_some_and(|code| never_storable_code(&code))
        }
        _ => false,
    }
}

/// The SQLSTATEs that only the values of a row can cause.
pub(crate) fn never_storable_code(code: &str) -> bool {
    matches!(
        code,
        // `untranslatable_character`: a `\u0000` in `jsonb`.
        "22P05"
        // `character_not_in_repertoire`: a NUL in `text`.
        | "22021"
        // `program_limit_exceeded`: an entity key too long for its index, a
        // payload too large for `jsonb`.
        | "54000"
    )
}

impl kafkaman_core::ProblemType for Error {
    fn problem_type(&self) -> &'static str {
        use kafkaman_core::problem;
        match self {
            // Both wrappers are `#[error(transparent)]`, so they carry the inner
            // error's message; they carry its classification for the same reason.
            Self::Sqlx(error) => error.problem_type(),
            Self::Core(error) => error.problem_type(),

            Self::Kafka(_) | Self::Database(_) | Self::BehindUnstoredRecord { .. } => {
                problem::INFRASTRUCTURE
            }
            #[cfg(feature = "internal-hooks")]
            Self::Observer(_) => problem::INFRASTRUCTURE,

            Self::Serde(_) | Self::MissingPayload | Self::InvalidHeader { .. } => {
                problem::INVALID_PAYLOAD
            }

            Self::PayloadPanicked(_) => problem::APPLICATION_PANICKED,
            Self::MissingIdempotencyKey => problem::IDEMPOTENCY,
            Self::UnexpectedTopic { .. } => problem::MESSAGE_ROUTING,
            Self::Delivery(_) => problem::PUBLISH,
            Self::TopicAdmin { .. } => problem::TOPIC,
            Self::ConsecutiveSkipLimitExceeded { .. } => problem::BREAKER_TRIPPED,
        }
    }
}
