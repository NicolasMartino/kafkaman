//! The vocabulary every other kafkaman crate speaks: envelopes, identities,
//! statuses, row shapes, and the two runtime configs.
//!
//! Nothing here performs I/O. Every error is a validation failure on
//! caller-supplied data, which is why [`Error`] has no transient variant and
//! nothing in this crate is worth retrying.
//!
//! Each module declares its own imports rather than inheriting the crate root's,
//! so a module's dependencies are visible at the top of the file that has them.
//! The root declares the module graph and the public surface, and nothing else.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub type Result<T, E = Error> = std::result::Result<T, E>;

mod dispatcher_config;
/// Declares enums together with the `ALL` arrays derived from them. Used through
/// `sql_enum!` and `discriminant_enum!` rather than called directly, which is why
/// it is private.
mod enum_macros;
mod envelope;
mod error;
mod failure_kind;
mod failure_pacing;
mod idempotency;
mod identifier;
mod lifecycle;
mod message;
mod purge_config;
mod redrive;
mod relay_config;
mod rows;
mod span;
mod status;
mod text;
mod topics;
mod trace;

/// Serde support for [`ReceivedFailureKind`] as an RFC 9457 `type` URI. Named in
/// `#[serde(with = "crate::problem_type")]` attributes rather than called
/// directly, which is why it is private.
mod problem_type;

pub mod problem;
pub mod rfc9557;

pub use dispatcher_config::DispatcherConfig;
pub use envelope::Envelope;
pub use error::Error;
pub use failure_kind::{FailureStage, ReceivedFailureKind, ReceivedIngestFailureKind};
pub use failure_pacing::{FailurePacer, FailurePacing, PacedFailure};
pub use idempotency::{
    IdempotencyIdentity, IdempotencyKey, IdempotencySource, IntoIdempotencyIdentity,
    STRING_SOURCE_IDEMPOTENCY_NAMESPACE,
};
pub use identifier::SqlIdentifier;
pub use lifecycle::{LifecycleEmission, LifecycleSampler};
pub use message::{reserved_header, KafkaMessage, MessageDescriptor, RESERVED_HEADER_PREFIX};
pub use problem::ProblemType;
pub use purge_config::{PurgeConfig, PurgeStats};
pub use redrive::MAX_REDRIVE_ROWS;
pub use relay_config::{RelayConfig, RelayStats};
pub use rows::{
    ClaimedOutboxRow, MarkOutcome, OutboxRow, PublishAck, PublishedRecord, ReceivedError,
    ReceivedMeta, ReceivedRow,
};
pub use span::{
    record_error, record_exception, record_exception_as, InstrumentDb, TELEMETRY_TARGET,
};
pub use status::{OutboxStatus, ReceiveStatus};
pub use text::panic_message;
pub use topics::{
    reconcile, CleanupPolicy, ObservedTopic, PartitionDrift, TopicAction, TopicMode, TopicOutcome,
    TopicSpec,
};
pub use trace::{
    add_link, attach, capture_trace_context, capture_trace_context_of, set_parent, TraceContext,
    TraceScope,
};

/// Re-exported so [`db_span!`] and [`db_poll_span!`] expand without the calling
/// crate needing `tracing` in its own dependency list.
#[doc(hidden)]
pub use tracing as __tracing;

#[cfg(test)]
mod tests;
