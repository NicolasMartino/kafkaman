use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::time::Duration;

use kafkaman_core::{
    DispatcherConfig, FailurePacing, LifecycleEmission, PurgeConfig, RelayConfig, TopicMode,
    MAX_REDRIVE_ROWS,
};
use serde::Deserialize;

use crate::duration::{deserialize_duration, deserialize_optional_duration};
use crate::observability::{validate_observability_override, validate_observability_policy};
use crate::retry::validate_policy;
use crate::{
    ConfigErrors, ConfigIssue, ObservabilityConfig, ObservabilityPolicy,
    ObservabilityPolicyOverride, RetryConfig, RetryPolicy, RetryPolicyOverride,
};

/// The `[relay]` section of `kafkaman.toml`.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RelaySection {
    pub worker_id: String,
    pub batch_limit: i64,
    #[serde(deserialize_with = "deserialize_duration")]
    pub lease_for: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub retry_after: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub poll_interval: Duration,
}

impl RelaySection {
    pub fn into_relay_config(self) -> std::result::Result<RelayConfig, String> {
        let cfg = RelayConfig {
            worker_id: self.worker_id,
            batch_limit: self.batch_limit,
            lease_for: self.lease_for,
            retry_after: self.retry_after,
            poll_interval: self.poll_interval,
            // The relay section carries no lifecycle knobs of its own; callers
            // overlay the resolved per-message-type policy with
            // `RelayConfig::lifecycle`.
            lifecycle: LifecycleEmission::default(),
        };
        cfg.validate().map_err(|err| err.to_string())?;
        Ok(cfg)
    }
}

/// The `[retention]` section of `kafkaman.toml`.
///
/// Scoped to the outbox. See the outbox retention decision for why the received
/// and cache tables are not reclaimable.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RetentionSection {
    #[serde(deserialize_with = "deserialize_duration")]
    pub outbox_after: Duration,
    pub batch_size: i64,
    #[serde(deserialize_with = "deserialize_duration")]
    pub poll_interval: Duration,
    /// Reclaim `Failed` rows too. Defaults to false: they are the invalid-send
    /// audit trail, and unlike other terminal rows nothing else carries the record
    /// that the work was rejected.
    #[serde(default)]
    pub include_failed: bool,
}

impl RetentionSection {
    pub fn into_purge_config(self) -> std::result::Result<PurgeConfig, String> {
        let cfg = PurgeConfig {
            older_than: self.outbox_after,
            batch_size: self.batch_size,
            poll_interval: self.poll_interval,
            include_failed: self.include_failed,
        };
        cfg.validate().map_err(|err| err.to_string())?;
        Ok(cfg)
    }
}

/// The `[recovery]` section of `kafkaman.toml`: how the recovery entry point
/// paces a resync and how many rows one redrive may move.
///
/// Optional, and every field too. Integers rather than unsigned types so a
/// negative value is refused with its key named, not as a serde type error.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct RecoverySection {
    /// Keys loaded per page. Must be > 0. Default 100.
    pub batch_size: i64,
    /// Sleep between pages, in milliseconds. Must be >= 0. Default 0.
    pub pause_ms: i64,
    /// Ceiling on a redrive's row count, `1..=MAX_REDRIVE_ROWS`. Default
    /// `MAX_REDRIVE_ROWS`.
    pub max_redrive_rows: i64,
}

impl Default for RecoverySection {
    fn default() -> Self {
        Self {
            batch_size: 100,
            pause_ms: 0,
            max_redrive_rows: MAX_REDRIVE_ROWS,
        }
    }
}

/// A validated `[recovery]` section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryConfig {
    pub batch_size: NonZeroUsize,
    pub pause: Duration,
    pub max_redrive_rows: i64,
}

impl RecoverySection {
    pub fn into_recovery_config(self) -> std::result::Result<RecoveryConfig, String> {
        let batch_size = usize::try_from(self.batch_size)
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| format!("batch_size must be > 0, got {}", self.batch_size))?;
        let pause = u64::try_from(self.pause_ms)
            .map(Duration::from_millis)
            .map_err(|_| format!("pause_ms must be >= 0, got {}", self.pause_ms))?;
        if !(1..=MAX_REDRIVE_ROWS).contains(&self.max_redrive_rows) {
            return Err(format!(
                "max_redrive_rows must be between 1 and {MAX_REDRIVE_ROWS}, got {}",
                self.max_redrive_rows
            ));
        }
        Ok(RecoveryConfig {
            batch_size,
            pause,
            max_redrive_rows: self.max_redrive_rows,
        })
    }
}

/// The `[dispatcher]` section of `kafkaman.toml`: how the receive dispatcher
/// paces itself and when it gives up.
///
/// Optional, and every field within it optional too, because a service that
/// never writes one gets exactly the behaviour it had before this section
/// existed.
///
/// Separate from `[retry]` rather than folded into it, even though `[retry]` is
/// otherwise the receive-dispatch section. `[retry]` is per message type, with
/// `defaults` and per-type overrides; these are per *loop*, and there is no
/// meaningful way for one message type to poll on a different interval than
/// another when a dispatcher covers exactly one type each.
#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DispatcherSection {
    /// Sleep between polls that found nothing due. Defaults to
    /// `relay.poll_interval`, which is what the dispatcher read before this
    /// section existed.
    #[serde(default, deserialize_with = "deserialize_optional_duration")]
    pub poll_interval: Option<Duration>,
    /// Distinct received rows that may panic consecutively before the dispatcher
    /// stops. Defaults to ten.
    #[serde(default)]
    pub max_consecutive_panicking_rows: Option<usize>,
}

impl DispatcherSection {
    /// Resolve against the relay's poll interval, which is the fallback.
    pub fn into_dispatcher_config(
        self,
        lifecycle: LifecycleEmission,
        relay_poll_interval: Duration,
    ) -> std::result::Result<DispatcherConfig, String> {
        let defaults = DispatcherConfig::default();
        let cfg = DispatcherConfig {
            poll_interval: self.poll_interval.unwrap_or(relay_poll_interval),
            lifecycle,
            max_consecutive_panicking_rows: self
                .max_consecutive_panicking_rows
                .unwrap_or(defaults.max_consecutive_panicking_rows),
        };
        cfg.validate().map_err(|err| err.to_string())?;
        Ok(cfg)
    }
}

/// The `[loops]` section of `kafkaman.toml`: how every loop goes on while what
/// it needs is away.
///
/// Optional, and its field too. One section for all of them, because a database
/// that is away is away for all of them.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LoopsSection {
    /// The longest wait between two failed tries. Defaults to five seconds; zero
    /// keeps every wait at the loop's own.
    #[serde(default, deserialize_with = "deserialize_optional_duration")]
    pub max_failure_wait: Option<Duration>,
}

impl LoopsSection {
    pub fn into_failure_pacing(self) -> FailurePacing {
        self.max_failure_wait
            .map_or_else(FailurePacing::default, FailurePacing::new)
    }
}

/// The `[retry]` section of `kafkaman.toml`: defaults plus per-type overrides.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RetrySection {
    pub defaults: RetryPolicy,
    #[serde(default)]
    pub messages: BTreeMap<String, RetryPolicyOverride>,
}

impl RetrySection {
    /// Validate the defaults and every override, reporting all problems at once.
    ///
    /// An override naming an unregistered message type is an error rather than a
    /// warning: it means someone configured a retry policy that will never be
    /// consulted, most likely because they typoed the type name, and a silent
    /// no-op is exactly the outcome they will not notice.
    pub fn resolve(
        self,
        registered_messages: &BTreeSet<String>,
    ) -> std::result::Result<RetryConfig, ConfigErrors> {
        let mut issues = Vec::new();
        validate_policy("retry.defaults", &self.defaults, &mut issues);

        let mut overrides = BTreeMap::new();
        for (message_type, override_policy) in self.messages {
            if !registered_messages.contains(&message_type) {
                issues.push(ConfigIssue::new(
                    format!("retry.messages.{message_type}"),
                    "message type is not registered",
                ));
            }

            // Validate the merged policy, not the override alone: an override
            // is only ever used layered onto the defaults, and a field that is
            // fine in isolation can still be invalid against what it inherits.
            let merged = override_policy.clone().apply_to(self.defaults.clone());
            validate_policy(
                &format!("retry.messages.{message_type}"),
                &merged,
                &mut issues,
            );
            overrides.insert(message_type, override_policy);
        }

        if issues.is_empty() {
            Ok(RetryConfig {
                defaults: self.defaults,
                overrides,
            })
        } else {
            Err(ConfigErrors::new(issues))
        }
    }
}

/// The `[topics]` section.
///
/// `TopicMode` itself lives in `kafkaman-core` beside the `reconcile` function
/// that gives each variant meaning, so the decision table has one home.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TopicsSection {
    #[serde(default)]
    pub mode: TopicMode,
    /// Prepended to every registered type's `TOPIC` wherever kafkaman resolves
    /// a topic at run time: enqueue, subscribe, the ingester's topic check and
    /// boot convergence. `KafkaMessage::TOPIC` itself stays the bare name.
    ///
    /// Empty, the default, means no prefix. `KAFKAMAN_TOPICS_PREFIX` overrides
    /// it; that read lives in `kafkaman-sqlx`'s `ResolvedConfig`, beside the
    /// rest of resolution, because this crate only parses the file.
    #[serde(default)]
    pub prefix: String,
}

impl TopicsSection {
    /// Check a topic prefix: empty, or `[a-z0-9][a-z0-9.-]*` ending in `.` or
    /// `-`.
    ///
    /// The trailing separator is required rather than suggested: without it,
    /// `dev-slot1` and `user.snapshot.v1` run together into a name nobody can
    /// split back apart, and two slots whose names share a stem can collide.
    pub fn validate_prefix(prefix: &str) -> std::result::Result<(), String> {
        if prefix.is_empty() {
            return Ok(());
        }
        let mut chars = prefix.chars();
        let starts_well = chars
            .next()
            .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit());
        let charset = prefix
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '.' || c == '-');
        if !starts_well || !charset {
            return Err(format!(
                "topic prefix `{prefix}` must match [a-z0-9][a-z0-9.-]*"
            ));
        }
        if !prefix.ends_with(['.', '-']) {
            return Err(format!("topic prefix `{prefix}` must end in `.` or `-`"));
        }
        Ok(())
    }
}

/// The `[observability]` section of `kafkaman.toml`: defaults plus per-type
/// overrides.
///
/// `Default` is what an absent section means, and it is deliberately the same
/// value as an empty `[observability]` table: no overrides anywhere, so every
/// policy falls through to [`ObservabilityPolicy::default`]. Writing the section
/// and leaving it empty is therefore indistinguishable from omitting it, which
/// is the property that lets the section be optional without a second code path.
#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ObservabilitySection {
    #[serde(default)]
    pub defaults: ObservabilityPolicyOverride,
    #[serde(default)]
    pub messages: BTreeMap<String, ObservabilityPolicyOverride>,
}

impl ObservabilitySection {
    pub fn resolve(
        self,
        registered_messages: &BTreeSet<String>,
    ) -> std::result::Result<ObservabilityConfig, ConfigErrors> {
        let mut issues = Vec::new();
        let defaults = self.defaults.apply_to(ObservabilityPolicy::default());
        validate_observability_policy("observability.defaults", &defaults, &mut issues);

        let mut overrides = BTreeMap::new();
        for (message_type, override_policy) in self.messages {
            if !registered_messages.contains(&message_type) {
                issues.push(ConfigIssue::new(
                    format!("observability.messages.{message_type}"),
                    "message type is not registered",
                ));
            }

            // Validate the override's own fields, not the merged result. A bad
            // default is one mistake in one place; reporting it again under
            // every message type that inherits it buries the actual fix under
            // repetitions of it.
            validate_observability_override(
                &format!("observability.messages.{message_type}"),
                &override_policy,
                &mut issues,
            );
            overrides.insert(message_type, override_policy);
        }

        if issues.is_empty() {
            Ok(ObservabilityConfig {
                defaults,
                overrides,
            })
        } else {
            Err(ConfigErrors::new(issues))
        }
    }
}
