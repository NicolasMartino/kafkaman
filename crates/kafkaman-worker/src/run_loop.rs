use std::fmt::Display;
use std::time::Duration;

use kafkaman_core::{FailurePacer, FailurePacing};
use tokio_util::sync::CancellationToken;

/// Sleep for `poll_interval`, waking early if shutdown is requested.
///
/// Returns `false` when the caller's loop should stop.
///
/// This is the one piece every run loop shares, and the one that is easy to get
/// wrong: a plain `sleep` that does not race the token makes a shutdown take a
/// full poll interval to be noticed, which on a 60-second retention interval is
/// a minute of a deploy waiting on nothing.
pub(crate) async fn sleep_or_shutdown(
    poll_interval: Duration,
    shutdown: &CancellationToken,
) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(poll_interval) => true,
        _ = shutdown.cancelled() => false,
    }
}

/// What a loop says about its failures, and how long it waits after one.
///
/// Once when it begins to fail, once when it works again. Before, each try wrote
/// its line: a worker without its database wrote ten a second for every loop.
pub(crate) struct Trouble<'a> {
    /// What failed, as the line begins: `relay cycle`.
    what: &'static str,
    message_type: &'a str,
    pacer: FailurePacer,
}

impl<'a> Trouble<'a> {
    pub(crate) fn new(
        what: &'static str,
        message_type: &'a str,
        pacing: FailurePacing,
        poll_interval: Duration,
    ) -> Self {
        Self {
            what,
            message_type,
            pacer: pacing.pacer(poll_interval),
        }
    }

    /// The wait before the next try.
    pub(crate) fn failed(&mut self, error: &dyn Display) -> Duration {
        let Self {
            what, message_type, ..
        } = *self;
        let paced = self.pacer.failed("", &error.to_string());
        let retry_ms = paced.wait.as_millis() as u64;
        if paced.new {
            tracing::error!(%error, message_type, retry_ms, "{what} failed; retrying until it goes on");
        } else {
            tracing::debug!(%error, message_type, retry_ms, "{what} failed again");
        }
        paced.wait
    }

    pub(crate) fn succeeded(&mut self) {
        if self.pacer.succeeded("") {
            tracing::info!(
                message_type = self.message_type,
                "{} goes on again",
                self.what
            );
        }
    }
}
