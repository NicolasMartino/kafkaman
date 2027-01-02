//! How a loop that never ends goes on while what it needs is away.
//!
//! This is the runtime half of the `[loops]` section. Like
//! [`LifecycleEmission`](crate::LifecycleEmission) it lives in core so the
//! worker and transport loops can read it without depending on TOML parsing.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

/// A failure with no successor for this long beyond its own wait is a new one
/// when it returns, even if nothing said that it ended: a quiet topic gives no
/// sign that its broker is back.
const FORGOTTEN_AFTER: Duration = Duration::from_secs(60);

/// What a zero first wait grows from. A loop may try again at once, once; a
/// wait that doubles from zero would never stop doing so.
const SHORTEST_GROWN_WAIT: Duration = Duration::from_millis(50);

/// The wordings of one failure that are remembered. An error that quotes a
/// counter or a port has a new wording each time, and a long outage must not
/// grow the process.
const WORDINGS_KEPT: usize = 32;

/// How long a loop waits between failed tries.
///
/// The first wait is the loop's own (its poll interval, or the ingester's retry
/// delay) and each further one is twice the last, up to
/// [`max_wait`](Self::max_wait). It is also how late a loop may notice that all
/// is well again, which is why the default is short.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct FailurePacing {
    /// The longest wait between two tries. A first wait that is longer stays as
    /// it is, so zero keeps the pace at the loop's own.
    pub max_wait: Duration,
}

impl Default for FailurePacing {
    fn default() -> Self {
        Self {
            max_wait: Duration::from_secs(5),
        }
    }
}

impl FailurePacing {
    pub fn new(max_wait: Duration) -> Self {
        Self { max_wait }
    }

    /// The pace of one loop, whose first wait after a failure is `first`.
    pub fn pacer(&self, first: Duration) -> FailurePacer {
        FailurePacer {
            first,
            longest: self.max_wait.max(first),
            next: first,
            troubles: BTreeMap::new(),
        }
    }
}

/// What a loop should do, and whether it should say so, after a failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct PacedFailure {
    /// How long to wait before the next try.
    pub wait: Duration,
    /// This is no repetition of a failure already told: it deserves a log line.
    /// A repetition is still worth counting.
    pub new: bool,
}

/// One loop's pace, from [`FailurePacing::pacer`].
///
/// A loop that fails is told once and a loop that works again is told once,
/// however often it tried between: a worker without its database used to write
/// ten identical lines a second for each of its loops. Nothing but a repetition
/// is left unsaid — a failure in other words, or of another thing the loop
/// works on, is its own.
#[derive(Debug)]
pub struct FailurePacer {
    first: Duration,
    longest: Duration,
    next: Duration,
    /// By what the loop worked on.
    troubles: BTreeMap<String, Trouble>,
}

#[derive(Debug)]
struct Trouble {
    told: BTreeSet<String>,
    /// From here on the trouble is an old one.
    until: Instant,
}

impl FailurePacer {
    /// `about`, what the loop worked on, failed with these words. A loop that
    /// works on one thing passes `""`.
    pub fn failed(&mut self, about: &str, error: &str) -> PacedFailure {
        self.failed_at(Instant::now(), about, error)
    }

    /// `about` went well. True when it had failed and nothing else fails now:
    /// the loop is back, which is worth a line.
    pub fn succeeded(&mut self, about: &str) -> bool {
        self.succeeded_at(Instant::now(), about)
    }

    pub(crate) fn failed_at(&mut self, now: Instant, about: &str, error: &str) -> PacedFailure {
        if self.forget(now) && self.troubles.is_empty() {
            self.next = self.first;
        }
        let wait = self.next;
        self.next = (wait * 2).max(SHORTEST_GROWN_WAIT).min(self.longest);
        let trouble = self
            .troubles
            .entry(about.to_owned())
            .or_insert_with(|| Trouble {
                told: BTreeSet::new(),
                until: now,
            });
        trouble.until = now + wait + FORGOTTEN_AFTER;
        if trouble.told.len() >= WORDINGS_KEPT && !trouble.told.contains(error) {
            trouble.told.clear();
        }
        PacedFailure {
            wait,
            new: trouble.told.insert(error.to_owned()),
        }
    }

    pub(crate) fn succeeded_at(&mut self, now: Instant, about: &str) -> bool {
        self.next = self.first;
        let ended = self.troubles.remove(about).is_some();
        let forgotten = self.forget(now);
        (ended || forgotten) && self.troubles.is_empty()
    }

    /// Drop the troubles that have not been seen for a while: a partition that
    /// moved to another member never goes well here. True when one was.
    fn forget(&mut self, now: Instant) -> bool {
        let before = self.troubles.len();
        self.troubles.retain(|_, trouble| trouble.until > now);
        self.troubles.len() < before
    }
}
