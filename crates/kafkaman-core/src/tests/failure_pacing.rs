use std::time::{Duration, Instant};

use crate::FailurePacing;

const MS: fn(u64) -> Duration = Duration::from_millis;

#[test]
fn each_failure_waits_twice_as_long_up_to_the_limit_and_success_starts_again() {
    let mut pacer = FailurePacing::new(Duration::from_secs(1)).pacer(MS(100));
    let waits: Vec<_> = (0..6).map(|_| pacer.failed("", "away").wait).collect();
    assert_eq!(
        waits,
        [MS(100), MS(200), MS(400), MS(800), MS(1000), MS(1000)]
    );
    pacer.succeeded("");
    assert_eq!(pacer.failed("", "away").wait, MS(100));
}

#[test]
fn a_first_wait_beyond_the_limit_stays_and_one_of_zero_grows() {
    // A purger that sweeps every minute does not try every five seconds.
    let mut slow = FailurePacing::default().pacer(Duration::from_secs(60));
    for _ in 0..3 {
        assert_eq!(slow.failed("", "away").wait, Duration::from_secs(60));
    }
    let mut at_once = FailurePacing::default().pacer(Duration::ZERO);
    let waits: Vec<_> = (0..3).map(|_| at_once.failed("", "away").wait).collect();
    assert_eq!(waits, [Duration::ZERO, MS(50), MS(100)]);
}

#[test]
fn a_repetition_is_not_new_and_other_words_or_another_thing_are() {
    let mut pacer = FailurePacing::default().pacer(MS(100));
    assert!(pacer.failed("partition 0", "refused").new);
    assert!(!pacer.failed("partition 0", "refused").new);
    assert!(pacer.failed("partition 0", "timed out").new);
    assert!(pacer.failed("partition 1", "refused").new);
    assert!(!pacer.failed("partition 0", "refused").new);
}

#[test]
fn a_loop_is_back_once_and_only_when_nothing_fails() {
    let mut pacer = FailurePacing::default().pacer(MS(100));
    assert!(!pacer.succeeded(""), "it never failed");
    pacer.failed("partition 0", "refused");
    pacer.failed("partition 1", "refused");
    assert!(!pacer.succeeded("partition 0"), "the other one still fails");
    assert!(pacer.succeeded("partition 1"));
    assert!(!pacer.succeeded("partition 1"), "told already");
}

#[test]
fn a_failure_long_after_the_last_is_told_again() {
    let mut pacer = FailurePacing::default().pacer(MS(100));
    let start = Instant::now();
    assert!(pacer.failed_at(start, "", "away").new);
    assert!(
        !pacer
            .failed_at(start + Duration::from_secs(30), "", "away")
            .new
    );
    let later = pacer.failed_at(start + Duration::from_secs(600), "", "away");
    assert!(later.new);
    assert_eq!(later.wait, MS(100), "and is paced as a first one");
}

#[test]
fn a_thing_that_went_elsewhere_does_not_keep_the_loop_away() {
    let mut pacer = FailurePacing::default().pacer(MS(100));
    let start = Instant::now();
    pacer.failed_at(start, "partition 0", "refused");
    assert!(!pacer.succeeded_at(start + Duration::from_secs(1), "partition 1"));
    assert!(pacer.succeeded_at(start + Duration::from_secs(600), "partition 1"));
}

#[test]
fn the_wordings_that_are_kept_are_bounded() {
    let mut pacer = FailurePacing::default().pacer(MS(100));
    for port in 0..1_000 {
        assert!(pacer.failed("", &format!("port {port}")).new);
    }
    assert!(!pacer.failed("", "port 999").new, "the latest is known");
}

#[test]
fn a_limit_of_zero_keeps_the_loops_own_pace() {
    let mut pacer = FailurePacing::new(Duration::ZERO).pacer(MS(100));
    for _ in 0..3 {
        assert_eq!(pacer.failed("", "away").wait, MS(100));
    }
}
