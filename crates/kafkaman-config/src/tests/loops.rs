use std::time::Duration;

use kafkaman_core::FailurePacing;

use crate::tests::VALID;
use crate::Config;

fn pacing(toml: &str) -> FailurePacing {
    Config::parse(toml)
        .unwrap()
        .loops()
        .unwrap()
        .into_failure_pacing()
}

#[test]
fn an_absent_section_and_an_empty_one_are_the_defaults() {
    assert_eq!(pacing(VALID), FailurePacing::default());
    assert_eq!(pacing("[loops]"), FailurePacing::default());
}

#[test]
fn the_longest_wait_is_read_and_a_wrong_key_is_refused() {
    assert_eq!(
        pacing("[loops]\nmax_failure_wait = \"30s\"").max_wait,
        Duration::from_secs(30)
    );
    let typo = Config::parse("[loops]\nmax_wait = \"30s\"").unwrap();
    assert!(typo.loops().is_err());
}
