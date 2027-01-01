//! What the worker loops say and do while their database is away: one line when
//! they begin to fail, one when they go on, and no try every poll interval.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use std::time::Duration;

use durable_send_tests::{restartable_postgres, ProductSnapshot, Said, TestResult};
use kafkaman_core::{DispatcherConfig, PurgeConfig, RelayConfig};
use kafkaman_sqlx::MessageRouter;
use kafkaman_test::Harness;
use sqlx::postgres::PgPoolOptions;
use tokio_util::sync::CancellationToken;

const POLL: Duration = Duration::from_millis(50);

/// On one thread, so that the thread's subscriber hears every loop.
#[tokio::test]
async fn a_loop_says_once_that_it_fails_and_once_that_it_goes_on() -> TestResult {
    let (postgres, url) = restartable_postgres().await?;
    let harness = Harness::connect(&url).await?;
    let outbox = harness.outbox_table::<ProductSnapshot>().await?;
    let received = harness.received_table::<ProductSnapshot>().await?;
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(200))
        .connect(&url)
        .await?;

    let (said, _listening) = Said::listen();
    let shutdown = CancellationToken::new();
    let relay = tokio::spawn(kafkaman_worker::run(
        pool.clone(),
        harness.publisher(),
        outbox.clone(),
        RelayConfig {
            poll_interval: POLL,
            ..RelayConfig::default()
        },
        shutdown.clone(),
    ));
    let dispatcher = tokio::spawn(kafkaman_worker::run_dispatcher(
        pool.clone(),
        received,
        MessageRouter::new(),
        DispatcherConfig {
            poll_interval: POLL,
            ..DispatcherConfig::default()
        },
        shutdown.clone(),
    ));
    let purger = tokio::spawn(kafkaman_worker::run_purger(
        pool,
        outbox,
        PurgeConfig {
            poll_interval: POLL,
            ..PurgeConfig::default()
        },
        shutdown.clone(),
    ));

    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(said.is_empty(), "all is well so far");
    postgres.stop().await?;
    tokio::time::sleep(Duration::from_secs(10)).await;
    postgres.start().await?;
    // The longest wait, and the time the database takes to answer.
    tokio::time::sleep(Duration::from_secs(8)).await;
    shutdown.cancel();
    relay.await??;
    dispatcher.await??;
    purger.await??;

    for what in [
        "relay cycle",
        "receive dispatch cycle",
        "outbox retention sweep",
    ] {
        let told = said.errors(&format!("{what} failed; retrying until it goes on"));
        let again = said.errors(&format!("{what} failed again"));
        let back = said.errors(&format!("{what} goes on again"));
        assert!(!told.is_empty(), "{what}: nobody said that it fails");
        let mut wordings = told.clone();
        wordings.sort();
        wordings.dedup();
        assert_eq!(
            wordings.len(),
            told.len(),
            "{what} repeated itself: {told:?}"
        );
        assert!(!again.is_empty(), "{what}: the repetitions are still there");
        // A fixed pace of 50 ms and 200 ms for a connection would be 40 tries.
        let tries = told.len() + again.len();
        assert!(tries <= 16, "{what} tried {tries} times");
        assert_eq!(back.len(), 1, "{what} goes on, and says so once");
    }
    Ok(())
}
