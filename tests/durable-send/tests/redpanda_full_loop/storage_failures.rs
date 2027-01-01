//! A record whose storing failed is taken again, and never passed over.
//!
//! The client moves past a record the moment it hands it out. An ingester that
//! merely retried after a failure therefore took the *next* record, and that
//! record's offset commit acknowledged both: the failed one was never stored,
//! with a consumer lag of zero and no row anywhere to say so.

use super::*;

use durable_send_tests::{restartable_postgres, Said};
use kafkaman_core::DispatcherConfig;
use kafkaman_sqlx::ResolvedConfig;
use kafkaman_worker::run_dispatcher;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

const TURN: Duration = Duration::from_secs(30);

fn producer(brokers: &str) -> TestResult<FutureProducer> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "60000")
        .create()?)
}

/// Orders `names`, in this order, on one partition.
async fn publish_orders(brokers: &str, names: &[&str]) -> TestResult {
    let producer = producer(brokers)?;
    for name in names {
        publish_order_record(
            &producer,
            OrderCreated::TOPIC,
            "one-partition",
            name,
            idempotency_headers(name),
        )
        .await?;
    }
    Ok(())
}

fn subscribed(brokers: &str, group_id: &str) -> TestResult<RdkafkaConsumer> {
    let consumer = RdkafkaConsumer::from_brokers(brokers, group_id)?;
    consumer.subscribe(&[OrderCreated::TOPIC])?;
    Ok(consumer)
}

/// Every stored order, by its place on the topic.
async fn stored(harness: &Harness) -> TestResult<Vec<String>> {
    let table = harness.received_table::<OrderCreated>().await?;
    Ok(sqlx::query_scalar(&format!(
        "SELECT payload->>'order_id' FROM {} ORDER BY source_partition, source_offset",
        table.qualified_name()
    ))
    .fetch_all(harness.pool())
    .await?)
}

async fn refuse(pool: &PgPool, table: &str, name: &str) -> TestResult {
    sqlx::query(&format!(
        "ALTER TABLE {table} ADD CONSTRAINT refused CHECK (payload->>'order_id' <> '{name}')"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

async fn refuse_no_more(pool: &PgPool, table: &str) -> TestResult {
    sqlx::query(&format!("ALTER TABLE {table} DROP CONSTRAINT refused"))
        .execute(pool)
        .await?;
    Ok(())
}

/// Drives a turn until its insert waits for a lock somebody holds on the table.
async fn until_its_insert_waits<F>(
    pool: &PgPool,
    table: &str,
    mut turn: std::pin::Pin<&mut F>,
) -> TestResult
where
    F: std::future::Future,
    F::Output: std::fmt::Debug,
{
    let waiting = format!(
        "SELECT count(*) FROM pg_stat_activity
         WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO {table}%'"
    );
    let begun = tokio::time::Instant::now();
    loop {
        tokio::select! {
            ended = &mut turn => panic!("the turn should wait for the lock: {ended:?}"),
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
        let found: i64 = sqlx::query_scalar(&waiting).fetch_one(pool).await?;
        if found == 1 {
            return Ok(());
        }
        assert!(begun.elapsed() < TURN, "the insert never came");
    }
}

#[tokio::test]
async fn a_record_the_database_refused_is_taken_again_until_it_is_stored() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    let table = harness
        .received_table::<OrderCreated>()
        .await?
        .qualified_name();
    publish_orders(&brokers, &["first", "refused", "third"]).await?;
    sqlx::query(&format!(
        "ALTER TABLE {table} ADD CONSTRAINT refused CHECK (payload->>'order_id' <> 'refused')"
    ))
    .execute(harness.pool())
    .await?;

    let consumer = subscribed(&brokers, &format!("kafkaman-refused-{}", Uuid::new_v4()))?;
    let (pool, cfg) = (harness.pool(), harness.config());
    let turn = || tokio::time::timeout(TURN, consumer.ingest_once::<OrderCreated>(pool, &cfg));
    let first = turn().await??;
    assert_eq!((first.inserted, first.committed), (1, 1));
    for _ in 0..3 {
        let err = turn().await?.expect_err("the database refuses the row");
        assert!(err.to_string().contains("refused"), "{err}");
    }
    assert_eq!(
        stored(&harness).await?,
        ["first"],
        "nothing behind it is taken"
    );

    sqlx::query(&format!("ALTER TABLE {table} DROP CONSTRAINT refused"))
        .execute(pool)
        .await?;
    for behind in 1..=2 {
        let stats = turn().await??;
        assert_eq!((stats.inserted, stats.committed), (1, 1));
        assert_eq!(stats.offset, first.offset + behind);
    }
    assert_eq!(stored(&harness).await?, ["first", "refused", "third"]);
    Ok(())
}

#[tokio::test]
async fn a_record_whose_quarantine_failed_is_taken_again_and_counts_once() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    harness.received_table::<OrderCreated>().await?;
    publish_raw_record(
        &producer(&brokers)?,
        OrderCreated::TOPIC,
        "one-partition",
        br#"{"order_id":42}"#,
        idempotency_headers("unreadable"),
    )
    .await?;
    publish_orders(&brokers, &["behind"]).await?;
    let (pool, cfg) = (harness.pool(), harness.config());
    let failures = format!("{}.received_ingest_failures", cfg.schema().quoted());
    sqlx::query(&format!(
        "ALTER TABLE {failures} ADD CONSTRAINT refused CHECK (false)"
    ))
    .execute(pool)
    .await?;

    // A breaker of two: one record that fails often is still one record.
    let consumer = subscribed(&brokers, &format!("kafkaman-noted-{}", Uuid::new_v4()))?
        .with_max_consecutive_skips(2);
    let turn = || tokio::time::timeout(TURN, consumer.ingest_once::<OrderCreated>(pool, &cfg));
    for _ in 0..3 {
        turn().await?.expect_err("the quarantine row is refused");
    }
    assert!(stored(&harness).await?.is_empty());

    sqlx::query(&format!("ALTER TABLE {failures} DROP CONSTRAINT refused"))
        .execute(pool)
        .await?;
    let noted = turn().await??;
    assert_eq!((noted.skipped, noted.committed), (1, 1));
    let behind = turn().await??;
    assert_eq!(
        (behind.inserted, behind.offset),
        (1, noted.offset + 1),
        "the one behind it follows"
    );
    Ok(())
}

#[tokio::test]
async fn a_turn_stopped_while_it_stored_leaves_its_record_for_the_next() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    let table = harness
        .received_table::<OrderCreated>()
        .await?
        .qualified_name();
    publish_orders(&brokers, &["stopped", "behind"]).await?;
    let consumer = subscribed(&brokers, &format!("kafkaman-stopped-{}", Uuid::new_v4()))?;
    let (pool, cfg) = (harness.pool(), harness.config());

    // The insert waits for the lock, and the turn is dropped while it does.
    let mut held = pool.begin().await?;
    sqlx::query(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *held)
        .await?;
    {
        let turn = consumer.ingest_once::<OrderCreated>(pool, &cfg);
        tokio::pin!(turn);
        until_its_insert_waits(pool, &table, turn.as_mut()).await?;
    }
    held.rollback().await?;

    for _ in 0..2 {
        tokio::time::timeout(TURN, consumer.ingest_once::<OrderCreated>(pool, &cfg)).await??;
    }
    assert_eq!(stored(&harness).await?, ["stopped", "behind"]);
    Ok(())
}

#[tokio::test]
async fn a_record_stored_but_not_acknowledged_is_acknowledged_by_the_next_turn() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    harness.received_table::<OrderCreated>().await?;
    publish_orders(&brokers, &["alone"]).await?;
    let failed = std::sync::atomic::AtomicBool::new(false);
    let consumer = RdkafkaConsumer::from_brokers(
        &brokers,
        &format!("kafkaman-acknowledged-{}", Uuid::new_v4()),
    )?
    .with_post_durable_write_hook(move |_| {
        if failed.swap(true, std::sync::atomic::Ordering::Relaxed) {
            Ok(())
        } else {
            Err(RdkafkaError::Observer("no commit".to_owned()))
        }
    });
    consumer.subscribe(&[OrderCreated::TOPIC])?;
    let (pool, cfg) = (harness.pool(), harness.config());
    let turn = || tokio::time::timeout(TURN, consumer.ingest_once::<OrderCreated>(pool, &cfg));
    turn()
        .await?
        .expect_err("the row is stored, its place is not");

    // No later record is needed for it: a quiet topic would look behind for ever.
    let again = turn().await??;
    assert_eq!(
        (again.inserted, again.duplicates, again.committed),
        (0, 1, 1)
    );
    assert_eq!(stored(&harness).await?, ["alone"]);
    Ok(())
}

/// Postgres has no `\0`, in `jsonb` or in `text`, so the row can never be
/// written. That is the record's own fault, like one that does not parse: it is
/// quarantined, where before the seek it was lost and with the seek alone it
/// would stop its partition.
#[tokio::test]
async fn a_record_postgres_can_never_hold_is_quarantined_not_retried() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    harness.received_table::<OrderCreated>().await?;
    publish_raw_record(
        &producer(&brokers)?,
        OrderCreated::TOPIC,
        "one-partition",
        br#"{"order_id":"a\u0000b"}"#,
        with_idempotency_header(
            OwnedHeaders::new().insert(Header {
                key: "note",
                value: Some("a\0b"),
            }),
            "nul",
        ),
    )
    .await?;
    publish_orders(&brokers, &["behind"]).await?;

    let consumer = subscribed(&brokers, &format!("kafkaman-nul-{}", Uuid::new_v4()))?;
    let (pool, cfg) = (harness.pool(), harness.config());
    let turn = || tokio::time::timeout(TURN, consumer.ingest_once::<OrderCreated>(pool, &cfg));
    let skipped = turn().await??;
    assert_eq!((skipped.skipped, skipped.committed), (1, 1));
    let failure = received_ingest_failure_by_source(
        pool,
        &cfg,
        OrderCreated::TOPIC,
        skipped.partition,
        skipped.offset,
    )
    .await?
    .expect("the record is kept for whoever looks into it");
    assert_eq!(failure.kind, ReceivedIngestFailureKind::InvalidPayload);
    assert_eq!(
        failure.payload.as_deref(),
        Some(br#"{"order_id":"a\u0000b"}"#.as_slice())
    );
    assert_eq!(turn().await??.inserted, 1);
    assert_eq!(stored(&harness).await?, ["behind"]);
    Ok(())
}

/// On one thread, so that the thread's subscriber hears the loop.
#[tokio::test]
async fn the_ingester_says_once_that_it_fails_and_once_that_it_goes_on() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    let table = harness
        .received_table::<OrderCreated>()
        .await?
        .qualified_name();
    publish_orders(&brokers, &["refused", "behind"]).await?;
    sqlx::query(&format!(
        "ALTER TABLE {table} ADD CONSTRAINT refused CHECK (payload->>'order_id' <> 'refused')"
    ))
    .execute(harness.pool())
    .await?;

    let (said, _listening) = Said::listen();
    let shutdown = CancellationToken::new();
    let consumer = subscribed(&brokers, &format!("kafkaman-said-{}", Uuid::new_v4()))?;
    let looping = tokio::spawn({
        let (pool, cfg, shutdown) = (harness.pool().clone(), harness.config(), shutdown.clone());
        async move {
            let delay = Duration::from_millis(100);
            let run = consumer.run_ingester::<OrderCreated>(&pool, &cfg, delay, shutdown);
            run.await
        }
    });
    let begun = tokio::time::Instant::now();
    while said.errors("Kafka ingest failed again").len() < 4 {
        assert!(begun.elapsed() < TURN, "the loop should have failed often");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    sqlx::query(&format!("ALTER TABLE {table} DROP CONSTRAINT refused"))
        .execute(harness.pool())
        .await?;
    while stored(&harness).await?.len() < 2 {
        assert!(begun.elapsed() < 2 * TURN, "both should be stored");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    shutdown.cancel();
    let stats = looping.await??;

    let failed = said.errors("Kafka ingest failed; retrying until it goes on");
    assert_eq!(failed.len(), 1, "{failed:?}");
    let exceptions = said.errors("");
    assert_eq!(exceptions.len(), 1, "{exceptions:?}");
    assert_eq!(said.errors("Kafka ingest goes on again").len(), 1);
    assert!(stats.transient_errors >= 5, "every try is counted");
    assert_eq!(stored(&harness).await?, ["refused", "behind"]);
    Ok(())
}

/// Behind the last record of a partition nothing comes that could remind the
/// consumer of it: it has to go back before it waits for a record.
#[tokio::test]
async fn a_record_with_none_behind_it_is_taken_again_when_going_back_failed_first() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    let table = harness
        .received_table::<OrderCreated>()
        .await?
        .qualified_name();
    publish_orders(&brokers, &["last"]).await?;
    let (pool, cfg) = (harness.pool(), harness.config());
    refuse(pool, &table, "last").await?;

    let refusals = std::sync::atomic::AtomicUsize::new(3);
    let consumer = subscribed(&brokers, &format!("kafkaman-last-{}", Uuid::new_v4()))?
        .with_seek_hook(move |_, _| {
            use std::sync::atomic::Ordering::Relaxed;
            refusals
                .fetch_update(Relaxed, Relaxed, |left| left.checked_sub(1))
                .is_err()
        });
    let turn = || tokio::time::timeout(TURN, consumer.ingest_once::<OrderCreated>(pool, &cfg));
    turn().await?.expect_err("the database refuses the row");
    refuse_no_more(pool, &table).await?;
    for _ in 0..3 {
        let err = turn().await?.expect_err("the client cannot go back");
        assert!(err.to_string().contains("could not go back"), "{err}");
    }
    assert_eq!(turn().await??.inserted, 1);
    assert_eq!(stored(&harness).await?, ["last"]);
    Ok(())
}

/// On one thread, which everything else of the process would share: a client
/// that answers after three seconds must not stop its timers, neither when a
/// turn is dropped nor when the next one goes back.
#[tokio::test]
async fn a_client_that_answers_late_does_not_hold_up_the_executor() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    let table = harness
        .received_table::<OrderCreated>()
        .await?
        .qualified_name();
    publish_orders(&brokers, &["stopped", "behind"]).await?;
    let late = Duration::from_secs(3);
    let soon = Duration::from_secs(1);
    let consumer = subscribed(&brokers, &format!("kafkaman-late-{}", Uuid::new_v4()))?
        .with_seek_hook(move |_, _| {
            std::thread::sleep(late);
            true
        });
    let (pool, cfg) = (harness.pool(), harness.config());

    let mut held = pool.begin().await?;
    sqlx::query(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *held)
        .await?;
    let mut turn = Box::pin(consumer.ingest_once::<OrderCreated>(pool, &cfg));
    until_its_insert_waits(pool, &table, turn.as_mut()).await?;
    let begun = tokio::time::Instant::now();
    drop(turn);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(begun.elapsed() < soon, "dropping: {:?}", begun.elapsed());
    held.rollback().await?;

    // Going back can be given up as well, which is what a shutdown does.
    let begun = tokio::time::Instant::now();
    let given_up = Duration::from_millis(200);
    tokio::time::timeout(given_up, consumer.ingest_once::<OrderCreated>(pool, &cfg))
        .await
        .expect_err("the client has not answered yet");
    assert!(begun.elapsed() < soon, "giving up: {:?}", begun.elapsed());

    for _ in 0..2 {
        tokio::time::timeout(TURN, consumer.ingest_once::<OrderCreated>(pool, &cfg)).await??;
    }
    assert_eq!(stored(&harness).await?, ["stopped", "behind"]);
    Ok(())
}

/// A SQLSTATE that a record can cause is no proof that it did: `54000` is also a
/// database short of MultiXacts, and `22P05` one whose encoding lacks a
/// character. An operator mends both, and the record must still be there.
#[tokio::test]
async fn a_refusal_that_may_pass_never_costs_the_record() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    let table = harness
        .received_table::<OrderCreated>()
        .await?
        .qualified_name();
    publish_orders(&brokers, &["good"]).await?;
    let (pool, cfg) = (harness.pool(), harness.config());
    let consumer = subscribed(&brokers, &format!("kafkaman-passes-{}", Uuid::new_v4()))?;
    let turn = || tokio::time::timeout(TURN, consumer.ingest_once::<OrderCreated>(pool, &cfg));

    for code in ["54000", "22P05", "22021"] {
        sqlx::raw_sql(&format!(
            "CREATE OR REPLACE FUNCTION in_trouble() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'in trouble' USING ERRCODE = '{code}'; END $$;
             CREATE OR REPLACE TRIGGER in_trouble BEFORE INSERT ON {table}
             FOR EACH ROW EXECUTE FUNCTION in_trouble();"
        ))
        .execute(pool)
        .await?;
        turn().await?.expect_err(code);
    }
    sqlx::raw_sql(&format!("DROP TRIGGER in_trouble ON {table}"))
        .execute(pool)
        .await?;
    assert_eq!(turn().await??.inserted, 1);
    assert_eq!(stored(&harness).await?, ["good"]);
    Ok(())
}

/// A member that neither stores its record nor can go back to it is put out of
/// its group in the end. It must notice, let go of what it owed, and take the
/// partition up again where the group by then is.
#[tokio::test]
async fn a_partition_lost_and_given_back_is_taken_up_where_the_group_is() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    let table = harness
        .received_table::<OrderCreated>()
        .await?
        .qualified_name();
    publish_orders(&brokers, &["first", "second"]).await?;
    let (pool, cfg) = (harness.pool(), harness.config());
    refuse(pool, &table, "first").await?;

    let group_id = format!("kafkaman-lost-{}", Uuid::new_v4());
    let silent = Duration::from_secs(6);
    let client: rdkafka::consumer::StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", &group_id)
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .set("session.timeout.ms", silent.as_millis().to_string())
        .set("max.poll.interval.ms", silent.as_millis().to_string())
        .create()?;
    let consumer = RdkafkaConsumer::new(client).with_seek_hook(|_, _| false);
    consumer.subscribe(&[OrderCreated::TOPIC])?;
    let turn = || tokio::time::timeout(TURN, consumer.ingest_once::<OrderCreated>(pool, &cfg));
    turn().await?.expect_err("the database refuses the row");
    turn().await?.expect_err("the client cannot go back");

    tokio::time::sleep(silent + Duration::from_secs(2)).await;
    refuse_no_more(pool, &table).await?;
    {
        let other = subscribed(&brokers, &group_id)?;
        for _ in 0..2 {
            let taken =
                tokio::time::timeout(TURN, other.ingest_once::<OrderCreated>(pool, &cfg)).await??;
            assert_eq!(taken.inserted, 1);
        }
    }
    publish_orders(&brokers, &["third"]).await?;

    let begun = tokio::time::Instant::now();
    let taken = loop {
        // The client says first that it was put out.
        if let Ok(stats) = turn().await? {
            break stats;
        }
        assert!(begun.elapsed() < TURN, "the member never came back");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!((taken.inserted, taken.offset), (1, 2), "{taken:?}");
    assert_eq!(stored(&harness).await?, ["first", "second", "third"]);
    Ok(())
}

/// A transaction takes offsets for itself, so the record behind one is not at
/// the next offset.
#[tokio::test]
async fn a_gap_in_the_offsets_changes_nothing() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (_postgres, _redpanda, brokers, harness) = start_redpanda_harness().await?;
    let table = harness
        .received_table::<OrderCreated>()
        .await?
        .qualified_name();
    let transactional: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("transactional.id", format!("gaps-{}", Uuid::new_v4()))
        .create()?;
    let within = Timeout::After(TURN);
    transactional.init_transactions(within)?;
    let names = ["first", "refused", "third"];
    for name in names {
        transactional.begin_transaction()?;
        publish_order_record(
            &transactional,
            OrderCreated::TOPIC,
            "one-partition",
            name,
            idempotency_headers(name),
        )
        .await?;
        transactional.commit_transaction(within)?;
    }
    let (pool, cfg) = (harness.pool(), harness.config());
    refuse(pool, &table, "refused").await?;

    let consumer = subscribed(&brokers, &format!("kafkaman-gaps-{}", Uuid::new_v4()))?;
    let turn = || tokio::time::timeout(TURN, consumer.ingest_once::<OrderCreated>(pool, &cfg));
    let mut before = turn().await??.offset;
    for _ in 0..3 {
        turn().await?.expect_err("the database refuses the row");
    }
    refuse_no_more(pool, &table).await?;
    for _ in 0..2 {
        let offset = turn().await??.offset;
        assert!(offset > before + 1, "no gap: {before}, {offset}");
        before = offset;
    }
    assert_eq!(stored(&harness).await?, names);
    Ok(())
}

const NUMBERED: i64 = 200;

async fn ingester(
    brokers: String,
    group_id: String,
    pool: PgPool,
    cfg: ResolvedConfig,
    shutdown: CancellationToken,
) -> TestResult {
    subscribed(&brokers, &group_id)?
        .run_ingester::<OrderCreated>(&pool, &cfg, Duration::from_millis(100), shutdown)
        .await?;
    Ok(())
}

/// Two hundred numbered records on three partitions, published throughout, while
/// the database is stopped and started four times and a second member of the
/// group joins and leaves: none is missing, none is applied twice, and each
/// partition is stored in its order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_record_is_lost_while_the_database_goes_and_comes_back() -> TestResult {
    let _test_guard = redpanda_test_lock().lock().await;
    let (postgres, url) = restartable_postgres().await?;
    let (_redpanda, brokers) = redpanda().await?;
    let harness = Harness::connect_redpanda(&url, &brokers).await?;
    let received = harness.received_table::<OrderCreated>().await?;
    recreate_effect_table(
        harness.pool(),
        "applied_orders",
        "turn BIGSERIAL PRIMARY KEY, order_id TEXT NOT NULL",
    )
    .await?;
    let admin: rdkafka::admin::AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()?;
    let topic = rdkafka::admin::NewTopic::new(
        OrderCreated::TOPIC,
        3,
        rdkafka::admin::TopicReplication::Fixed(1),
    );
    for created in admin.create_topics(&[topic], &Default::default()).await? {
        created.map_err(|(topic, code)| format!("create `{topic}`: {code}"))?;
    }

    // A pool that gives up soon, so that an outage is many failed turns rather
    // than one that waits it out.
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(500))
        .connect(&url)
        .await?;
    let cfg = harness.config();
    let group_id = format!("kafkaman-outage-{}", Uuid::new_v4());
    let shutdown = CancellationToken::new();
    let member = |shutdown: &CancellationToken| {
        tokio::spawn(ingester(
            brokers.clone(),
            group_id.clone(),
            pool.clone(),
            cfg.clone(),
            shutdown.clone(),
        ))
    };
    let first = member(&shutdown);
    let router = MessageRouter::new().handler::<OrderCreated>(|conn, _meta, order| {
        Box::pin(async move {
            sqlx::query("INSERT INTO applied_orders (order_id) VALUES ($1)")
                .bind(order.order_id)
                .execute(conn)
                .await?;
            Ok(())
        })
    });
    let dispatcher = tokio::spawn(run_dispatcher(
        pool.clone(),
        received.clone(),
        router,
        DispatcherConfig {
            poll_interval: Duration::from_millis(50),
            ..DispatcherConfig::default()
        },
        shutdown.clone(),
    ));

    let publishing = tokio::spawn({
        let producer = producer(&brokers)?;
        async move {
            for number in 0..NUMBERED {
                let name = format!("order-{number}");
                let payload = serde_json::to_vec(&OrderCreated {
                    order_id: name.clone(),
                })?;
                let record = FutureRecord::to(OrderCreated::TOPIC)
                    .partition(i32::try_from(number % 3)?)
                    .key(&name)
                    .payload(&payload)
                    .headers(idempotency_headers(&name));
                let sent = producer.send(record, Timeout::Never).await;
                sent.map_err(|(error, _)| error)?;
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            TestResult::Ok(())
        }
    });

    let second_shutdown = CancellationToken::new();
    let mut second = None;
    for (outage, seconds) in [1, 4, 2, 3].into_iter().enumerate() {
        tokio::time::sleep(Duration::from_secs(3)).await;
        postgres.stop().await?;
        if outage == 1 {
            second = Some(member(&second_shutdown));
        }
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        if outage == 3 {
            second_shutdown.cancel();
        }
        postgres.start().await?;
    }
    publishing.await??;
    if let Some(second) = second {
        second.await??;
    }

    let mut applied: Vec<String> = Vec::new();
    let settled = tokio::time::timeout(Duration::from_secs(40), async {
        let mut before = usize::MAX;
        loop {
            applied = sqlx::query_scalar("SELECT order_id FROM applied_orders ORDER BY turn")
                .fetch_all(&pool)
                .await
                .unwrap_or_default();
            // Complete, or nothing more came for a while: the count says which.
            if applied.len() >= NUMBERED as usize {
                break;
            }
            if applied.len() == before && before > 0 {
                break;
            }
            before = applied.len();
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    });
    settled.await?;
    shutdown.cancel();
    first.await??;
    dispatcher.await??;

    let missing: Vec<i64> = (0..NUMBERED)
        .filter(|number| !applied.contains(&format!("order-{number}")))
        .collect();
    assert!(
        missing.is_empty(),
        "{} of {NUMBERED} records were never stored: {missing:?}",
        missing.len()
    );
    assert_eq!(applied.len(), NUMBERED as usize, "one was applied twice");
    let disordered: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM (
             SELECT created_at, lag(created_at) OVER (
                 PARTITION BY source_partition ORDER BY source_offset) AS before
             FROM {}) stored
         WHERE created_at < before",
        received.qualified_name()
    ))
    .fetch_one(&pool)
    .await?;
    assert_eq!(disordered, 0, "a partition was stored out of its order");
    Ok(())
}
