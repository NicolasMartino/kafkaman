use kafkaman_core::{FailurePacing, PurgeConfig};
use kafkaman_sqlx::{purge_outbox_once, OutboxTable};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

use crate::metrics::SchedulerMetrics;
use crate::run_loop::{sleep_or_shutdown, Trouble};
use crate::Result;

/// Reclaim terminal outbox rows until `shutdown` is cancelled.
///
/// Nothing purges any kafkaman table by default, so an outbox grows for the life of
/// the application unless something like this runs. Scope is the outbox alone —
/// received tables are the only durable record of what was done and their dedupe
/// window is their retention window; cache tables are the state.
///
/// Sweeps continuously while batches come back non-empty, then sleeps. That is the
/// same shape as [`run_dispatcher`](crate::run_dispatcher), and for the same reason:
/// a backlog should drain at full speed rather than one batch per poll interval.
///
/// Returns `Err` only for a configuration that can never succeed. A failed sweep is
/// logged and retried, because reclaiming disk must never be the thing that takes a
/// relay host down. Failures are paced by [`FailurePacing::default`];
/// [`run_purger_paced`] takes another.
pub async fn run_purger(
    pool: PgPool,
    table: OutboxTable,
    cfg: PurgeConfig,
    shutdown: CancellationToken,
) -> Result<()> {
    run_purger_paced(pool, table, cfg, FailurePacing::default(), shutdown).await
}

/// [`run_purger`], with its waits between failed sweeps set by `pacing`.
pub async fn run_purger_paced(
    pool: PgPool,
    table: OutboxTable,
    cfg: PurgeConfig,
    pacing: FailurePacing,
    shutdown: CancellationToken,
) -> Result<()> {
    cfg.validate()?;

    let message_type = table.descriptor.message_type.as_str();
    let metrics = SchedulerMetrics::new("purger", message_type);
    let mut trouble = Trouble::new(
        "outbox retention sweep",
        message_type,
        pacing,
        cfg.poll_interval,
    );

    loop {
        if shutdown.is_cancelled() {
            break;
        }

        let wait = match purge_outbox_once(&pool, &table, &cfg).await {
            Ok(stats) => {
                metrics.cycle();
                trouble.succeeded();
                metrics.rows(
                    "deleted",
                    usize::try_from(stats.deleted).unwrap_or(usize::MAX),
                );
                if stats.deleted > 0 {
                    tracing::debug!(deleted = stats.deleted, "outbox retention batch reclaimed");
                    continue;
                }
                cfg.poll_interval
            }
            Err(err) => {
                metrics.error();
                trouble.failed(&err)
            }
        };

        if !sleep_or_shutdown(wait, &shutdown).await {
            break;
        }
    }

    Ok(())
}
