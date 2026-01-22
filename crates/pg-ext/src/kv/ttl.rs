//! TTL (Time-To-Live) background worker for expired key cleanup.

use std::time::Duration;

use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

use crate::config::PgExtConfig;

/// Background worker that periodically cleans up expired keys.
pub struct TtlWorker {
    pool: PgPool,
    config: PgExtConfig,
    shutdown: CancellationToken,
}

impl TtlWorker {
    /// Create a new TTL worker.
    pub fn new(pool: PgPool, config: PgExtConfig, shutdown: CancellationToken) -> Self {
        Self {
            pool,
            config,
            shutdown,
        }
    }

    /// Start the TTL cleanup worker.
    ///
    /// This spawns a background task that runs until the shutdown token is cancelled.
    pub fn start(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            self.run().await;
        })
    }

    /// Run the cleanup loop.
    async fn run(self) {
        let interval = self.config.ttl_cleanup_interval;
        let batch_size = self.config.ttl_cleanup_batch_size;
        let table = self.config.kv_table();

        tracing::info!(
            interval_ms = interval.as_millis(),
            batch_size = batch_size,
            table = %table,
            "Starting TTL cleanup worker"
        );

        loop {
            tokio::select! {
                _ = self.shutdown.cancelled() => {
                    tracing::info!("TTL cleanup worker shutting down");
                    break;
                }
                _ = tokio::time::sleep(interval) => {
                    if let Err(e) = self.cleanup_batch(&table, batch_size).await {
                        tracing::warn!(error = %e, "TTL cleanup error");
                    }
                }
            }
        }
    }

    /// Delete a batch of expired keys.
    async fn cleanup_batch(&self, table: &str, batch_size: i64) -> Result<u64, sqlx::Error> {
        let result = sqlx::query(&format!(
            r#"
            DELETE FROM {table}
            WHERE key IN (
                SELECT key FROM {table}
                WHERE expires_at < NOW()
                LIMIT $1
            )
            "#
        ))
        .bind(batch_size)
        .execute(&self.pool)
        .await?;

        let deleted = result.rows_affected();
        if deleted > 0 {
            tracing::debug!(deleted = deleted, "Cleaned up expired keys");
        }

        Ok(deleted)
    }
}

/// Background worker that periodically cleans up old pubsub overflow entries.
pub struct PubsubOverflowWorker {
    pool: PgPool,
    config: PgExtConfig,
    shutdown: CancellationToken,
}

impl PubsubOverflowWorker {
    /// Create a new pubsub overflow cleanup worker.
    pub fn new(pool: PgPool, config: PgExtConfig, shutdown: CancellationToken) -> Self {
        Self {
            pool,
            config,
            shutdown,
        }
    }

    /// Start the cleanup worker.
    pub fn start(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            self.run().await;
        })
    }

    /// Run the cleanup loop.
    async fn run(self) {
        // Run less frequently than TTL cleanup (every minute)
        let interval = Duration::from_secs(60);
        let retention = self.config.pubsub_overflow_retention;
        let table = self.config.pubsub_overflow_table();

        tracing::info!(
            retention_secs = retention.as_secs(),
            table = %table,
            "Starting pubsub overflow cleanup worker"
        );

        loop {
            tokio::select! {
                _ = self.shutdown.cancelled() => {
                    tracing::info!("Pubsub overflow cleanup worker shutting down");
                    break;
                }
                _ = tokio::time::sleep(interval) => {
                    if let Err(e) = self.cleanup_old_entries(&table, retention).await {
                        tracing::warn!(error = %e, "Pubsub overflow cleanup error");
                    }
                }
            }
        }
    }

    /// Delete old overflow entries.
    async fn cleanup_old_entries(
        &self,
        table: &str,
        retention: Duration,
    ) -> Result<u64, sqlx::Error> {
        let retention_secs = retention.as_secs() as i64;

        let result = sqlx::query(&format!(
            r#"
            DELETE FROM {table}
            WHERE created_at < NOW() - INTERVAL '{retention_secs} seconds'
            "#
        ))
        .execute(&self.pool)
        .await?;

        let deleted = result.rows_affected();
        if deleted > 0 {
            tracing::debug!(deleted = deleted, "Cleaned up old pubsub overflow entries");
        }

        Ok(deleted)
    }
}
