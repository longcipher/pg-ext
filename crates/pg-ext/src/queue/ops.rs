//! Queue operations implementation.

use std::time::Duration;

use serde::{Serialize, de::DeserializeOwned};
use sqlx::PgPool;

use crate::{config::PgExtConfig, error::Result};

/// Row type for queue payload queries.
#[derive(Debug, sqlx::FromRow)]
struct PayloadRow {
    payload: serde_json::Value,
}

/// Row type for queue ID queries.
#[derive(Debug, sqlx::FromRow)]
struct IdRow {
    id: i64,
}

/// Row type for queue count queries.
#[derive(Debug, sqlx::FromRow)]
struct CountRow {
    count: i64,
}

/// Internal implementation of queue operations.
pub(crate) struct QueueStore<'a> {
    pool: &'a PgPool,
    config: &'a PgExtConfig,
}

impl<'a> QueueStore<'a> {
    pub fn new(pool: &'a PgPool, config: &'a PgExtConfig) -> Self {
        Self { pool, config }
    }

    fn table(&self) -> String {
        self.config.queue_table()
    }

    #[tracing::instrument(skip(self, value), fields(queue = %queue))]
    pub async fn rpush<V: Serialize>(&self, queue: &str, value: V) -> Result<i64> {
        self.push_internal(queue, value, 0, Duration::ZERO).await
    }

    #[tracing::instrument(skip(self, value), fields(queue = %queue))]
    pub async fn lpush<V: Serialize>(&self, queue: &str, value: V) -> Result<i64> {
        // For LPUSH, we use highest priority to simulate prepending
        self.push_internal(queue, value, i32::MAX, Duration::ZERO)
            .await
    }

    #[tracing::instrument(skip(self, value), fields(queue = %queue, delay_secs = delay.as_secs()))]
    pub async fn rpush_delayed<V: Serialize>(
        &self,
        queue: &str,
        value: V,
        delay: Duration,
    ) -> Result<i64> {
        self.push_internal(queue, value, 0, delay).await
    }

    #[tracing::instrument(skip(self, value), fields(queue = %queue, priority = priority))]
    pub async fn rpush_priority<V: Serialize>(
        &self,
        queue: &str,
        value: V,
        priority: i32,
    ) -> Result<i64> {
        self.push_internal(queue, value, priority, Duration::ZERO)
            .await
    }

    async fn push_internal<V: Serialize>(
        &self,
        queue: &str,
        value: V,
        priority: i32,
        delay: Duration,
    ) -> Result<i64> {
        let json_value = serde_json::to_value(value)?;
        let table = self.table();
        let delay_secs = delay.as_secs() as i64;

        let row: IdRow = sqlx::query_as(&format!(
            r#"
            INSERT INTO {table} (queue_name, payload, priority, visible_after)
            VALUES ($1, $2, $3, NOW() + INTERVAL '{delay_secs} seconds')
            RETURNING id
            "#
        ))
        .bind(queue)
        .bind(&json_value)
        .bind(priority)
        .fetch_one(self.pool)
        .await?;

        Ok(row.id)
    }

    #[tracing::instrument(skip(self), fields(queue = %queue))]
    pub async fn lpop<V: DeserializeOwned>(&self, queue: &str) -> Result<Option<V>> {
        self.pop_internal(queue, true).await
    }

    #[tracing::instrument(skip(self), fields(queue = %queue))]
    pub async fn rpop<V: DeserializeOwned>(&self, queue: &str) -> Result<Option<V>> {
        self.pop_internal(queue, false).await
    }

    async fn pop_internal<V: DeserializeOwned>(
        &self,
        queue: &str,
        from_left: bool,
    ) -> Result<Option<V>> {
        let table = self.table();
        let order = if from_left { "ASC" } else { "DESC" };

        // Use FOR UPDATE SKIP LOCKED for concurrent-safe dequeue
        let row: Option<PayloadRow> = sqlx::query_as(&format!(
            r#"
            DELETE FROM {table}
            WHERE id = (
                SELECT id FROM {table}
                WHERE queue_name = $1
                  AND visible_after <= NOW()
                  AND attempts < max_attempts
                ORDER BY priority DESC, id {order}
                FOR UPDATE SKIP LOCKED
                LIMIT 1
            )
            RETURNING payload
            "#
        ))
        .bind(queue)
        .fetch_optional(self.pool)
        .await?;

        match row {
            Some(r) => {
                let value = serde_json::from_value(r.payload)?;
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }

    #[tracing::instrument(skip(self), fields(queue = %queue))]
    pub async fn llen(&self, queue: &str) -> Result<i64> {
        let table = self.table();

        let row: CountRow = sqlx::query_as(&format!(
            r#"
            SELECT COUNT(*) as count
            FROM {table}
            WHERE queue_name = $1
              AND visible_after <= NOW()
              AND attempts < max_attempts
            "#
        ))
        .bind(queue)
        .fetch_one(self.pool)
        .await?;

        Ok(row.count)
    }

    #[tracing::instrument(skip(self), fields(queue = %queue, start = start, stop = stop))]
    pub async fn lrange<V: DeserializeOwned>(
        &self,
        queue: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<V>> {
        let table = self.table();

        // Convert Redis-style indices to SQL OFFSET/LIMIT
        let offset = start.max(0);
        let limit = if stop < 0 {
            // -1 means to the end
            i64::MAX
        } else {
            (stop - start + 1).max(0)
        };

        let rows: Vec<PayloadRow> = sqlx::query_as(&format!(
            r#"
            SELECT payload
            FROM {table}
            WHERE queue_name = $1
              AND visible_after <= NOW()
              AND attempts < max_attempts
            ORDER BY priority DESC, id ASC
            OFFSET $2
            LIMIT $3
            "#
        ))
        .bind(queue)
        .bind(offset)
        .bind(limit)
        .fetch_all(self.pool)
        .await?;

        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            let value = serde_json::from_value(row.payload)?;
            results.push(value);
        }

        Ok(results)
    }
}
