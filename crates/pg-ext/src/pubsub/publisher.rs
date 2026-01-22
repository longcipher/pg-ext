//! Publisher implementation with overflow support.

use serde::Serialize;
use sqlx::PgPool;

use crate::{config::PgExtConfig, error::Result};

/// Maximum payload size for PostgreSQL NOTIFY (8KB).
const MAX_NOTIFY_PAYLOAD: usize = 8000;

/// Marker prefix for overflow payloads.
const OVERFLOW_PREFIX: &str = "__overflow__:";

/// Row for returning the UUID.
#[derive(sqlx::FromRow)]
struct IdRow {
    id: sqlx::types::Uuid,
}

/// Row for returning payload.
#[derive(sqlx::FromRow)]
struct PayloadRow {
    payload: serde_json::Value,
}

/// Internal publisher implementation.
pub(crate) struct Publisher<'a> {
    pool: &'a PgPool,
    config: &'a PgExtConfig,
}

impl<'a> Publisher<'a> {
    pub fn new(pool: &'a PgPool, config: &'a PgExtConfig) -> Self {
        Self { pool, config }
    }

    /// Publish a message to a channel.
    ///
    /// If the serialized payload exceeds 8KB, it will be stored in an overflow
    /// table and a reference will be sent via NOTIFY.
    #[tracing::instrument(skip(self, value), fields(channel = %channel))]
    pub async fn publish<V: Serialize>(&self, channel: &str, value: V) -> Result<()> {
        let payload = serde_json::to_string(&value)?;

        if payload.len() > MAX_NOTIFY_PAYLOAD {
            // Store in overflow table and send reference
            self.publish_with_overflow(channel, &payload).await
        } else {
            // Direct NOTIFY
            self.publish_direct(channel, &payload).await
        }
    }

    /// Publish directly via NOTIFY (for small payloads).
    async fn publish_direct(&self, channel: &str, payload: &str) -> Result<()> {
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(channel)
            .bind(payload)
            .execute(self.pool)
            .await?;

        tracing::trace!(channel = %channel, payload_size = payload.len(), "Published direct message");
        Ok(())
    }

    /// Publish with overflow table (for large payloads).
    async fn publish_with_overflow(&self, channel: &str, payload: &str) -> Result<()> {
        let table = self.config.pubsub_overflow_table();

        // Insert into overflow table and get UUID
        let row: IdRow = sqlx::query_as(&format!(
            r#"
            INSERT INTO {table} (channel, payload)
            VALUES ($1, $2::jsonb)
            RETURNING id
            "#
        ))
        .bind(channel)
        .bind(payload)
        .fetch_one(self.pool)
        .await?;

        // Send reference via NOTIFY
        let reference = format!("{OVERFLOW_PREFIX}{}", row.id);
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(channel)
            .bind(&reference)
            .execute(self.pool)
            .await?;

        tracing::trace!(
            channel = %channel,
            payload_size = payload.len(),
            overflow_id = %row.id,
            "Published overflow message"
        );
        Ok(())
    }

    /// Retrieve an overflow payload by ID.
    ///
    /// Called by the subscriber when it receives an overflow reference.
    pub async fn get_overflow(&self, id: &str) -> Result<Option<String>> {
        let table = self.config.pubsub_overflow_table();

        let row: Option<PayloadRow> = sqlx::query_as(&format!(
            r#"
            SELECT payload
            FROM {table}
            WHERE id = $1::uuid
            "#
        ))
        .bind(id)
        .fetch_optional(self.pool)
        .await?;

        match row {
            Some(r) => Ok(Some(r.payload.to_string())),
            None => Ok(None),
        }
    }
}

/// Check if a payload is an overflow reference.
pub(crate) fn is_overflow_reference(payload: &str) -> bool {
    payload.starts_with(OVERFLOW_PREFIX)
}

/// Extract the ID from an overflow reference.
pub(crate) fn extract_overflow_id(payload: &str) -> Option<&str> {
    payload.strip_prefix(OVERFLOW_PREFIX)
}
