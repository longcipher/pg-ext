//! Key-Value store operations.

use std::time::Duration;

use serde::{Serialize, de::DeserializeOwned};
use sqlx::PgPool;

use crate::{
    config::PgExtConfig,
    error::{PgExtError, Result},
};

/// Row returned from KV queries.
#[derive(Debug, sqlx::FromRow)]
#[allow(dead_code)]
pub(crate) struct KvRow {
    pub key: String,
    pub value: serde_json::Value,
    pub expires_at: Option<time::OffsetDateTime>,
}

/// Row for TTL queries.
#[derive(Debug, sqlx::FromRow)]
struct TtlRow {
    expires_at: Option<time::OffsetDateTime>,
}

/// Row for increment result.
#[derive(Debug, sqlx::FromRow)]
struct IncrRow {
    value: serde_json::Value,
}

/// Row for key-only queries.
#[derive(Debug, sqlx::FromRow)]
struct KeyRow {
    key: String,
}

/// Key-Value store implementation.
pub(crate) struct KvStore<'a> {
    pool: &'a PgPool,
    config: &'a PgExtConfig,
}

impl<'a> KvStore<'a> {
    /// Create a new KV store instance.
    pub fn new(pool: &'a PgPool, config: &'a PgExtConfig) -> Self {
        Self { pool, config }
    }

    /// Get the table name for KV operations.
    fn table(&self) -> String {
        self.config.kv_table()
    }

    /// Set a key-value pair without TTL.
    #[tracing::instrument(skip(self, value), fields(key = %key))]
    pub async fn set<V: Serialize>(&self, key: &str, value: V) -> Result<()> {
        let json_value = serde_json::to_value(value)?;
        let table = self.table();

        sqlx::query(&format!(
            r#"
            INSERT INTO {table} (key, value, updated_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT (key) DO UPDATE
            SET value = EXCLUDED.value,
                expires_at = NULL,
                updated_at = NOW()
            "#
        ))
        .bind(key)
        .bind(&json_value)
        .execute(self.pool)
        .await?;

        Ok(())
    }

    /// Set a key-value pair with TTL.
    #[tracing::instrument(skip(self, value), fields(key = %key, ttl_secs = ttl.as_secs()))]
    pub async fn set_ex<V: Serialize>(&self, key: &str, value: V, ttl: Duration) -> Result<()> {
        let json_value = serde_json::to_value(value)?;
        let table = self.table();
        let ttl_secs = ttl.as_secs() as i64;

        sqlx::query(&format!(
            r#"
            INSERT INTO {table} (key, value, expires_at, updated_at)
            VALUES ($1, $2, NOW() + INTERVAL '{ttl_secs} seconds', NOW())
            ON CONFLICT (key) DO UPDATE
            SET value = EXCLUDED.value,
                expires_at = EXCLUDED.expires_at,
                updated_at = NOW()
            "#
        ))
        .bind(key)
        .bind(&json_value)
        .execute(self.pool)
        .await?;

        Ok(())
    }

    /// Set a key only if it doesn't exist.
    #[tracing::instrument(skip(self, value), fields(key = %key))]
    pub async fn set_nx<V: Serialize>(&self, key: &str, value: V) -> Result<bool> {
        let json_value = serde_json::to_value(value)?;
        let table = self.table();

        let result = sqlx::query(&format!(
            r#"
            INSERT INTO {table} (key, value, updated_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT (key) DO NOTHING
            "#
        ))
        .bind(key)
        .bind(&json_value)
        .execute(self.pool)
        .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Get a value by key.
    #[tracing::instrument(skip(self), fields(key = %key))]
    pub async fn get<V: DeserializeOwned>(&self, key: &str) -> Result<Option<V>> {
        let table = self.table();

        let row: Option<KvRow> = sqlx::query_as(&format!(
            r#"
            SELECT key, value, expires_at
            FROM {table}
            WHERE key = $1
              AND (expires_at IS NULL OR expires_at > NOW())
            "#
        ))
        .bind(key)
        .fetch_optional(self.pool)
        .await?;

        match row {
            Some(r) => {
                let value = serde_json::from_value(r.value)?;
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }

    /// Delete a key.
    #[tracing::instrument(skip(self), fields(key = %key))]
    pub async fn del(&self, key: &str) -> Result<bool> {
        let table = self.table();

        let result = sqlx::query(&format!(
            r#"
            DELETE FROM {table}
            WHERE key = $1
            "#
        ))
        .bind(key)
        .execute(self.pool)
        .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Check if a key exists.
    #[tracing::instrument(skip(self), fields(key = %key))]
    pub async fn exists(&self, key: &str) -> Result<bool> {
        let table = self.table();

        let row: Option<(i32,)> = sqlx::query_as(&format!(
            r#"
            SELECT 1
            FROM {table}
            WHERE key = $1
              AND (expires_at IS NULL OR expires_at > NOW())
            LIMIT 1
            "#
        ))
        .bind(key)
        .fetch_optional(self.pool)
        .await?;

        Ok(row.is_some())
    }

    /// Set TTL on an existing key.
    #[tracing::instrument(skip(self), fields(key = %key, ttl_secs = ttl.as_secs()))]
    pub async fn expire(&self, key: &str, ttl: Duration) -> Result<bool> {
        let table = self.table();
        let ttl_secs = ttl.as_secs() as i64;

        let result = sqlx::query(&format!(
            r#"
            UPDATE {table}
            SET expires_at = NOW() + INTERVAL '{ttl_secs} seconds',
                updated_at = NOW()
            WHERE key = $1
            "#
        ))
        .bind(key)
        .execute(self.pool)
        .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Remove TTL from a key.
    #[tracing::instrument(skip(self), fields(key = %key))]
    pub async fn persist(&self, key: &str) -> Result<bool> {
        let table = self.table();

        let result = sqlx::query(&format!(
            r#"
            UPDATE {table}
            SET expires_at = NULL,
                updated_at = NOW()
            WHERE key = $1
            "#
        ))
        .bind(key)
        .execute(self.pool)
        .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Get TTL of a key in seconds.
    #[tracing::instrument(skip(self), fields(key = %key))]
    pub async fn ttl(&self, key: &str) -> Result<Option<i64>> {
        let table = self.table();

        let row: Option<TtlRow> = sqlx::query_as(&format!(
            r#"
            SELECT expires_at
            FROM {table}
            WHERE key = $1
              AND (expires_at IS NULL OR expires_at > NOW())
            "#
        ))
        .bind(key)
        .fetch_optional(self.pool)
        .await?;

        match row {
            Some(r) => match r.expires_at {
                Some(expires) => {
                    let now = time::OffsetDateTime::now_utc();
                    let remaining = (expires - now).whole_seconds();
                    Ok(Some(remaining.max(0)))
                }
                None => Ok(Some(-1)), // Key exists but has no TTL
            },
            None => Ok(None), // Key doesn't exist
        }
    }

    /// Increment a numeric value by delta.
    #[tracing::instrument(skip(self), fields(key = %key, delta = delta))]
    pub async fn incr_by(&self, key: &str, delta: i64) -> Result<i64> {
        let table = self.table();

        let row: IncrRow = sqlx::query_as(&format!(
            r#"
            WITH upsert AS (
                INSERT INTO {table} (key, value, updated_at)
                VALUES ($1, $2::jsonb, NOW())
                ON CONFLICT (key) DO UPDATE
                SET value = (
                    COALESCE(
                        ({table}.value #>> '{{}}')::numeric,
                        0
                    ) + $3
                )::text::jsonb,
                    updated_at = NOW()
                RETURNING value
            )
            SELECT value FROM upsert
            "#
        ))
        .bind(key)
        .bind(serde_json::json!(delta))
        .bind(delta)
        .fetch_one(self.pool)
        .await?;

        // Extract the numeric value from JSON
        let value = row
            .value
            .as_i64()
            .or_else(|| row.value.as_str().and_then(|s| s.parse().ok()))
            .ok_or_else(|| PgExtError::NotANumber(format!("{:?}", row.value)))?;

        Ok(value)
    }

    /// Increment a numeric value by 1.
    #[tracing::instrument(skip(self), fields(key = %key))]
    pub async fn incr(&self, key: &str) -> Result<i64> {
        self.incr_by(key, 1).await
    }

    /// Decrement a numeric value by 1.
    #[tracing::instrument(skip(self), fields(key = %key))]
    pub async fn decr(&self, key: &str) -> Result<i64> {
        self.incr_by(key, -1).await
    }

    /// Get multiple keys at once.
    #[tracing::instrument(skip(self), fields(keys_count = keys.len()))]
    pub async fn mget<V: DeserializeOwned>(&self, keys: &[&str]) -> Result<Vec<Option<V>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        let table = self.table();

        let rows: Vec<KvRow> = sqlx::query_as(&format!(
            r#"
            SELECT key, value, expires_at
            FROM {table}
            WHERE key = ANY($1)
              AND (expires_at IS NULL OR expires_at > NOW())
            "#
        ))
        .bind(keys)
        .fetch_all(self.pool)
        .await?;

        // Build a map for O(1) lookup
        let map: std::collections::HashMap<_, _> =
            rows.into_iter().map(|r| (r.key, r.value)).collect();

        // Preserve order of input keys
        let mut results = Vec::with_capacity(keys.len());
        for key in keys {
            match map.get(*key) {
                Some(value) => {
                    let v = serde_json::from_value(value.clone())?;
                    results.push(Some(v));
                }
                None => results.push(None),
            }
        }

        Ok(results)
    }

    /// Set multiple key-value pairs at once.
    #[tracing::instrument(skip(self, pairs), fields(pairs_count = pairs.len()))]
    pub async fn mset<V: Serialize>(&self, pairs: &[(&str, V)]) -> Result<()> {
        if pairs.is_empty() {
            return Ok(());
        }

        let table = self.table();

        // Prepare arrays for bulk insert
        let keys: Vec<&str> = pairs.iter().map(|(k, _)| *k).collect();
        let values: Vec<serde_json::Value> = pairs
            .iter()
            .map(|(_, v)| serde_json::to_value(v))
            .collect::<std::result::Result<Vec<_>, _>>()?;

        sqlx::query(&format!(
            r#"
            INSERT INTO {table} (key, value, updated_at)
            SELECT * FROM UNNEST($1::text[], $2::jsonb[]) AS t(key, value),
                    LATERAL (SELECT NOW() as updated_at) AS ts
            ON CONFLICT (key) DO UPDATE
            SET value = EXCLUDED.value,
                updated_at = NOW()
            "#
        ))
        .bind(&keys)
        .bind(&values)
        .execute(self.pool)
        .await?;

        Ok(())
    }

    /// Find keys matching a pattern (using SQL LIKE).
    #[tracing::instrument(skip(self), fields(pattern = %pattern))]
    pub async fn keys(&self, pattern: &str) -> Result<Vec<String>> {
        let table = self.table();

        // Convert Redis-style pattern to SQL LIKE pattern
        let sql_pattern = pattern.replace('*', "%").replace('?', "_");

        let rows: Vec<KeyRow> = sqlx::query_as(&format!(
            r#"
            SELECT key
            FROM {table}
            WHERE key LIKE $1
              AND (expires_at IS NULL OR expires_at > NOW())
            ORDER BY key
            "#
        ))
        .bind(&sql_pattern)
        .fetch_all(self.pool)
        .await?;

        Ok(rows.into_iter().map(|r| r.key).collect())
    }
}
